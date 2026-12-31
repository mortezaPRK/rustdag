//! The SQLite store shared by every `rd` process.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::types::Type;
use rusqlite::{Connection, ErrorCode, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::Serialize;

use crate::process;
use crate::spec::WorkflowSpec;

const SCHEMA_VERSION: i64 = 7;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS runs(
    run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
    params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
    started_at TEXT, finished_at TEXT, pending_steps TEXT,
    generation INTEGER NOT NULL DEFAULT 1, pid_start_time INTEGER,
    lock_key TEXT, trace_context TEXT);
CREATE TABLE IF NOT EXISTS step_runs(
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
    iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
    stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT,
    prompt TEXT, traced INTEGER);
CREATE INDEX IF NOT EXISTS step_runs_by_step ON step_runs(run_id, step_id);
CREATE TABLE IF NOT EXISTS run_tags(
    run_id TEXT, key TEXT, value TEXT, PRIMARY KEY(run_id, key));
CREATE TABLE IF NOT EXISTS outputs(
    run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
    PRIMARY KEY(run_id, step_id, iteration, key));
";

/// Needs `runs.lock_key`, so it is created after the column is ensured.
const LOCK_INDEX: &str = "
CREATE UNIQUE INDEX IF NOT EXISTS runs_by_lock_key ON runs(lock_key)
    WHERE status IN ('running', 'waiting');
";

pub const RUNNING: &str = "running";
pub const WAITING: &str = "waiting";
pub const SUCCEEDED: &str = "succeeded";
pub const FAILED: &str = "failed";
pub const ABORTED: &str = "aborted";
pub const SKIPPED: &str = "skipped";

#[derive(Debug, Clone, Serialize)]
pub struct RunRecord {
    pub run_id: String,
    pub workflow_name: Option<String>,
    pub workflow_path: String,
    #[serde(skip)]
    pub workflow_yaml: String,
    #[serde(skip)]
    pub params_json: String,
    pub status: String,
    pub pid: Option<u32>,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub lock_key: Option<String>,
    pub tags: BTreeMap<String, String>,
    #[serde(skip)]
    pub pending_steps_json: Option<String>,
    #[serde(skip)]
    pub generation: i64,
    /// Identifies the process behind `pid`; absent in rows of older versions.
    #[serde(skip)]
    pub pid_start_time: Option<i64>,
}

pub struct NewRun<'a> {
    pub run_id: &'a str,
    pub workflow_name: Option<&'a str>,
    pub workflow_path: &'a str,
    pub workflow_yaml: &'a str,
    pub params: &'a BTreeMap<String, String>,
    pub pid: Option<u32>,
    pub lock_key: Option<&'a str>,
    pub tags: &'a BTreeMap<String, String>,
}

/// Another run holds the lock key.
#[derive(Debug)]
pub struct LockHeld {
    pub lock_key: String,
    pub holder_run_id: String,
}

impl std::fmt::Display for LockHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "lock `{}` is held by run `{}`",
            self.lock_key, self.holder_run_id
        )
    }
}

impl std::error::Error for LockHeld {}

#[derive(Debug, Clone, Serialize)]
pub struct StepRun {
    pub id: i64,
    pub step_id: String,
    pub loop_id: Option<String>,
    /// 1-based inside a loop, 0 outside.
    pub iteration: u32,
    pub attempt: u32,
    pub status: String,
    pub exit_code: Option<i32>,
    pub stdout_path: Option<String>,
    pub stderr_path: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    /// Elapsed so far for a running step, absent while waiting.
    pub duration_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
}

pub struct NewStepRun<'a> {
    pub run_id: &'a str,
    pub step_id: &'a str,
    pub loop_id: Option<&'a str>,
    pub iteration: u32,
    pub attempt: u32,
    pub stdout_path: Option<&'a Path>,
    pub stderr_path: Option<&'a Path>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Output {
    pub step_id: String,
    pub iteration: u32,
    pub key: String,
    pub value: String,
}

/// The database path: `--db` / `RUSTDAG_DB` if set, else the default.
pub fn db_path(explicit: Option<&Path>) -> Result<PathBuf> {
    expand_tilde(explicit.unwrap_or(Path::new("~/.local/share/rustdag/rustdag.db")))
}

pub fn expand_tilde(path: &Path) -> Result<PathBuf> {
    match path.strip_prefix("~") {
        Ok(rest) => {
            let home = std::env::var_os("HOME")
                .filter(|h| !h.is_empty())
                .context("HOME is not set, so `~` cannot be expanded")?;
            Ok(PathBuf::from(home).join(rest))
        }
        Err(_) => Ok(path.to_path_buf()),
    }
}

fn now() -> String {
    jiff::Timestamp::now().to_string()
}

/// Milliseconds between a step's start and its end, or now while it runs.
fn duration_ms(status: &str, started_at: &str, finished_at: Option<&str>) -> Option<i64> {
    let start: jiff::Timestamp = started_at.parse().ok()?;
    let end = match finished_at {
        Some(finished) => finished.parse().ok()?,
        None if status == RUNNING => jiff::Timestamp::now(),
        None => return None,
    };
    i64::try_from(end.duration_since(start).as_millis().max(0)).ok()
}

/// Run IDs name a log directory, so they must be a single path component.
fn check_run_id(run_id: &str) -> Result<()> {
    if matches!(run_id, "" | "." | "..") || run_id.contains(['/', '\\', '\0']) {
        bail!("invalid run ID `{run_id}`: it must be a plain file name");
    }
    Ok(())
}

const RUN_COLUMNS: &str = "run_id, workflow_name, workflow_path, workflow_yaml, params_json, \
                           status, pid, exit_code, error, started_at, finished_at, pending_steps, \
                           generation, pid_start_time, lock_key, \
                           (SELECT json_group_object(key, value) FROM run_tags t \
                            WHERE t.run_id = runs.run_id)";

const EXACT_RUN_ID_QUERY: &str = "SELECT run_id FROM runs WHERE run_id = ?1";

fn run_from_row(row: &Row) -> rusqlite::Result<RunRecord> {
    Ok(RunRecord {
        run_id: row.get(0)?,
        workflow_name: row.get(1)?,
        workflow_path: row.get(2)?,
        workflow_yaml: row.get(3)?,
        params_json: row.get(4)?,
        status: row.get(5)?,
        pid: row.get(6)?,
        exit_code: row.get(7)?,
        error: row.get(8)?,
        started_at: row.get(9)?,
        finished_at: row.get(10)?,
        pending_steps_json: row.get(11)?,
        generation: row.get(12)?,
        pid_start_time: row.get(13)?,
        lock_key: row.get(14)?,
        tags: serde_json::from_str(&row.get::<_, String>(15)?)
            .map_err(|e| rusqlite::Error::FromSqlConversionFailure(15, Type::Text, Box::new(e)))?,
    })
}

fn get_run_on_conn(conn: &Connection, run_id: &str) -> Result<RunRecord> {
    conn.query_row(
        &format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ?1"),
        [run_id],
        run_from_row,
    )
    .optional()?
    .with_context(|| format!("run `{run_id}` not found"))
}

struct WaitingRow {
    id: i64,
    step_id: String,
    loop_id: Option<String>,
    iteration: u32,
}

fn waiting_leaves(conn: &Connection, run_id: &str) -> Result<Vec<WaitingRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, step_id, loop_id, iteration FROM step_runs
         WHERE run_id = ?1 AND status = ?2 ORDER BY id",
    )?;
    let waiting: Vec<WaitingRow> = stmt
        .query_map((run_id, WAITING), |row| {
            Ok(WaitingRow {
                id: row.get(0)?,
                step_id: row.get(1)?,
                loop_id: row.get(2)?,
                iteration: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let parent_loops: BTreeSet<String> = waiting.iter().filter_map(|r| r.loop_id.clone()).collect();
    Ok(waiting
        .into_iter()
        .filter(|r| !parent_loops.contains(&r.step_id))
        .collect())
}

fn select_waiting_leaf(
    conn: &Connection,
    run_id: &str,
    step: Option<&str>,
    wait_id: Option<i64>,
) -> Result<WaitingRow> {
    let run = get_run_on_conn(conn, run_id)?;
    if run.status != WAITING {
        bail!(
            "cannot respond to run `{run_id}`: it is {}, not waiting",
            run.status
        );
    }

    let leaves = waiting_leaves(conn, run_id)?;

    if let Some(expected) = wait_id {
        match leaves.into_iter().find(|r| r.id == expected) {
            Some(row) => {
                if let Some(target) = step
                    && row.step_id != target
                {
                    if !WorkflowSpec::parse(&run.workflow_yaml)?.has_step(target) {
                        bail!("run `{run_id}` has no step `{target}`");
                    }
                    bail!(
                        "wait step id {expected} is for step `{}`, not `{target}` in run `{run_id}`",
                        row.step_id
                    );
                }
                Ok(row)
            }
            None => {
                if let Some(target) = step
                    && !WorkflowSpec::parse(&run.workflow_yaml)?.has_step(target)
                {
                    bail!("run `{run_id}` has no step `{target}`");
                }
                bail!("wait step id {expected} is not waiting in run `{run_id}`");
            }
        }
    } else {
        match step {
            Some(target) => match leaves.into_iter().find(|r| r.step_id == target) {
                Some(row) => Ok(row),
                None => {
                    if !WorkflowSpec::parse(&run.workflow_yaml)?.has_step(target) {
                        bail!("run `{run_id}` has no step `{target}`");
                    }
                    bail!("step `{target}` is not waiting in run `{run_id}`");
                }
            },
            None => match leaves.len() {
                0 => bail!("run `{run_id}` has no waiting step"),
                1 => Ok(leaves.into_iter().next().unwrap()),
                _ => bail!("run `{run_id}` has multiple waiting steps; specify --step <id>"),
            },
        }
    }
}

/// The statuses are literals, as in `LOCK_INDEX`: with bound parameters SQLite
/// cannot use the partial index and scans every run.
const LOCK_HOLDER_QUERY: &str =
    "SELECT run_id FROM runs WHERE lock_key = ?1 AND status IN ('running', 'waiting')";

/// Fails with [`LockHeld`] if a running or waiting run has the key. The unique
/// index enforces the same, but cannot say who the holder is.
fn check_lock(conn: &Connection, lock_key: Option<&str>) -> Result<()> {
    let Some(lock_key) = lock_key else {
        return Ok(());
    };
    let holder: Option<String> = conn
        .query_row(LOCK_HOLDER_QUERY, [lock_key], |row| row.get(0))
        .optional()?;
    match holder {
        Some(holder_run_id) => Err(LockHeld {
            lock_key: lock_key.to_string(),
            holder_run_id,
        }
        .into()),
        None => Ok(()),
    }
}

fn ensure_column(tx: &Transaction, table: &str, column: &str, col_type: &str) -> Result<()> {
    let has_col = {
        let mut stmt = tx.prepare(&format!("PRAGMA table_info({table})"))?;
        let mut rows = stmt.query([])?;
        let mut found = false;
        while let Some(row) = rows.next()? {
            if row.get::<_, String>(1)? == column {
                found = true;
                break;
            }
        }
        found
    };
    if !has_col {
        tx.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {col_type}"),
            [],
        )?;
    }
    Ok(())
}

pub struct Db {
    conn: Connection,
    dir: PathBuf,
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
            _ => PathBuf::from("."),
        };
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("cannot create {}", dir.display()))?;
        // Log paths are recorded in the database, so they must not depend on the cwd.
        let dir = std::path::absolute(&dir)?;
        let conn = Self::connect(path)
            .with_context(|| format!("cannot open database {}", path.display()))?;
        Ok(Self { conn, dir })
    }

    fn connect(path: &Path) -> Result<Connection> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_millis(5000))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;

        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if mode.eq_ignore_ascii_case("wal") && version == SCHEMA_VERSION {
            return Ok(conn);
        }

        if !mode.eq_ignore_ascii_case("wal") {
            // Switching to WAL can report "busy" without waiting when several
            // processes open a new database at once.
            let mut attempts = 0;
            loop {
                match conn.pragma_update(None, "journal_mode", "WAL") {
                    Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                        attempts += 1;
                        if attempts == 500 {
                            return Err(e.into());
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    result => break result?,
                }
            }
        }

        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;
        ensure_column(&tx, "step_runs", "prompt", "TEXT")?;
        ensure_column(&tx, "runs", "pending_steps", "TEXT")?;
        ensure_column(&tx, "runs", "generation", "INTEGER NOT NULL DEFAULT 1")?;
        ensure_column(&tx, "runs", "pid_start_time", "INTEGER")?;
        ensure_column(&tx, "runs", "lock_key", "TEXT")?;
        ensure_column(&tx, "runs", "trace_context", "TEXT")?;
        ensure_column(&tx, "step_runs", "traced", "INTEGER")?;
        tx.execute_batch(LOCK_INDEX)?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        tx.commit()?;
        Ok(conn)
    }

    pub fn log_dir_for_run(&self, run_id: &str) -> PathBuf {
        self.dir.join("logs").join(run_id)
    }

    /// Runs `f` in a `BEGIN IMMEDIATE` transaction.
    fn write<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let value = f(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    /// Records a new run as `running`, refusing a run ID that is already used
    /// or a lock key that is held.
    pub fn create_run(&self, run: &NewRun) -> Result<()> {
        check_run_id(run.run_id)?;
        let params = serde_json::to_string(run.params)?;
        let pid_start_time = run.pid.and_then(process::start_time);
        self.write(|conn| {
            let exists = || {
                anyhow!(
                    "run `{}` already exists; choose another --run-id",
                    run.run_id
                )
            };
            if get_run_on_conn(conn, run.run_id).is_ok() {
                return Err(exists());
            }
            check_lock(conn, run.lock_key)?;
            conn.execute(
                "INSERT INTO runs(run_id, workflow_name, workflow_path, workflow_yaml,
                     params_json, status, pid, started_at, pid_start_time, lock_key)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                (
                    run.run_id,
                    run.workflow_name,
                    run.workflow_path,
                    run.workflow_yaml,
                    &params,
                    RUNNING,
                    run.pid,
                    now(),
                    pid_start_time,
                    run.lock_key,
                ),
            )?;
            for (key, value) in run.tags {
                conn.execute(
                    "INSERT INTO run_tags(run_id, key, value) VALUES (?1, ?2, ?3)",
                    (run.run_id, key, value),
                )?;
            }
            Ok(())
        })
    }

    pub fn get_run(&self, run_id: &str) -> Result<RunRecord> {
        get_run_on_conn(&self.conn, run_id)
    }

    /// The ID of the run that `input` names: itself, or the only run ID it
    /// is a prefix of.
    pub fn resolve_run_id(&self, input: &str) -> Result<String> {
        // Tried first, as it uses the primary key while the prefix scan reads every run.
        let exact = self
            .conn
            .query_row(EXACT_RUN_ID_QUERY, [input], |row| row.get(0))
            .optional()?;
        if let Some(run_id) = exact {
            return Ok(run_id);
        }
        let mut stmt = self.conn.prepare(
            "SELECT run_id FROM runs WHERE substr(run_id, 1, length(?1)) = ?1 AND ?1 != ''
             ORDER BY run_id",
        )?;
        let mut matches: Vec<String> = stmt
            .query_map([input], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        if matches.len() > 1 {
            bail!(
                "run ID prefix `{input}` is ambiguous; it matches {}",
                matches.join(", ")
            );
        }
        if matches.is_empty() {
            bail!("run `{input}` not found");
        }
        Ok(matches.swap_remove(0))
    }

    /// Runs, newest first.
    pub fn list_runs(&self, status: Option<&str>) -> Result<Vec<RunRecord>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {RUN_COLUMNS} FROM runs
             WHERE ?1 IS NULL OR status = ?1 ORDER BY rowid DESC"
        ))?;
        let rows = stmt.query_map([status], run_from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn transfer_run_pid(
        &self,
        run_id: &str,
        generation: i64,
        expected_pid: u32,
        new_pid: u32,
    ) -> Result<bool> {
        let start_time = process::start_time(new_pid);
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET pid = ?3, pid_start_time = ?6
                 WHERE run_id = ?1 AND status = ?2 AND pid = ?4 AND generation = ?5",
                (
                    run_id,
                    RUNNING,
                    new_pid,
                    expected_pid,
                    generation,
                    start_time,
                ),
            )?;
            Ok(changed > 0)
        })
    }

    pub fn claim_dead_run_for_stop(
        &self,
        run_id: &str,
        generation: i64,
        expected_pid: Option<u32>,
        expected_start_time: Option<i64>,
        new_pid: u32,
    ) -> Result<bool> {
        let start_time = process::start_time(new_pid);
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET pid = ?3, pid_start_time = ?6
                 WHERE run_id = ?1 AND status = ?2 AND pid IS ?4 AND generation = ?5
                     AND pid_start_time IS ?7",
                (
                    run_id,
                    RUNNING,
                    new_pid,
                    expected_pid,
                    generation,
                    start_time,
                    expected_start_time,
                ),
            )?;
            Ok(changed > 0)
        })
    }

    pub fn claim_exec_pid(
        &self,
        run_id: &str,
        generation: i64,
        owner_pid: Option<u32>,
        my_pid: u32,
    ) -> Result<bool> {
        let start_time = process::start_time(my_pid);
        self.write(|conn| match owner_pid {
            Some(parent_pid) => {
                let changed = conn.execute(
                    "UPDATE runs SET pid = ?3, pid_start_time = ?6
                     WHERE run_id = ?1 AND status = ?2 AND (pid = ?3 OR pid = ?4) AND generation = ?5",
                    (run_id, RUNNING, my_pid, parent_pid, generation, start_time),
                )?;
                Ok(changed > 0)
            }
            None => {
                let matched: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM runs
                     WHERE run_id = ?1 AND status = ?2 AND pid = ?3 AND generation = ?4",
                    (run_id, RUNNING, my_pid, generation),
                    |row| row.get(0),
                )?;
                Ok(matched > 0)
            }
        })
    }

    pub fn set_pending_steps(&self, run_id: &str, pending_steps: &[String]) -> Result<()> {
        let pending = (!pending_steps.is_empty())
            .then(|| serde_json::to_string(pending_steps))
            .transpose()?;
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET pending_steps = ?2 WHERE run_id = ?1",
                (run_id, pending),
            )?;
            if changed == 0 {
                bail!("run `{run_id}` not found");
            }
            Ok(())
        })
    }

    pub fn finish_run(
        &self,
        run_id: &str,
        status: &str,
        exit_code: Option<i32>,
        error: Option<&str>,
    ) -> Result<RunRecord> {
        self.write(|conn| {
            let finished_at = now();
            let changed = conn.execute(
                "UPDATE runs SET status = ?2, exit_code = ?3, error = ?4, finished_at = ?5,
                     pending_steps = CASE WHEN ?2 = ?6 THEN NULL ELSE pending_steps END
                 WHERE run_id = ?1",
                (run_id, status, exit_code, error, &finished_at, SUCCEEDED),
            )?;
            if changed == 0 {
                bail!("run `{run_id}` not found");
            }
            if status == FAILED || status == ABORTED {
                conn.execute(
                    "UPDATE step_runs SET status = ?2, finished_at = ?3
                     WHERE run_id = ?1 AND status IN (?4, ?5)",
                    (run_id, ABORTED, &finished_at, RUNNING, WAITING),
                )?;
            }
            self.get_run(run_id)
        })
    }

    /// The attempt number for the next execution of a step in an iteration.
    pub fn next_attempt(&self, run_id: &str, step_id: &str, iteration: u32) -> Result<u32> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(MAX(attempt), 0) + 1 FROM step_runs
             WHERE run_id = ?1 AND step_id = ?2 AND iteration = ?3",
            (run_id, step_id, iteration),
            |row| row.get(0),
        )?)
    }

    /// Records a `running` step and returns its row ID.
    pub fn insert_step_run(&self, step: &NewStepRun) -> Result<i64> {
        let path = |p: Option<&Path>| p.map(|p| p.to_string_lossy().into_owned());
        self.write(|conn| {
            conn.execute(
                "INSERT INTO step_runs(run_id, step_id, loop_id, iteration, attempt, status,
                     stdout_path, stderr_path, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                (
                    step.run_id,
                    step.step_id,
                    step.loop_id,
                    step.iteration,
                    step.attempt,
                    RUNNING,
                    path(step.stdout_path),
                    path(step.stderr_path),
                    now(),
                ),
            )?;
            Ok(conn.last_insert_rowid())
        })
    }

    pub fn pause_run(&self, run_id: &str, pending_steps: &[String]) -> Result<RunRecord> {
        let pending = (!pending_steps.is_empty())
            .then(|| serde_json::to_string(pending_steps))
            .transpose()?;
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET status = ?2, pid = NULL, pid_start_time = NULL, finished_at = NULL,
                     pending_steps = ?3
                 WHERE run_id = ?1",
                (run_id, WAITING, pending),
            )?;
            if changed == 0 {
                bail!("run `{run_id}` not found");
            }
            self.get_run(run_id)
        })
    }

    /// Records a `waiting` step and returns its row ID.
    pub fn insert_waiting_step_run(&self, step: &NewStepRun, prompt: Option<&str>) -> Result<i64> {
        let path = |p: Option<&Path>| p.map(|p| p.to_string_lossy().into_owned());
        self.write(|conn| {
            conn.execute(
                "INSERT INTO step_runs(run_id, step_id, loop_id, iteration, attempt, status,
                     stdout_path, stderr_path, started_at, finished_at, prompt)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10)",
                (
                    step.run_id,
                    step.step_id,
                    step.loop_id,
                    step.iteration,
                    step.attempt,
                    WAITING,
                    path(step.stdout_path),
                    path(step.stderr_path),
                    now(),
                    prompt,
                ),
            )?;
            Ok(conn.last_insert_rowid())
        })
    }

    pub fn pause_step_run(&self, id: i64) -> Result<()> {
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE step_runs SET status = ?2, exit_code = NULL, finished_at = NULL
                 WHERE id = ?1",
                (id, WAITING),
            )?;
            if changed == 0 {
                bail!("step run {id} not found");
            }
            Ok(())
        })
    }

    pub fn find_running_loop_step_run(&self, run_id: &str, step_id: &str) -> Result<Option<i64>> {
        let latest: Option<(i64, String)> = self
            .conn
            .query_row(
                "SELECT id, status FROM step_runs
                 WHERE run_id = ?1 AND step_id = ?2 AND loop_id IS NULL
                 ORDER BY id DESC LIMIT 1",
                (run_id, step_id),
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        Ok(latest.and_then(|(id, status)| (status == RUNNING).then_some(id)))
    }

    pub fn finish_step_run(&self, id: i64, status: &str, exit_code: Option<i32>) -> Result<()> {
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE step_runs SET status = ?2, exit_code = ?3, finished_at = ?4
                 WHERE id = ?1",
                (id, status, exit_code, now()),
            )?;
            if changed == 0 {
                bail!("step run {id} not found");
            }
            if status == SUCCEEDED || status == SKIPPED {
                let (run_id, step_id, loop_id): (String, String, Option<String>) = conn.query_row(
                    "SELECT run_id, step_id, loop_id FROM step_runs WHERE id = ?1",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                if loop_id.is_none() {
                    let pending_json: Option<String> = conn
                        .query_row(
                            "SELECT pending_steps FROM runs WHERE run_id = ?1",
                            [&run_id],
                            |row| row.get(0),
                        )
                        .optional()?
                        .flatten();
                    if let Some(json) = pending_json {
                        let mut pending: Vec<String> = serde_json::from_str(&json)?;
                        let before = pending.len();
                        pending.retain(|s| s != &step_id);
                        if pending.len() != before {
                            let updated = (!pending.is_empty())
                                .then(|| serde_json::to_string(&pending))
                                .transpose()?;
                            conn.execute(
                                "UPDATE runs SET pending_steps = ?2 WHERE run_id = ?1",
                                (&run_id, updated),
                            )?;
                        }
                    }
                }
            }
            Ok(())
        })
    }

    /// Step runs in the order they started.
    pub fn list_step_runs(&self, run_id: &str) -> Result<Vec<StepRun>> {
        self.select_step_runs(run_id, "TRUE")
    }

    /// Finished step runs whose span has not been exported.
    pub fn untraced_step_runs(&self, run_id: &str) -> Result<Vec<StepRun>> {
        self.select_step_runs(run_id, "traced IS NULL AND finished_at IS NOT NULL")
    }

    pub fn mark_traced(&self, ids: &[i64]) -> Result<()> {
        self.write(|conn| {
            for id in ids {
                conn.execute("UPDATE step_runs SET traced = 1 WHERE id = ?1", [id])?;
            }
            Ok(())
        })
    }

    pub fn trace_context(&self, run_id: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT trace_context FROM runs WHERE run_id = ?1",
                [run_id],
                |row| row.get(0),
            )
            .optional()?
            .flatten())
    }

    pub fn set_trace_context(&self, run_id: &str, context: &str) -> Result<()> {
        self.write(|conn| {
            conn.execute(
                "UPDATE runs SET trace_context = ?2 WHERE run_id = ?1",
                (run_id, context),
            )?;
            Ok(())
        })
    }

    fn select_step_runs(&self, run_id: &str, filter: &str) -> Result<Vec<StepRun>> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT id, step_id, loop_id, iteration, attempt, status, exit_code,
                    stdout_path, stderr_path, started_at, finished_at, prompt
             FROM step_runs WHERE run_id = ?1 AND {filter} ORDER BY id"
        ))?;
        let rows = stmt.query_map([run_id], |row| {
            let status: String = row.get(5)?;
            let started_at: String = row.get(9)?;
            let finished_at: Option<String> = row.get(10)?;
            Ok(StepRun {
                id: row.get(0)?,
                step_id: row.get(1)?,
                loop_id: row.get(2)?,
                iteration: row.get(3)?,
                attempt: row.get(4)?,
                duration_ms: duration_ms(&status, &started_at, finished_at.as_deref()),
                status,
                exit_code: row.get(6)?,
                stdout_path: row.get(7)?,
                stderr_path: row.get(8)?,
                started_at,
                finished_at,
                prompt: row.get(11)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn upsert_output(
        &self,
        run_id: &str,
        step_id: &str,
        iteration: u32,
        key: &str,
        value: &str,
    ) -> Result<()> {
        self.write(|conn| {
            conn.execute(
                "INSERT INTO outputs(run_id, step_id, iteration, key, value)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(run_id, step_id, iteration, key) DO UPDATE SET value = excluded.value",
                (run_id, step_id, iteration, key, value),
            )?;
            Ok(())
        })
    }

    /// Forgets a step's outputs before it runs again.
    pub fn clear_outputs(&self, run_id: &str, step_id: &str) -> Result<()> {
        self.write(|conn| {
            conn.execute(
                "DELETE FROM outputs WHERE run_id = ?1 AND step_id = ?2",
                (run_id, step_id),
            )?;
            Ok(())
        })
    }

    /// Marks steps left `running` or `waiting` by a runner that no longer exists.
    pub fn abort_running_steps(&self, run_id: &str) -> Result<()> {
        self.write(|conn| {
            conn.execute(
                "UPDATE step_runs SET status = ?2, finished_at = ?3
                 WHERE run_id = ?1 AND status IN (?4, ?5)",
                (run_id, ABORTED, now(), RUNNING, WAITING),
            )?;
            Ok(())
        })
    }

    pub fn claim_waiting_for_stop(&self, run_id: &str, generation: i64, pid: u32) -> Result<bool> {
        let start_time = process::start_time(pid);
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET status = ?2, pid = ?3, pid_start_time = ?6
                 WHERE run_id = ?1 AND status = ?4 AND generation = ?5",
                (run_id, RUNNING, pid, WAITING, generation, start_time),
            )?;
            Ok(changed > 0)
        })
    }

    /// `step_id -> key -> value` from the iteration in which each step last
    /// succeeded or was skipped, else its highest iteration with outputs. A retried
    /// loop restarts at iteration 1, so the highest number need not be the latest.
    pub fn get_latest_outputs(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_id, key, value FROM outputs o
             WHERE run_id = ?1
               AND iteration = COALESCE(
                     (SELECT iteration FROM step_runs
                      WHERE run_id = o.run_id AND step_id = o.step_id
                        AND status IN (?2, ?3)
                      ORDER BY id DESC LIMIT 1),
                     (SELECT MAX(iteration) FROM outputs
                      WHERE run_id = o.run_id AND step_id = o.step_id))",
        )?;
        let mut rows = stmt.query((run_id, SUCCEEDED, SKIPPED))?;
        let mut outputs: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        while let Some(row) = rows.next()? {
            outputs
                .entry(row.get(0)?)
                .or_default()
                .insert(row.get(1)?, row.get(2)?);
        }
        Ok(outputs)
    }

    pub fn get_all_outputs(&self, run_id: &str) -> Result<Vec<Output>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_id, iteration, key, value FROM outputs
             WHERE run_id = ?1 ORDER BY step_id, iteration, key",
        )?;
        let rows = stmt.query_map([run_id], |row| {
            Ok(Output {
                step_id: row.get(0)?,
                iteration: row.get(1)?,
                key: row.get(2)?,
                value: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Moves a failed or aborted run back to `running`. The check and the update
    /// are one transaction, so only one of two concurrent retries succeeds.
    pub fn prepare_retry(
        &self,
        run_id: &str,
        from_step: Option<&str>,
        pid: u32,
    ) -> Result<RunRecord> {
        let start_time = process::start_time(pid);
        self.write(|conn| {
            let run = self.get_run(run_id)?;
            if run.status != FAILED && run.status != ABORTED {
                bail!(
                    "cannot retry run `{run_id}`: it is {}, and only failed or aborted runs can be retried",
                    run.status
                );
            }
            check_lock(conn, run.lock_key.as_deref())?;
            let pending_steps = if let Some(target) = from_step {
                let spec = WorkflowSpec::parse(&run.workflow_yaml)?;
                if !spec.has_step(target) {
                    bail!("run `{run_id}` has no step `{target}`");
                }
                let mut pending: Vec<String> = match run.pending_steps_json.as_deref() {
                    Some(json) => serde_json::from_str(json)?,
                    None => Vec::new(),
                };
                if let Some(top_level) = spec
                    .steps
                    .iter()
                    .find(|s| {
                        s.id == target
                            || s.loop_spec
                                .as_ref()
                                .is_some_and(|l| l.steps.iter().any(|c| c.id == target))
                    })
                    .map(|s| s.id.as_str())
                    && !pending.iter().any(|id| id == top_level)
                {
                    pending.push(top_level.to_string());
                }
                (!pending.is_empty())
                    .then(|| serde_json::to_string(&pending))
                    .transpose()?
            } else {
                run.pending_steps_json
            };
            conn.execute(
                "UPDATE runs SET status = ?2, pid = ?3, finished_at = NULL, error = NULL,
                     exit_code = NULL, generation = generation + 1, pending_steps = ?4,
                     pid_start_time = ?5
                 WHERE run_id = ?1",
                (run_id, RUNNING, pid, pending_steps, start_time),
            )?;
            self.get_run(run_id)
        })
    }

    /// Records a response to a `waiting` step and moves the run back to `running`.
    /// The check and updates are one transaction, so only one concurrent response wins.
    pub fn prepare_respond(
        &self,
        run_id: &str,
        step: Option<&str>,
        wait_id: Option<i64>,
        outputs: &[(String, String)],
        pid: u32,
    ) -> Result<RunRecord> {
        let expected_id = match wait_id {
            Some(id) => id,
            None => {
                let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Deferred)?;
                let leaf = select_waiting_leaf(&tx, run_id, step, None)?;
                tx.finish()?;
                leaf.id
            }
        };

        let start_time = process::start_time(pid);
        self.write(|conn| {
            let leaf = select_waiting_leaf(conn, run_id, step, Some(expected_id))?;

            for (key, _) in outputs {
                if !crate::expr::is_key(key) {
                    bail!("invalid output key `{key}`");
                }
            }

            for (key, value) in outputs {
                conn.execute(
                    "INSERT INTO outputs(run_id, step_id, iteration, key, value)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(run_id, step_id, iteration, key) DO UPDATE SET value = excluded.value",
                    (run_id, &leaf.step_id, leaf.iteration, key, value),
                )?;
            }

            conn.execute(
                "UPDATE step_runs SET status = ?2, exit_code = 0, finished_at = ?3
                 WHERE id = ?1",
                (leaf.id, SUCCEEDED, now()),
            )?;

            if let Some(lid) = leaf.loop_id.as_deref() {
                conn.execute(
                    "UPDATE step_runs SET status = ?3
                     WHERE run_id = ?1 AND step_id = ?2 AND loop_id IS NULL AND status = ?4",
                    (run_id, lid, RUNNING, WAITING),
                )?;
            }

            conn.execute(
                "UPDATE runs SET status = ?2, pid = ?3, finished_at = NULL, error = NULL,
                     exit_code = NULL, generation = generation + 1, pid_start_time = ?4
                 WHERE run_id = ?1",
                (run_id, RUNNING, pid, start_time),
            )?;

            get_run_on_conn(conn, run_id)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = "steps: [{id: a, run: x}]";

    fn open() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("nested/rd.db")).unwrap();
        (dir, db)
    }

    fn create(db: &Db, run_id: &str) -> Result<()> {
        db.create_run(&NewRun {
            run_id,
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: YAML,
            params: &BTreeMap::new(),
            pid: None,
            lock_key: None,
            tags: &BTreeMap::new(),
        })
    }

    /// Claims `r` for a caller whose snapshot has the stored start time.
    fn claim_dead(db: &Db, generation: i64, pid: Option<u32>, new_pid: u32) -> Result<bool> {
        let started = db.get_run("r")?.pid_start_time;
        db.claim_dead_run_for_stop("r", generation, pid, started, new_pid)
    }

    fn step(db: &Db, step_id: &str, iteration: u32, status: &str) {
        let id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id,
                loop_id: Some("l"),
                iteration,
                attempt: db.next_attempt("r", step_id, iteration).unwrap(),
                stdout_path: Some(Path::new("/out")),
                stderr_path: None,
            })
            .unwrap();
        if status != RUNNING {
            db.finish_step_run(id, status, Some(0)).unwrap();
        }
    }

    #[test]
    fn measures_step_durations() {
        let start = "2026-01-01T00:00:00Z";
        let later = Some("2026-01-01T00:00:01.5Z");
        assert_eq!(duration_ms(SUCCEEDED, start, later), Some(1500));
        assert_eq!(
            duration_ms(SUCCEEDED, "2026-01-01T00:00:02Z", later),
            Some(0)
        );
        assert!(duration_ms(RUNNING, start, None).unwrap() >= 0);
        assert_eq!(duration_ms(WAITING, start, None), None);
    }

    #[test]
    fn holds_a_lock_key_while_running_or_waiting() {
        let (_dir, db) = open();
        let start = |run_id: &str| {
            db.create_run(&NewRun {
                run_id,
                workflow_name: None,
                workflow_path: "/w.yaml",
                workflow_yaml: YAML,
                params: &BTreeMap::new(),
                pid: None,
                lock_key: Some("k"),
                tags: &BTreeMap::new(),
            })
        };
        start("a").unwrap();
        db.pause_run("a", &[]).unwrap();
        let held = start("b").unwrap_err();
        assert_eq!(held.downcast_ref::<LockHeld>().unwrap().holder_run_id, "a");
        // The index refuses a second holder even without the check.
        let forced = db.conn.execute(
            "INSERT INTO runs(run_id, status, lock_key) VALUES ('c', 'running', 'k')",
            [],
        );
        assert!(forced.is_err());

        db.finish_run("a", FAILED, None, None).unwrap();
        start("b").unwrap();
        assert!(db.prepare_retry("a", None, 1).unwrap_err().is::<LockHeld>());
    }

    #[test]
    fn looks_up_a_lock_holder_by_index() {
        let (_dir, db) = open();
        let plan: String = db
            .conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {LOCK_HOLDER_QUERY}"),
                ["k"],
                |row| row.get(3),
            )
            .unwrap();
        assert!(plan.contains("runs_by_lock_key"), "{plan}");
    }

    #[test]
    fn looks_up_an_exact_run_id_by_index() {
        let (_dir, db) = open();
        let plan: String = db
            .conn
            .query_row(
                &format!("EXPLAIN QUERY PLAN {EXACT_RUN_ID_QUERY}"),
                ["r"],
                |row| row.get(3),
            )
            .unwrap();
        assert!(plan.starts_with("SEARCH"), "{plan}");
    }

    #[test]
    fn resolves_run_id_prefixes() {
        let (_dir, db) = open();
        for run_id in ["job", "job-1", "other"] {
            create(&db, run_id).unwrap();
        }
        assert_eq!(db.resolve_run_id("job").unwrap(), "job");
        assert_eq!(db.resolve_run_id("job-").unwrap(), "job-1");
        assert_eq!(db.resolve_run_id("o").unwrap(), "other");
        let ambiguous = db.resolve_run_id("jo").unwrap_err().to_string();
        assert!(ambiguous.ends_with("it matches job, job-1"), "{ambiguous}");
        for missing in ["", "Job", "%", "jobs"] {
            assert!(db.resolve_run_id(missing).is_err(), "{missing}");
        }
    }

    #[test]
    fn creates_a_wal_database() {
        let (dir, db) = open();
        let mode: String = db
            .conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        assert!(dir.path().join("nested/rd.db").is_file());
        assert_eq!(db.log_dir_for_run("r"), dir.path().join("nested/logs/r"));
        Db::open(&dir.path().join("nested/rd.db")).unwrap();
    }

    #[test]
    fn expands_tilde() {
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        assert_eq!(
            db_path(None).unwrap(),
            home.join(".local/share/rustdag/rustdag.db")
        );
        assert_eq!(
            db_path(Some(Path::new("~/x.db"))).unwrap(),
            home.join("x.db")
        );
        assert_eq!(db_path(Some(Path::new("x.db"))).unwrap(), Path::new("x.db"));
    }

    #[test]
    fn refuses_duplicate_and_unsafe_run_ids() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        let error = create(&db, "r").unwrap_err().to_string();
        assert!(error.contains("already exists"), "{error}");
        for bad in ["", ".", "..", "a/b", "../x"] {
            assert!(create(&db, bad).is_err(), "{bad}");
        }
        assert_eq!(db.list_runs(None).unwrap().len(), 1);
    }

    #[test]
    fn only_one_concurrent_create_wins() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rd.db");
        let won = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| create(&Db::open(&path).unwrap(), "same")))
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .filter(Result::is_ok)
                .count()
        });
        assert_eq!(won, 1);
    }

    #[test]
    fn tracks_the_life_of_a_run() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        create(&db, "s").unwrap();
        assert!(claim_dead(&db, 1, None, 42).unwrap());
        db.finish_run("r", FAILED, Some(2), Some("boom")).unwrap();
        let run = db.get_run("r").unwrap();
        assert_eq!((run.pid, run.exit_code), (Some(42), Some(2)));
        assert_eq!(run.error.as_deref(), Some("boom"));
        assert!(run.finished_at.is_some());

        let ids = |status| -> Vec<String> {
            let runs = db.list_runs(status).unwrap();
            runs.into_iter().map(|r| r.run_id).collect()
        };
        assert_eq!(ids(None), ["s", "r"]);
        assert_eq!(ids(Some(FAILED)), ["r"]);
        assert!(db.get_run("nope").is_err());
        assert!(db.finish_run("nope", FAILED, None, None).is_err());
    }

    #[test]
    fn resolves_latest_outputs_across_iterations() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        step(&db, "a", 1, SUCCEEDED);
        db.upsert_output("r", "a", 1, "k", "one").unwrap();
        db.upsert_output("r", "a", 1, "old", "x").unwrap();
        let latest = |step: &str| db.get_latest_outputs("r").unwrap().remove(step);

        // Iteration 2 is still running, so iteration 1 is visible.
        step(&db, "a", 2, RUNNING);
        assert_eq!(latest("a").unwrap()["k"], "one");

        step(&db, "a", 2, SUCCEEDED);
        db.upsert_output("r", "a", 2, "k", "draft").unwrap();
        db.upsert_output("r", "a", 2, "k", "two").unwrap();
        let outputs = latest("a").unwrap();
        assert_eq!(outputs["k"], "two");
        assert!(!outputs.contains_key("old"));
        assert_eq!(db.get_all_outputs("r").unwrap().len(), 3);

        // A later skipped iteration has no outputs at all.
        step(&db, "a", 3, SKIPPED);
        assert_eq!(latest("a"), None);

        let runs = db.list_step_runs("r").unwrap();
        assert_eq!(runs.len(), 4);
        assert_eq!(runs[0].stdout_path.as_deref(), Some("/out"));
        assert_eq!(db.next_attempt("r", "a", 2).unwrap(), 3);

        // A retry that restarts at iteration 1 supersedes later iterations.
        step(&db, "a", 1, SUCCEEDED);
        assert_eq!(latest("a").unwrap()["k"], "one");
    }

    #[test]
    fn retries_only_failed_or_aborted_runs() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        let refused = |from| db.prepare_retry("r", from, 100).unwrap_err().to_string();
        assert!(refused(None).contains("it is running"));
        db.finish_run("r", SUCCEEDED, Some(0), None).unwrap();
        assert!(refused(None).contains("it is succeeded"));

        for status in [FAILED, ABORTED] {
            db.finish_run("r", status, Some(1), Some("boom")).unwrap();
            assert!(refused(Some("nope")).contains("no step `nope`"));
            assert_eq!(db.get_run("r").unwrap().status, status);
            let run = db.prepare_retry("r", Some("a"), 200).unwrap();
            assert_eq!(run.status, RUNNING);
            assert_eq!(run.pid, Some(200));
            assert_eq!(
                (run.finished_at, run.error, run.exit_code),
                (None, None, None)
            );
        }
    }

    #[test]
    fn migrates_preexisting_db_without_prompt_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE runs(
                    run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
                    params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
                    started_at TEXT, finished_at TEXT);
                 CREATE TABLE step_runs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
                    iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
                    stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT);
                 CREATE TABLE outputs(
                    run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
                    PRIMARY KEY(run_id, step_id, iteration, key));",
            )
            .unwrap();
        }

        let db = Db::open(&path).unwrap();
        create(&db, "r").unwrap();
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            Some("approve?"),
        )
        .unwrap();
        let runs = db.list_step_runs("r").unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].prompt.as_deref(), Some("approve?"));

        // Re-opening is idempotent.
        let db2 = Db::open(&path).unwrap();
        assert_eq!(
            db2.list_step_runs("r").unwrap()[0].prompt.as_deref(),
            Some("approve?")
        );
    }

    #[test]
    fn pause_run_and_waiting_step_preserve_prompt() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        assert!(claim_dead(&db, 1, None, 1234).unwrap());
        let run = db.pause_run("r", &[]).unwrap();
        assert_eq!(run.status, WAITING);
        assert_eq!(run.pid, None);
        assert_eq!(run.finished_at, None);
        assert_eq!(run.pending_steps_json, None);
        assert!(db.pause_run("missing", &[]).is_err());

        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            Some("deploy to prod?"),
        )
        .unwrap();
        let steps = db.list_step_runs("r").unwrap();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].status, WAITING);
        assert_eq!(steps[0].finished_at, None);
        assert_eq!(steps[0].prompt.as_deref(), Some("deploy to prod?"));
        let json = serde_json::to_string(&steps[0]).unwrap();
        assert!(json.contains("\"prompt\":\"deploy to prod?\""));

        let id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "b",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        let b_json = serde_json::to_string(&db.list_step_runs("r").unwrap()[1]).unwrap();
        assert!(!b_json.contains("\"prompt\""));
        db.pause_step_run(id).unwrap();
        assert_eq!(db.list_step_runs("r").unwrap()[1].status, WAITING);
        assert!(db.pause_step_run(99999).is_err());
    }

    #[test]
    fn prepare_respond_handles_single_explicit_errors_and_loops() {
        let (_dir, db) = open();
        let multi_yaml = "steps:\n  - id: a\n    run: x\n  - id: b\n    run: y\n  - id: l\n    loop:\n      max: 2\n      steps:\n        - id: inner\n          run: z\n";
        let create_multi = |run_id: &str| {
            db.create_run(&NewRun {
                run_id,
                workflow_name: Some("w"),
                workflow_path: "/w.yaml",
                workflow_yaml: multi_yaml,
                params: &BTreeMap::new(),
                pid: None,
                lock_key: None,
                tags: &BTreeMap::new(),
            })
            .unwrap();
        };

        // Non-waiting run is rejected.
        create_multi("r1");
        let err = db
            .prepare_respond("r1", None, None, &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("it is running, not waiting"), "{err}");

        // Waiting run with no waiting step.
        db.pause_run("r1", &[]).unwrap();
        let err = db
            .prepare_respond("r1", None, None, &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no waiting step"), "{err}");

        // Add waiting step `a`; test unknown step, non-waiting step, invalid output key.
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r1",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            Some("hi"),
        )
        .unwrap();
        let err = db
            .prepare_respond("r1", Some("nope"), None, &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no step `nope`"), "{err}");
        let err = db
            .prepare_respond("r1", Some("b"), None, &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("step `b` is not waiting"), "{err}");
        let err = db
            .prepare_respond("r1", None, None, &[("bad-key!".into(), "v".into())], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid output key"), "{err}");
        // Run is still waiting after failed attempts.
        assert_eq!(db.get_run("r1").unwrap().status, WAITING);

        // Respond without --step succeeds when there is a single waiting step.
        let run = db
            .prepare_respond("r1", None, None, &[("ok".into(), "yes".into())], 101)
            .unwrap();
        assert_eq!(run.status, RUNNING);
        assert_eq!(run.pid, Some(101));
        let steps = db.list_step_runs("r1").unwrap();
        assert_eq!(steps[0].status, SUCCEEDED);
        assert_eq!(steps[0].exit_code, Some(0));
        assert!(steps[0].finished_at.is_some());
        assert_eq!(db.get_latest_outputs("r1").unwrap()["a"]["ok"], "yes");

        // Multiple waiting steps require --step.
        create_multi("r2");
        db.pause_run("r2", &[]).unwrap();
        for sid in ["a", "b"] {
            db.insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r2",
                    step_id: sid,
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                None,
            )
            .unwrap();
        }
        let err = db
            .prepare_respond("r2", None, None, &[], 102)
            .unwrap_err()
            .to_string();
        assert!(err.contains("multiple waiting steps"), "{err}");
        let run = db
            .prepare_respond("r2", Some("b"), None, &[("k".into(), "val".into())], 102)
            .unwrap();
        assert_eq!(run.status, RUNNING);
        assert_eq!(run.pid, Some(102));
        let steps = db.list_step_runs("r2").unwrap();
        assert_eq!(steps[0].status, WAITING);
        assert_eq!(steps[1].status, SUCCEEDED);
        assert_eq!(db.get_latest_outputs("r2").unwrap()["b"]["k"], "val");

        // Loop child wait + parent loop resume + find_running_loop_step_run.
        create_multi("r3");
        let loop_row_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r3",
                step_id: "l",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        assert_eq!(
            db.find_running_loop_step_run("r3", "l").unwrap(),
            Some(loop_row_id)
        );
        db.pause_step_run(loop_row_id).unwrap();
        assert_eq!(db.find_running_loop_step_run("r3", "l").unwrap(), None);
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r3",
                step_id: "inner",
                loop_id: Some("l"),
                iteration: 1,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            Some("continue?"),
        )
        .unwrap();
        db.pause_run("r3", &[]).unwrap();

        // Parent loop `l` is not a leaf, so omitting --step selects `inner`.
        let run = db
            .prepare_respond("r3", None, None, &[("ans".into(), "go".into())], 103)
            .unwrap();
        assert_eq!(run.status, RUNNING);
        assert_eq!(
            db.find_running_loop_step_run("r3", "l").unwrap(),
            Some(loop_row_id)
        );
        let steps = db.list_step_runs("r3").unwrap();
        assert_eq!(steps[0].step_id, "l");
        assert_eq!(steps[0].status, RUNNING);
        assert_eq!(steps[1].step_id, "inner");
        assert_eq!(steps[1].status, SUCCEEDED);
        assert_eq!(db.get_latest_outputs("r3").unwrap()["inner"]["ans"], "go");
    }

    #[test]
    fn only_one_concurrent_prepare_respond_wins() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rd.db");
        let db = Db::open(&path).unwrap();
        create(&db, "r").unwrap();
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            None,
        )
        .unwrap();
        db.pause_run("r", &[]).unwrap();

        let won = std::thread::scope(|scope| {
            let path = &path;
            let handles: Vec<_> = (0..8)
                .map(|i| {
                    scope.spawn(move || {
                        Db::open(path).unwrap().prepare_respond(
                            "r",
                            None,
                            None,
                            &[("k".into(), i.to_string())],
                            1000 + i,
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .filter(Result::is_ok)
                .count()
        });
        assert_eq!(won, 1);
    }

    #[test]
    fn claim_waiting_for_stop_and_abort_waiting_steps() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        assert!(!db.claim_waiting_for_stop("r", 1, 99).unwrap());

        db.insert_step_run(&NewStepRun {
            run_id: "r",
            step_id: "a",
            loop_id: None,
            iteration: 0,
            attempt: 1,
            stdout_path: None,
            stderr_path: None,
        })
        .unwrap();
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "b",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            Some("hold"),
        )
        .unwrap();
        db.pause_run("r", &[]).unwrap();

        assert!(db.claim_waiting_for_stop("r", 1, 777).unwrap());
        let run = db.get_run("r").unwrap();
        assert_eq!(run.status, RUNNING);
        assert_eq!(run.pid, Some(777));
        // Second claim fails because it's already running.
        assert!(!db.claim_waiting_for_stop("r", 1, 888).unwrap());

        db.abort_running_steps("r").unwrap();
        let steps = db.list_step_runs("r").unwrap();
        assert_eq!(steps.len(), 2);
        assert!(
            steps
                .iter()
                .all(|s| s.status == ABORTED && s.finished_at.is_some())
        );
    }

    #[test]
    fn prepare_respond_sets_pid_atomically_and_transfer_run_pid_checks_owner() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            None,
        )
        .unwrap();
        db.pause_run("r", &[]).unwrap();
        assert_eq!(db.get_run("r").unwrap().pid, None);

        let run = db.prepare_respond("r", None, None, &[], 500).unwrap();
        assert_eq!(run.status, RUNNING);
        assert_eq!(run.pid, Some(500));
        assert_eq!(run.generation, 2);

        // Wrong expected_pid or wrong generation does not transfer ownership.
        assert!(!db.transfer_run_pid("r", 2, 999, 600).unwrap());
        assert!(!db.transfer_run_pid("r", 1, 500, 600).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(500));

        // Matching generation and expected_pid transfers ownership.
        assert!(db.transfer_run_pid("r", 2, 500, 600).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(600));

        // Non-running run does not transfer ownership even with matching pid and generation.
        db.finish_run("r", SUCCEEDED, Some(0), None).unwrap();
        assert!(!db.transfer_run_pid("r", 2, 600, 700).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(600));
    }

    #[test]
    fn migrates_preexisting_db_without_pending_steps_or_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-pending.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE runs(
                    run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
                    params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
                    started_at TEXT, finished_at TEXT);
                 CREATE TABLE step_runs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
                    iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
                    stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT);
                 CREATE TABLE outputs(
                    run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
                    PRIMARY KEY(run_id, step_id, iteration, key));",
            )
            .unwrap();
        }

        let db = Db::open(&path).unwrap();
        create(&db, "r").unwrap();
        let paused = db
            .pause_run("r", &["expensive".to_string(), "tail".to_string()])
            .unwrap();
        assert_eq!(paused.status, WAITING);
        assert_eq!(
            paused.pending_steps_json.as_deref(),
            Some(r#"["expensive","tail"]"#)
        );
        // Re-opening is idempotent and preserves pending_steps.
        let db2 = Db::open(&path).unwrap();
        assert_eq!(
            db2.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["expensive","tail"]"#)
        );
        // finish_run preserves pending_steps on FAILED/ABORTED and clears it on SUCCEEDED.
        let failed = db2.finish_run("r", FAILED, Some(1), Some("err")).unwrap();
        assert_eq!(failed.status, FAILED);
        assert_eq!(
            failed.pending_steps_json.as_deref(),
            Some(r#"["expensive","tail"]"#)
        );
        let succeeded = db2.finish_run("r", SUCCEEDED, Some(0), None).unwrap();
        assert_eq!(succeeded.status, SUCCEEDED);
        assert_eq!(succeeded.pending_steps_json, None);
    }

    #[test]
    fn a_claimer_reusing_the_dead_pid_cannot_be_claimed_over() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();
        // The dead owner had the PID that the first claimer has now.
        let me = std::process::id();
        db.conn
            .execute("UPDATE runs SET pid = ?1, pid_start_time = 1", [me])
            .unwrap();
        let claim = || db.claim_dead_run_for_stop("r", 1, Some(me), Some(1), me);

        assert!(claim().unwrap());
        assert!(!claim().unwrap());
    }

    #[test]
    fn claim_dead_run_for_stop_and_claim_exec_pid_enforce_ownership() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();

        // Initially pid is NULL: claim_dead_run_for_stop with None succeeds, Some fails.
        assert!(!claim_dead(&db, 1, Some(10), 20).unwrap());
        assert!(claim_dead(&db, 1, None, 20).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(20));

        // Wrong expected pid or wrong generation fails, matching succeeds.
        assert!(!claim_dead(&db, 1, None, 30).unwrap());
        assert!(!claim_dead(&db, 1, Some(99), 30).unwrap());
        assert!(!claim_dead(&db, 2, Some(20), 30).unwrap());
        assert!(claim_dead(&db, 1, Some(20), 30).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(30));

        // claim_exec_pid with owner_pid = None requires exact match on my_pid and generation.
        assert!(!db.claim_exec_pid("r", 1, None, 40).unwrap());
        assert!(!db.claim_exec_pid("r", 2, None, 30).unwrap());
        assert!(db.claim_exec_pid("r", 1, None, 30).unwrap());

        // claim_exec_pid with owner_pid = Some(parent) accepts parent or self and updates pid.
        assert!(!db.claim_exec_pid("r", 1, Some(999), 40).unwrap());
        assert!(!db.claim_exec_pid("r", 2, Some(30), 40).unwrap());
        assert!(db.claim_exec_pid("r", 1, Some(30), 40).unwrap());
        assert_eq!(db.get_run("r").unwrap().pid, Some(40));
        // Already owned by self also succeeds.
        assert!(db.claim_exec_pid("r", 1, Some(30), 40).unwrap());

        // Non-running run cannot be claimed by either helper.
        db.pause_run("r", &[]).unwrap();
        assert!(!claim_dead(&db, 1, None, 50).unwrap());
        assert!(!db.claim_exec_pid("r", 1, Some(40), 50).unwrap());
        assert!(!db.claim_exec_pid("r", 1, None, 50).unwrap());
    }

    #[test]
    fn generation_migration_increments_and_scopes_claims() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-gen.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE runs(
                    run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
                    params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
                    started_at TEXT, finished_at TEXT);
                 CREATE TABLE step_runs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
                    iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
                    stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT);
                 CREATE TABLE outputs(
                    run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
                    PRIMARY KEY(run_id, step_id, iteration, key));",
            )
            .unwrap();
        }

        let db = Db::open(&path).unwrap();
        create(&db, "r").unwrap();
        assert_eq!(db.get_run("r").unwrap().generation, 1);

        // prepare_retry increments generation.
        db.finish_run("r", FAILED, Some(1), Some("boom")).unwrap();
        let retried = db.prepare_retry("r", None, 100).unwrap();
        assert_eq!(retried.generation, 2);

        // Stale generation 1 cannot transfer or claim.
        assert!(!db.transfer_run_pid("r", 1, 100, 101).unwrap());
        assert!(!db.claim_exec_pid("r", 1, Some(100), 101).unwrap());
        assert!(!claim_dead(&db, 1, Some(100), 102).unwrap());

        // Matching generation 2 succeeds.
        assert!(db.transfer_run_pid("r", 2, 100, 101).unwrap());
        assert!(db.claim_exec_pid("r", 2, Some(100), 101).unwrap());

        // Pause at gen 2; stale gen 1 cannot claim waiting for stop.
        db.insert_waiting_step_run(
            &NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            },
            None,
        )
        .unwrap();
        db.pause_run("r", &[]).unwrap();
        assert!(!db.claim_waiting_for_stop("r", 1, 200).unwrap());

        // prepare_respond increments generation to 3.
        let resumed = db.prepare_respond("r", None, None, &[], 300).unwrap();
        assert_eq!(resumed.generation, 3);
        assert!(!claim_dead(&db, 2, Some(300), 301).unwrap());
        assert!(claim_dead(&db, 3, Some(300), 301).unwrap());
    }

    #[test]
    fn prepare_respond_validates_explicit_wait_id() {
        let (_dir, db) = open();
        let multi_yaml = "steps:\n  - id: a\n    wait: true\n  - id: b\n    wait: true\n";
        db.create_run(&NewRun {
            run_id: "r",
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: multi_yaml,
            params: &BTreeMap::new(),
            pid: None,
            lock_key: None,
            tags: &BTreeMap::new(),
        })
        .unwrap();
        let id_a = db
            .insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r",
                    step_id: "a",
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                None,
            )
            .unwrap();
        let id_b = db
            .insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r",
                    step_id: "b",
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                None,
            )
            .unwrap();
        db.pause_run("r", &[]).unwrap();

        // Unknown wait_id is rejected.
        let err = db
            .prepare_respond("r", None, Some(99999), &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("wait step id 99999 is not waiting"), "{err}");

        // Mismatched step + wait_id is rejected.
        let err = db
            .prepare_respond("r", Some("a"), Some(id_b), &[], 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("is for step `b`, not `a`"), "{err}");

        // Explicit wait_id without --step disambiguates multiple waiting steps.
        let run = db
            .prepare_respond("r", None, Some(id_b), &[("k".into(), "v".into())], 100)
            .unwrap();
        assert_eq!(run.status, RUNNING);
        let steps = db.list_step_runs("r").unwrap();
        assert_eq!(steps[0].id, id_a);
        assert_eq!(steps[0].status, WAITING);
        assert_eq!(steps[1].id, id_b);
        assert_eq!(steps[1].status, SUCCEEDED);

        // Re-submitting already-completed wait_id fails once paused again.
        db.pause_run("r", &[]).unwrap();
        let err = db
            .prepare_respond("r", None, Some(id_b), &[], 101)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("wait step id {id_b} is not waiting")),
            "{err}"
        );

        // Matching step + wait_id succeeds.
        db.prepare_respond("r", Some("a"), Some(id_a), &[], 102)
            .unwrap();
        assert_eq!(db.list_step_runs("r").unwrap()[0].status, SUCCEEDED);
    }

    #[test]
    fn find_running_loop_step_run_checks_only_latest_attempt() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();

        // Older orphaned running row.
        let _old_running = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "l",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        // Newer attempt finished cleanly.
        let newer = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "l",
                loop_id: None,
                iteration: 0,
                attempt: 2,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(newer, SUCCEEDED, Some(0)).unwrap();

        assert_eq!(db.find_running_loop_step_run("r", "l").unwrap(), None);
    }

    #[test]
    fn prepare_respond_rejects_stale_wait_after_advancing_to_next_wait() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rd.db");
        let db = Db::open(&path).unwrap();
        let two_waits_yaml =
            "steps:\n  - id: w1\n    wait: true\n  - id: w2\n    depends: [w1]\n    wait: true\n";
        db.create_run(&NewRun {
            run_id: "r",
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: two_waits_yaml,
            params: &BTreeMap::new(),
            pid: None,
            lock_key: None,
            tags: &BTreeMap::new(),
        })
        .unwrap();

        let id_w1 = db
            .insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r",
                    step_id: "w1",
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                None,
            )
            .unwrap();
        db.pause_run("r", &[]).unwrap();

        // Open a second connection before acquiring the write lock so `Db::open` DDL does not block.
        let racer_db = Db::open(&path).unwrap();
        let barrier = std::sync::Barrier::new(2);

        // Hold an IMMEDIATE write transaction while the racing responder reads its DEFERRED
        // snapshot (which sees `w1`) and then blocks waiting for the write lock.
        let tx = Transaction::new_unchecked(&db.conn, TransactionBehavior::Immediate).unwrap();
        let id_w2 = std::thread::scope(|scope| {
            let barrier_ref = &barrier;
            let handle = scope.spawn(move || {
                barrier_ref.wait();
                racer_db.prepare_respond("r", None, None, &[("from".into(), "racer".into())], 200)
            });

            barrier.wait();
            std::thread::sleep(Duration::from_millis(50));

            // Advance the run from wait 1 to wait 2 inside the write transaction.
            tx.execute(
                "UPDATE step_runs SET status = ?2, exit_code = 0, finished_at = ?3 WHERE id = ?1",
                (id_w1, SUCCEEDED, now()),
            )
            .unwrap();
            tx.execute(
                "INSERT INTO step_runs(run_id, step_id, loop_id, iteration, attempt, status, started_at)
                 VALUES (?1, ?2, NULL, 0, 1, ?3, ?4)",
                ("r", "w2", WAITING, now()),
            )
            .unwrap();
            let id_w2 = tx.last_insert_rowid();
            tx.commit().unwrap();

            let err = handle.join().unwrap().unwrap_err().to_string();
            assert!(
                err.contains(&format!("wait step id {id_w1} is not waiting")),
                "{err}"
            );
            id_w2
        });

        // Wait 2 must still be waiting and untouched by the racing responder.
        assert_eq!(db.get_run("r").unwrap().status, WAITING);
        let steps = db.list_step_runs("r").unwrap();
        assert_eq!(steps[0].id, id_w1);
        assert_eq!(steps[0].status, SUCCEEDED);
        assert_eq!(steps[1].id, id_w2);
        assert_eq!(steps[1].status, WAITING);
        assert!(db.get_latest_outputs("r").unwrap().is_empty());

        // An explicit response bound to wait 1 is also rejected instead of approving wait 2.
        let err = db
            .prepare_respond(
                "r",
                None,
                Some(id_w1),
                &[("from".into(), "stale".into())],
                201,
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("wait step id {id_w1} is not waiting")),
            "{err}"
        );
        assert_eq!(db.get_run("r").unwrap().status, WAITING);
        assert_eq!(db.list_step_runs("r").unwrap()[1].status, WAITING);
        assert!(db.get_latest_outputs("r").unwrap().is_empty());
    }

    #[test]
    fn open_schema_current_db_does_not_block_on_active_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rd.db");
        let db = Db::open(&path).unwrap();
        let version: i64 = db
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);

        let two_waits_yaml =
            "steps:\n  - id: w1\n    wait: true\n  - id: w2\n    depends: [w1]\n    wait: true\n";
        db.create_run(&NewRun {
            run_id: "r",
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: two_waits_yaml,
            params: &BTreeMap::new(),
            pid: None,
            lock_key: None,
            tags: &BTreeMap::new(),
        })
        .unwrap();
        let id_w1 = db
            .insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r",
                    step_id: "w1",
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                None,
            )
            .unwrap();
        db.pause_run("r", &[]).unwrap();

        // Hold an active write lock while a second thread opens the DB fresh and
        // immediately races `prepare_respond` against the writer.
        let tx = Transaction::new_unchecked(&db.conn, TransactionBehavior::Immediate).unwrap();
        let (opened_tx, opened_rx) = std::sync::mpsc::channel();
        let path_ref = &path;
        std::thread::scope(|scope| {
            let handle = scope.spawn(move || {
                let fresh = Db::open(path_ref).unwrap();
                // Signal that `Db::open` completed while the write lock is still held.
                opened_tx.send(()).unwrap();
                fresh.prepare_respond("r", None, None, &[("from".into(), "racer".into())], 200)
            });

            // `Db::open` must complete before `tx` is committed.
            opened_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("Db::open blocked on active write transaction");

            // Give the spawned thread a moment to read its snapshot and block on the write lock.
            std::thread::sleep(Duration::from_millis(50));

            tx.execute(
                "UPDATE step_runs SET status = ?2, exit_code = 0, finished_at = ?3 WHERE id = ?1",
                (id_w1, SUCCEEDED, now()),
            )
            .unwrap();
            tx.execute(
                "INSERT INTO step_runs(run_id, step_id, loop_id, iteration, attempt, status, started_at)
                 VALUES (?1, ?2, NULL, 0, 1, ?3, ?4)",
                ("r", "w2", WAITING, now()),
            )
            .unwrap();
            tx.commit().unwrap();

            let err = handle.join().unwrap().unwrap_err().to_string();
            assert!(
                err.contains(&format!("wait step id {id_w1} is not waiting")),
                "{err}"
            );
        });

        assert_eq!(db.get_run("r").unwrap().status, WAITING);
        assert!(db.get_latest_outputs("r").unwrap().is_empty());
    }

    #[test]
    fn finish_step_run_atomically_removes_completed_step_from_pending_steps() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("rd.db")).unwrap();
        let yaml = "steps:\n  - id: a\n    run: true\n  - id: b\n    depends: [a]\n    run: true\n  - id: c\n    depends: [b]\n    run: true\n";
        db.create_run(&NewRun {
            run_id: "r",
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: yaml,
            params: &BTreeMap::new(),
            pid: Some(10),
            lock_key: None,
            tags: &BTreeMap::new(),
        })
        .unwrap();
        db.set_pending_steps("r", &["a".into(), "b".into(), "c".into()])
            .unwrap();

        // FAILED and ABORTED leave `pending_steps` intact.
        let failed_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(failed_id, FAILED, Some(1)).unwrap();
        assert_eq!(
            db.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["a","b","c"]"#)
        );

        let aborted_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 2,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(aborted_id, ABORTED, None).unwrap();
        assert_eq!(
            db.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["a","b","c"]"#)
        );

        // Loop child steps leave `pending_steps` intact even when SUCCEEDED.
        let child_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: Some("some_loop"),
                iteration: 1,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(child_id, SUCCEEDED, Some(0)).unwrap();
        assert_eq!(
            db.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["a","b","c"]"#)
        );

        // Top-level SUCCEEDED atomically removes `a` from `pending_steps`.
        let ok_a = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "a",
                loop_id: None,
                iteration: 0,
                attempt: 3,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(ok_a, SUCCEEDED, Some(0)).unwrap();
        assert_eq!(
            db.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["b","c"]"#)
        );

        // If the run fails and is retried now, `a` is no longer in `pending_steps`.
        db.finish_run("r", FAILED, Some(1), Some("b failed"))
            .unwrap();
        let retried = db.prepare_retry("r", None, 20).unwrap();
        assert_eq!(retried.pending_steps_json.as_deref(), Some(r#"["b","c"]"#));

        // Top-level SKIPPED atomically removes `b` from `pending_steps`.
        let skip_b = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "b",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(skip_b, SKIPPED, None).unwrap();
        assert_eq!(
            db.get_run("r").unwrap().pending_steps_json.as_deref(),
            Some(r#"["c"]"#)
        );

        // Finishing the last pending step clears `pending_steps` to NULL.
        let ok_c = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "c",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(ok_c, SUCCEEDED, Some(0)).unwrap();
        assert_eq!(db.get_run("r").unwrap().pending_steps_json, None);
    }

    #[test]
    fn prepare_retry_merges_from_step_into_pending_steps() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("rd.db")).unwrap();
        let yaml = "\
steps:
  - id: a
    run: true
  - id: b
    depends: [a]
    run: true
  - id: outer_loop
    depends: [b]
    loop:
      max: 2
      steps:
        - id: inner
          run: true
";
        db.create_run(&NewRun {
            run_id: "r",
            workflow_name: Some("w"),
            workflow_path: "/w.yaml",
            workflow_yaml: yaml,
            params: &BTreeMap::new(),
            pid: Some(10),
            lock_key: None,
            tags: &BTreeMap::new(),
        })
        .unwrap();
        db.set_pending_steps("r", &["b".into()]).unwrap();
        db.finish_run("r", FAILED, Some(1), Some("boom")).unwrap();

        // Retrying with `from_step = None` preserves existing `pending_steps`.
        let retried = db.prepare_retry("r", None, 20).unwrap();
        assert_eq!(retried.pending_steps_json.as_deref(), Some(r#"["b"]"#));

        // Retrying a top-level step merges it into `pending_steps` without duplicates.
        db.finish_run("r", FAILED, Some(1), Some("boom")).unwrap();
        let retried = db.prepare_retry("r", Some("a"), 21).unwrap();
        assert_eq!(retried.pending_steps_json.as_deref(), Some(r#"["b","a"]"#));

        db.finish_run("r", FAILED, Some(1), Some("boom")).unwrap();
        let retried = db.prepare_retry("r", Some("a"), 22).unwrap();
        assert_eq!(retried.pending_steps_json.as_deref(), Some(r#"["b","a"]"#));

        // Retrying a loop child step merges the owning top-level loop step ID.
        db.finish_run("r", ABORTED, None, Some("stopped")).unwrap();
        let retried = db.prepare_retry("r", Some("inner"), 23).unwrap();
        assert_eq!(
            retried.pending_steps_json.as_deref(),
            Some(r#"["b","a","outer_loop"]"#)
        );
    }

    #[test]
    fn finish_run_aborts_lingering_running_and_waiting_steps() {
        let (_dir, db) = open();
        create(&db, "r").unwrap();

        let ok_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "done",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        db.finish_step_run(ok_id, SUCCEEDED, Some(0)).unwrap();

        let running_id = db
            .insert_step_run(&NewStepRun {
                run_id: "r",
                step_id: "in_flight",
                loop_id: None,
                iteration: 0,
                attempt: 1,
                stdout_path: None,
                stderr_path: None,
            })
            .unwrap();
        let waiting_id = db
            .insert_waiting_step_run(
                &NewStepRun {
                    run_id: "r",
                    step_id: "paused",
                    loop_id: None,
                    iteration: 0,
                    attempt: 1,
                    stdout_path: None,
                    stderr_path: None,
                },
                Some("approve?"),
            )
            .unwrap();

        let failed = db.finish_run("r", FAILED, Some(1), Some("boom")).unwrap();
        assert_eq!(failed.status, FAILED);
        assert!(failed.finished_at.is_some());

        let steps: BTreeMap<i64, StepRun> = db
            .list_step_runs("r")
            .unwrap()
            .into_iter()
            .map(|s| (s.id, s))
            .collect();
        assert_eq!(steps[&ok_id].status, SUCCEEDED);
        assert_eq!(steps[&running_id].status, ABORTED);
        assert_eq!(steps[&running_id].finished_at, failed.finished_at);
        assert_eq!(steps[&waiting_id].status, ABORTED);
        assert_eq!(steps[&waiting_id].finished_at, failed.finished_at);
    }
}
