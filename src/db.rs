//! The SQLite store shared by every `rd` process.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, ErrorCode, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::Serialize;

use crate::spec::WorkflowSpec;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS runs(
    run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
    params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
    started_at TEXT, finished_at TEXT);
CREATE TABLE IF NOT EXISTS step_runs(
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
    iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
    stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT);
CREATE INDEX IF NOT EXISTS step_runs_by_step ON step_runs(run_id, step_id);
CREATE TABLE IF NOT EXISTS outputs(
    run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
    PRIMARY KEY(run_id, step_id, iteration, key));
";

pub const RUNNING: &str = "running";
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
}

pub struct NewRun<'a> {
    pub run_id: &'a str,
    pub workflow_name: Option<&'a str>,
    pub workflow_path: &'a str,
    pub workflow_yaml: &'a str,
    pub params: &'a BTreeMap<String, String>,
    pub pid: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepRun {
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

/// Run IDs name a log directory, so they must be a single path component.
fn check_run_id(run_id: &str) -> Result<()> {
    if matches!(run_id, "" | "." | "..") || run_id.contains(['/', '\\', '\0']) {
        bail!("invalid run ID `{run_id}`: it must be a plain file name");
    }
    Ok(())
}

const RUN_COLUMNS: &str = "run_id, workflow_name, workflow_path, workflow_yaml, params_json, \
                           status, pid, exit_code, error, started_at, finished_at";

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
    })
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
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;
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

    /// Records a new run as `running`, refusing a run ID that is already used.
    pub fn create_run(&self, run: &NewRun) -> Result<()> {
        check_run_id(run.run_id)?;
        let params = serde_json::to_string(run.params)?;
        self.write(|conn| {
            conn.execute(
                "INSERT INTO runs(run_id, workflow_name, workflow_path, workflow_yaml,
                     params_json, status, pid, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                (
                    run.run_id,
                    run.workflow_name,
                    run.workflow_path,
                    run.workflow_yaml,
                    &params,
                    RUNNING,
                    run.pid,
                    now(),
                ),
            )
            .map_err(|e| match e.sqlite_error_code() {
                Some(ErrorCode::ConstraintViolation) => anyhow!(
                    "run `{}` already exists; choose another --run-id",
                    run.run_id
                ),
                _ => e.into(),
            })?;
            Ok(())
        })
    }

    pub fn get_run(&self, run_id: &str) -> Result<RunRecord> {
        self.conn
            .query_row(
                &format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ?1"),
                [run_id],
                run_from_row,
            )
            .optional()?
            .with_context(|| format!("run `{run_id}` not found"))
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

    pub fn update_run_pid(&self, run_id: &str, pid: u32) -> Result<()> {
        self.write(|conn| {
            let changed =
                conn.execute("UPDATE runs SET pid = ?2 WHERE run_id = ?1", (run_id, pid))?;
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
    ) -> Result<()> {
        self.write(|conn| {
            let changed = conn.execute(
                "UPDATE runs SET status = ?2, exit_code = ?3, error = ?4, finished_at = ?5
                 WHERE run_id = ?1",
                (run_id, status, exit_code, error, now()),
            )?;
            if changed == 0 {
                bail!("run `{run_id}` not found");
            }
            Ok(())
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
            Ok(())
        })
    }

    /// Step runs in the order they started.
    pub fn list_step_runs(&self, run_id: &str) -> Result<Vec<StepRun>> {
        let mut stmt = self.conn.prepare(
            "SELECT step_id, loop_id, iteration, attempt, status, exit_code,
                    stdout_path, stderr_path, started_at, finished_at
             FROM step_runs WHERE run_id = ?1 ORDER BY id",
        )?;
        let rows = stmt.query_map([run_id], |row| {
            Ok(StepRun {
                step_id: row.get(0)?,
                loop_id: row.get(1)?,
                iteration: row.get(2)?,
                attempt: row.get(3)?,
                status: row.get(4)?,
                exit_code: row.get(5)?,
                stdout_path: row.get(6)?,
                stderr_path: row.get(7)?,
                started_at: row.get(8)?,
                finished_at: row.get(9)?,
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

    /// Marks steps left `running` by a runner that no longer exists.
    pub fn abort_running_steps(&self, run_id: &str) -> Result<()> {
        self.write(|conn| {
            conn.execute(
                "UPDATE step_runs SET status = ?2, finished_at = ?3
                 WHERE run_id = ?1 AND status = ?4",
                (run_id, ABORTED, now(), RUNNING),
            )?;
            Ok(())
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
    pub fn prepare_retry(&self, run_id: &str, from_step: Option<&str>) -> Result<RunRecord> {
        self.write(|conn| {
            let run = self.get_run(run_id)?;
            if run.status != FAILED && run.status != ABORTED {
                bail!(
                    "cannot retry run `{run_id}`: it is {}, and only failed or aborted runs can be retried",
                    run.status
                );
            }
            if let Some(step) = from_step
                && !WorkflowSpec::parse(&run.workflow_yaml)?.has_step(step)
            {
                bail!("run `{run_id}` has no step `{step}`");
            }
            conn.execute(
                "UPDATE runs SET status = ?2, pid = NULL, finished_at = NULL, error = NULL,
                     exit_code = NULL
                 WHERE run_id = ?1",
                (run_id, RUNNING),
            )?;
            self.get_run(run_id)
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
        })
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
        db.update_run_pid("r", 42).unwrap();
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
        let refused = |from| db.prepare_retry("r", from).unwrap_err().to_string();
        assert!(refused(None).contains("it is running"));
        db.finish_run("r", SUCCEEDED, Some(0), None).unwrap();
        assert!(refused(None).contains("it is succeeded"));

        for status in [FAILED, ABORTED] {
            db.finish_run("r", status, Some(1), Some("boom")).unwrap();
            assert!(refused(Some("nope")).contains("no step `nope`"));
            assert_eq!(db.get_run("r").unwrap().status, status);
            let run = db.prepare_retry("r", Some("a")).unwrap();
            assert_eq!(run.status, RUNNING);
            assert_eq!(
                (run.finished_at, run.error, run.exit_code),
                (None, None, None)
            );
        }
    }
}
