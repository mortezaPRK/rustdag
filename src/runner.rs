//! Executes recorded runs: the DAG, bounded loops, `on_exit`, detach and stop.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::db::{
    self, ABORTED, Db, FAILED, LockHeld, NewStepRun, RUNNING, RunRecord, SKIPPED, SUCCEEDED,
    WAITING,
};
use crate::expr::{EvalContext, extract_json_path, interpolate, parse_expr};
use crate::process;
use crate::spec::{
    LoopSpec, OnExhaust, OnExitStepSpec, OutputExtract, StepSpec, WaitSpec, WorkflowSpec,
    topo_order,
};
use crate::telemetry::{self, Tracer};

const POLL: Duration = Duration::from_millis(25);
/// How long a step's process group has to exit after `SIGTERM`.
const KILL_GRACE: Duration = Duration::from_secs(2);
/// How long `on_exit` may keep running once a stop was requested. Together with
/// `KILL_GRACE` it stays within `STOP_TIMEOUT`.
const CLEANUP_BUDGET: Duration = Duration::from_secs(5);
/// How long `rd stop` waits before killing the runner.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// How often `--wait-lock` tries again.
const LOCK_POLL: Duration = Duration::from_millis(100);
/// Present in the log directory once `on_exit` has completed.
const ON_EXIT_MARKER: &str = "on_exit.done";
/// The process group of the step that is running, for a runner that died.
const PGID_FILE: &str = "active.pgid";

static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

extern "C" fn request_stop(_: libc::c_int) {
    STOP_REQUESTED.store(true, Ordering::SeqCst);
}

fn stop_requested() -> bool {
    STOP_REQUESTED.load(Ordering::SeqCst)
}

fn stop_signals() -> libc::sigset_t {
    // SAFETY: `sigemptyset` initializes the set before it is used.
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        set
    }
}

/// Installs the handlers for as long as it lives, so that cleaning up after
/// another run does not change how the rest of this process reacts to signals.
struct ScopedSignals([libc::sigaction; 2]);

impl ScopedSignals {
    fn install() -> Result<Self> {
        // SAFETY: a null new action only reads the current one.
        let previous = [libc::SIGTERM, libc::SIGINT].map(|signal| unsafe {
            let mut old: libc::sigaction = std::mem::zeroed();
            libc::sigaction(signal, std::ptr::null(), &mut old);
            old
        });
        let guard = Self(previous);
        install_signal_handlers()?;
        Ok(guard)
    }
}

impl Drop for ScopedSignals {
    fn drop(&mut self) {
        for (signal, old) in [libc::SIGTERM, libc::SIGINT].into_iter().zip(&self.0) {
            // SAFETY: `old` was filled in by `sigaction`.
            unsafe { libc::sigaction(signal, old, std::ptr::null_mut()) };
        }
    }
}

/// Turns `SIGTERM` and `SIGINT` into a clean shutdown.
pub fn install_signal_handlers() -> Result<()> {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: the handler only stores to an atomic.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = request_stop as extern "C" fn(libc::c_int) as libc::sighandler_t;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            if libc::sigaction(signal, &action, std::ptr::null_mut()) != 0 {
                return Err(std::io::Error::last_os_error())
                    .context("cannot install signal handler");
            }
        }
    }
    // A detached runner starts with these blocked, so that an early `rd stop`
    // is delivered here instead of killing it.
    // SAFETY: the set is initialized.
    unsafe { libc::sigprocmask(libc::SIG_UNBLOCK, &stop_signals(), std::ptr::null_mut()) };
    Ok(())
}

#[derive(Clone, Copy)]
pub enum ExecMode<'a> {
    Start,
    Retry { from_step: Option<&'a str> },
    Resume,
}

/// Runs `__exec` for a recorded run in a new session and stores its PID.
pub fn detach(
    db: &Db,
    db_file: &Path,
    run_id: &str,
    mode: ExecMode<'_>,
    generation: i64,
) -> Result<u32> {
    let spawn = || -> Result<Child> {
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.arg("--db").arg(db_file).arg("__exec");
        match mode {
            ExecMode::Start => {}
            ExecMode::Retry { from_step } => {
                cmd.arg("--retry");
                if let Some(step) = from_step {
                    cmd.arg(format!("--from-step={step}"));
                }
            }
            ExecMode::Resume => {
                cmd.arg("--resume");
            }
        }
        cmd.arg("--owner-pid")
            .arg(std::process::id().to_string())
            .arg("--generation")
            .arg(generation.to_string())
            .arg("--")
            .arg(run_id);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let signals = stop_signals();
        // SAFETY: only async-signal-safe calls between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                libc::sigprocmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut());
                Ok(())
            });
        }
        Ok(cmd.spawn()?)
    };
    match spawn() {
        Ok(child) => {
            db.transfer_run_pid(run_id, generation, std::process::id(), child.id())?;
            Ok(child.id())
        }
        Err(e) => {
            let error = format!("cannot start the runner: {e:#}");
            let _ = db.abort_running_steps(run_id);
            db.finish_run(run_id, FAILED, None, Some(&error))?;
            bail!(error)
        }
    }
}

/// Repeats `attempt` for as long as it fails with [`LockHeld`] and either the
/// holder turns out to be dead or `wait` is set.
pub fn with_lock<T>(db: &Db, wait: bool, mut attempt: impl FnMut() -> Result<T>) -> Result<T> {
    // A detaching caller has no handlers yet, and may have inherited ignored
    // signals. A wait has to be cancellable all the same.
    let _signals = wait.then(ScopedSignals::install).transpose()?;
    loop {
        let error = match attempt() {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let Some(held) = error.downcast_ref::<LockHeld>() else {
            return Err(error);
        };
        let reclaimed = reconcile(db, &db.get_run(&held.holder_run_id)?)?;
        if !reclaimed {
            if !wait {
                return Err(error);
            }
            std::thread::sleep(LOCK_POLL);
        }
        if stop_requested() {
            bail!("interrupted while acquiring lock `{}`", held.lock_key);
        }
    }
}

/// Moves a run back to `running`, ready for `execute` in retry mode.
pub fn prepare_retry(
    db: &Db,
    run_id: &str,
    from_step: Option<&str>,
    pid: u32,
) -> Result<RunRecord> {
    let run = with_lock(db, false, || db.prepare_retry(run_id, from_step, pid))?;
    if let Err(e) = telemetry::new_root_span(db, run_id) {
        eprintln!("warning: cannot trace run `{run_id}`: {e:#}");
    }
    remove_if_present(&db.log_dir_for_run(run_id).join(ON_EXIT_MARKER))?;
    Ok(run)
}

/// Executes a `running` run to completion (or until it pauses at a `wait` step)
/// and records its outcome, returning the resulting `RunRecord` snapshot.
pub fn execute(
    db: &Db,
    run_id: &str,
    mode: ExecMode<'_>,
    owner_pid: Option<u32>,
    generation: i64,
) -> Result<RunRecord> {
    install_signal_handlers()?;
    if !db.claim_exec_pid(run_id, generation, owner_pid, std::process::id())? {
        let run = db.get_run(run_id)?;
        bail!("run `{run_id}` is {}, not owned by this runner", run.status);
    }
    let run = db.get_run(run_id)?;

    let tracer = Tracer::for_run(db, run_id, true);
    let runner = match Runner::new(db, run) {
        Ok(mut runner) => {
            runner.tracer = tracer.as_ref();
            runner
        }
        Err(e) => {
            let _ = db.abort_running_steps(run_id);
            let finished = db.finish_run(run_id, FAILED, None, Some(&format!("{e:#}")))?;
            if let Some(tracer) = &tracer {
                tracer.run_stopped(db, &finished);
            }
            return Ok(finished);
        }
    };
    let outcome = runner
        .run_dag(mode)
        .unwrap_or_else(|e| Outcome::failed(None, format!("{e:#}")));
    let run = settle(db, &runner, outcome)?;
    if let Some(tracer) = &tracer {
        tracer.run_stopped(db, &run);
    }
    Ok(run)
}

/// Records how a run that went through its DAG ended, or that it paused.
fn settle(db: &Db, runner: &Runner, mut outcome: Outcome) -> Result<RunRecord> {
    let run_id = &runner.run_id;
    if stop_requested() {
        outcome = Outcome::Aborted;
    }
    if let Outcome::Waiting { pending } = outcome {
        return db.pause_run(run_id, &pending);
    }
    if matches!(outcome, Outcome::Aborted) {
        db.abort_running_steps(run_id)?;
    }
    let cleanup = runner.run_on_exit();
    if matches!(outcome, Outcome::Succeeded) {
        outcome = cleanup;
    }
    if stop_requested() {
        outcome = Outcome::Aborted;
    }
    match outcome {
        Outcome::Succeeded => db.finish_run(run_id, SUCCEEDED, Some(0), None),
        Outcome::Failed { exit_code, error } => {
            db.finish_run(run_id, FAILED, exit_code, Some(&error))
        }
        Outcome::Aborted => db.finish_run(run_id, ABORTED, None, Some("stopped")),
        Outcome::Waiting { .. } => unreachable!("waiting outcome handled before on_exit"),
    }
}

/// Stops a `running` or `waiting` run and returns its resulting status.
pub fn stop(db: &Db, run_id: &str) -> Result<String> {
    let initial = db.get_run(run_id)?;
    let target_gen = initial.generation;
    let mut first = true;
    'outer: loop {
        let run = if first {
            initial.clone()
        } else {
            db.get_run(run_id)?
        };
        let is_first = std::mem::replace(&mut first, false);
        if run.generation != target_gen {
            return Ok(run.status);
        }
        if run.status == WAITING {
            if db.claim_waiting_for_stop(run_id, target_gen, std::process::id())? {
                install_signal_handlers()?;
                return finalize_claimed_run(db, run_id, "stopped");
            }
            continue;
        }
        if run.status != RUNNING {
            if is_first {
                bail!(
                    "cannot stop run `{run_id}`: it is {}, not running or waiting",
                    run.status
                );
            }
            return Ok(run.status);
        }
        let pid = run
            .pid
            .and_then(|p| libc::pid_t::try_from(p).ok())
            .filter(|&p| p > 1 && process::alive(p, run.pid_start_time));
        if let Some(pid) = pid {
            kill(pid, libc::SIGTERM);
            let deadline = Instant::now() + STOP_TIMEOUT;
            while Instant::now() < deadline {
                // Checked before the status, so a runner that exits in between is
                // not mistaken for one that died while running.
                let gone = !process::alive(pid, run.pid_start_time);
                let current = db.get_run(run_id)?;
                if current.generation != target_gen {
                    return Ok(current.status);
                }
                if current.status == WAITING {
                    continue 'outer;
                }
                if current.status != RUNNING {
                    return Ok(current.status);
                }
                if current.pid != run.pid {
                    continue 'outer;
                }
                if gone {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            if process::alive(pid, run.pid_start_time) {
                let current = db.get_run(run_id)?;
                if current.generation != target_gen {
                    return Ok(current.status);
                }
                if current.status != RUNNING || current.pid != run.pid {
                    continue 'outer;
                }
                // SAFETY: `getpgid` has no memory effects.
                if unsafe { libc::getpgid(pid) } == pid {
                    kill(-pid, libc::SIGKILL);
                }
                kill(pid, libc::SIGKILL);
            }
        }
        if db.claim_dead_run_for_stop(
            run_id,
            target_gen,
            run.pid,
            run.pid_start_time,
            std::process::id(),
        )? {
            install_signal_handlers()?;
            return finalize_claimed_run(db, run_id, "stopped");
        }
    }
}

/// Aborts a `running` run whose owner process is gone. Returns whether it did;
/// of concurrent callers only the one that claims the run cleans up after it.
pub fn reconcile(db: &Db, run: &RunRecord) -> Result<bool> {
    let Some(pid) = run.pid else {
        return Ok(false);
    };
    let alive = libc::pid_t::try_from(pid).is_ok_and(|pid| process::alive(pid, run.pid_start_time));
    if run.status != RUNNING || alive {
        return Ok(false);
    }
    let _signals = ScopedSignals::install()?;
    if !db.claim_dead_run_for_stop(
        &run.run_id,
        run.generation,
        run.pid,
        run.pid_start_time,
        std::process::id(),
    )? {
        return Ok(false);
    }
    let reason = format!("owner process {pid} exited unexpectedly");
    finalize_claimed_run(db, &run.run_id, &reason)?;
    Ok(true)
}

/// Reconciles every run whose owner died, going on past failures. Returns the
/// IDs of the aborted runs and the failures.
pub fn reconcile_all(db: &Db) -> Result<(Vec<String>, Vec<anyhow::Error>)> {
    let (mut aborted, mut errors) = (Vec::new(), Vec::new());
    for run in db.list_runs(Some(RUNNING))? {
        // A signal received while cleaning up ends the sweep.
        if stop_requested() {
            break;
        }
        match reconcile(db, &run) {
            Ok(true) => aborted.push(run.run_id),
            Ok(false) => {}
            Err(e) => errors.push(e.context(format!("cannot reconcile run `{}`", run.run_id))),
        }
    }
    Ok((aborted, errors))
}

/// Cleans up after a runner that can no longer do so itself.
/// Caller must have already atomically set `status = RUNNING, pid = std::process::id()`.
fn finalize_claimed_run(db: &Db, run_id: &str, reason: &str) -> Result<String> {
    let run = db.get_run(run_id)?;
    let log_dir = db.log_dir_for_run(run_id);
    let pgid_file = log_dir.join(PGID_FILE);
    if let Some(pgid) = std::fs::read_to_string(&pgid_file)
        .ok()
        .and_then(|s| parse_pgid(&s))
    {
        terminate_group(pgid, None);
    }
    remove_if_present(&pgid_file)?;
    db.abort_running_steps(run_id)?;
    let mut error = reason.to_string();
    // A run that was never traced is not attached to this process's trace.
    let tracer = Tracer::for_run(db, run_id, false);
    if !log_dir.join(ON_EXIT_MARKER).exists() {
        match Runner::new(db, run) {
            Ok(mut runner) => {
                // Enforce CLEANUP_BUDGET, as for a runner that was told to stop.
                runner.stopping = true;
                runner.tracer = tracer.as_ref();
                runner.run_on_exit();
            }
            Err(e) => error = format!("{reason}; cannot run on_exit: {e:#}"),
        }
    }
    let finished = db.finish_run(run_id, ABORTED, None, Some(&error))?;
    if let Some(tracer) = &tracer {
        tracer.run_stopped(db, &finished);
    }
    Ok(finished.status)
}

fn kill(pid: libc::pid_t, signal: libc::c_int) -> bool {
    // SAFETY: `kill` has no memory effects.
    unsafe { libc::kill(pid, signal) == 0 }
}

/// The group recorded in `PGID_FILE`, unless its leader's PID now belongs to
/// another process, as after a reboot.
fn parse_pgid(content: &str) -> Option<libc::pid_t> {
    let mut fields = content.split_whitespace();
    let pgid: libc::pid_t = fields.next()?.parse().ok().filter(|&p| p > 1)?;
    let started = fields.next().and_then(|f| f.parse::<i64>().ok());
    let reused = started.is_some()
        && u32::try_from(pgid)
            .ok()
            .and_then(process::start_time)
            .is_some_and(|now| Some(now) != started);
    (!reused).then_some(pgid)
}

/// `SIGTERM`, then `SIGKILL` for whatever is left after `KILL_GRACE`.
fn terminate_group(pgid: libc::pid_t, mut leader: Option<&mut Child>) {
    kill(-pgid, libc::SIGTERM);
    let deadline = Instant::now() + KILL_GRACE;
    while Instant::now() < deadline {
        if let Some(child) = &mut leader {
            // Reap the leader so that it does not keep the group alive.
            let _ = child.try_wait();
        }
        if !process::exists(-pgid) {
            break;
        }
        std::thread::sleep(POLL);
    }
    kill(-pgid, libc::SIGKILL);
    if let Some(child) = leader {
        let _ = child.wait();
    }
}

fn remove_if_present(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            Err(e).with_context(|| format!("cannot remove {}", path.display()))
        }
        _ => Ok(()),
    }
}

enum Outcome {
    Succeeded,
    Waiting {
        pending: Vec<String>,
    },
    Failed {
        exit_code: Option<i32>,
        error: String,
    },
    Aborted,
}

impl Outcome {
    fn failed(exit_code: Option<i32>, error: String) -> Self {
        Self::Failed { exit_code, error }
    }
}

/// One script to execute: a top-level, loop child or `on_exit` step.
struct Task<'a> {
    id: &'a str,
    loop_id: Option<&'a str>,
    /// 1-based inside a loop, 0 outside.
    iteration: u32,
    run: &'a str,
    working_dir: Option<&'a str>,
    env: &'a BTreeMap<String, String>,
    when: Option<&'a str>,
    outputs: &'a BTreeMap<String, OutputExtract>,
    cleanup: bool,
}

impl<'a> Task<'a> {
    fn from_step(step: &'a StepSpec, loop_id: Option<&'a str>, iteration: u32) -> Self {
        Self {
            id: &step.id,
            loop_id,
            iteration,
            run: step.run.as_deref().unwrap_or_default(),
            working_dir: step.working_dir.as_deref(),
            env: &step.env,
            when: step.when.as_deref(),
            outputs: &step.outputs,
            cleanup: false,
        }
    }

    fn from_on_exit(step: &'a OnExitStepSpec) -> Self {
        Self {
            id: &step.id,
            loop_id: None,
            iteration: 0,
            run: &step.run,
            working_dir: step.working_dir.as_deref(),
            env: &step.env,
            when: step.when.as_deref(),
            outputs: &step.outputs,
            cleanup: true,
        }
    }
}

struct Runner<'a> {
    db: &'a Db,
    run_id: String,
    spec: WorkflowSpec,
    params: BTreeMap<String, String>,
    pending_steps: BTreeSet<String>,
    workflow_path: PathBuf,
    log_dir: PathBuf,
    cleanup_deadline: Cell<Option<Instant>>,
    /// Cleaning up a run that is being aborted, without a signal saying so.
    stopping: bool,
    tracer: Option<&'a Tracer>,
}

impl<'a> Runner<'a> {
    fn new(db: &'a Db, run: RunRecord) -> Result<Self> {
        let log_dir = db.log_dir_for_run(&run.run_id);
        std::fs::create_dir_all(&log_dir)
            .with_context(|| format!("cannot create {}", log_dir.display()))?;
        let pending_steps = match &run.pending_steps_json {
            Some(json) => serde_json::from_str(json)?,
            None => BTreeSet::new(),
        };
        Ok(Self {
            db,
            spec: WorkflowSpec::parse(&run.workflow_yaml)?,
            params: serde_json::from_str(&run.params_json)?,
            pending_steps,
            workflow_path: PathBuf::from(run.workflow_path),
            run_id: run.run_id,
            log_dir,
            cleanup_deadline: Cell::new(None),
            stopping: false,
            tracer: None,
        })
    }

    fn context(&self, loop_index: Option<u32>) -> Result<EvalContext> {
        let outputs = self.db.get_latest_outputs(&self.run_id)?;
        let loop_meta = self
            .spec
            .steps
            .iter()
            .filter(|s| s.loop_spec.is_some())
            .filter_map(|s| {
                let meta = outputs.get(&s.id)?;
                let iterations = meta.get("iterations")?.parse().ok()?;
                let exhausted = meta.get("exhausted")?.parse().ok()?;
                Some((s.id.clone(), (iterations, exhausted)))
            })
            .collect();
        Ok(EvalContext {
            run_id: self.run_id.clone(),
            params: self.params.clone(),
            outputs,
            loop_index,
            loop_meta,
        })
    }

    /// Whether a `when` or `until` expression holds.
    fn holds(&self, source: &str, loop_index: Option<u32>) -> Result<bool> {
        Ok(parse_expr(source)?.is_true(&self.context(loop_index)?))
    }

    fn run_dag(&self, mode: ExecMode<'_>) -> Result<Outcome> {
        remove_if_present(&self.log_dir.join(ON_EXIT_MARKER))?;
        let (skip, forced) = match mode {
            ExecMode::Start => (BTreeSet::new(), BTreeSet::new()),
            ExecMode::Retry { from_step } => self.skip_succeeded(from_step, false)?,
            ExecMode::Resume => self.skip_succeeded(None, true)?,
        };
        let order = topo_order(&self.spec.steps)?;
        let mut remaining_forced: BTreeSet<String> =
            forced.into_iter().map(str::to_string).collect();
        if !matches!(mode, ExecMode::Start) {
            let initial_pending: Vec<String> = order
                .iter()
                .map(|&i| self.spec.steps[i].id.as_str())
                .filter(|id| remaining_forced.contains(*id))
                .map(str::to_string)
                .collect();
            self.db.set_pending_steps(&self.run_id, &initial_pending)?;
        }
        for i in order {
            if stop_requested() {
                let pending: Vec<String> = remaining_forced.into_iter().collect();
                self.db.set_pending_steps(&self.run_id, &pending)?;
                return Ok(Outcome::Aborted);
            }
            let step = &self.spec.steps[i];
            if skip.contains(step.id.as_str()) {
                continue;
            }
            let outcome = if let Some(body) = &step.loop_spec {
                if matches!(mode, ExecMode::Resume)
                    && let Some(row) = self.db.find_running_loop_step_run(&self.run_id, &step.id)?
                {
                    self.resume_loop(&step.id, body, row)?
                } else {
                    self.db.clear_outputs(&self.run_id, &step.id)?;
                    self.run_loop(step, body)?
                }
            } else if let Some(wait) = &step.wait {
                self.db.clear_outputs(&self.run_id, &step.id)?;
                self.run_wait(step, wait, None, 0)?
            } else {
                self.db.clear_outputs(&self.run_id, &step.id)?;
                self.run_task(&Task::from_step(step, None, 0))?
            };
            match outcome {
                Outcome::Succeeded => {
                    remaining_forced.remove(step.id.as_str());
                }
                Outcome::Waiting { .. } => {
                    remaining_forced.remove(&step.id);
                    let pending: Vec<String> = remaining_forced.into_iter().collect();
                    self.db.set_pending_steps(&self.run_id, &pending)?;
                    return Ok(Outcome::Waiting { pending });
                }
                Outcome::Failed { .. } | Outcome::Aborted => {
                    let pending: Vec<String> = remaining_forced.into_iter().collect();
                    self.db.set_pending_steps(&self.run_id, &pending)?;
                    return Ok(outcome);
                }
            }
        }
        self.db.set_pending_steps(&self.run_id, &[])?;
        Ok(Outcome::Succeeded)
    }

    /// Returns `(skip, forced)` for top-level steps on retry or resume:
    /// `skip` are steps left alone; `forced` are steps that must run (explicit
    /// targets, their dependents, and incomplete or stale steps).
    fn skip_succeeded(
        &self,
        from_step: Option<&str>,
        include_skipped: bool,
    ) -> Result<(BTreeSet<&str>, BTreeSet<&str>)> {
        let deps: HashMap<&str, &[String]> = self
            .spec
            .steps
            .iter()
            .map(|s| (s.id.as_str(), s.depends.as_slice()))
            .collect();
        // Per step: the position of its latest meaningful completion and its latest status.
        let mut history: HashMap<String, (Option<usize>, String)> = HashMap::new();
        for (position, row) in self
            .db
            .list_step_runs(&self.run_id)?
            .into_iter()
            .enumerate()
        {
            if row.loop_id.is_some() {
                continue;
            }
            let advance = if row.status == SUCCEEDED {
                true
            } else if row.status == SKIPPED {
                let (prev_pos, prev_status) = history
                    .get(&row.step_id)
                    .map(|(p, s)| (*p, s.as_str()))
                    .unwrap_or((None, ""));
                prev_status != SKIPPED
                    || deps
                        .get(row.step_id.as_str())
                        .into_iter()
                        .flat_map(|ds| ds.iter())
                        .any(|d| history.get(d).and_then(|h| h.0) > prev_pos)
            } else {
                false
            };
            let entry = history.entry(row.step_id).or_default();
            if advance {
                entry.0 = Some(position);
            }
            entry.1 = row.status;
        }
        let completed_at = |id: &str| history.get(id).and_then(|h| h.0);

        let mut forced = BTreeSet::new();
        let mut skip = BTreeSet::new();
        for i in topo_order(&self.spec.steps)? {
            let step = &self.spec.steps[i];
            let id = step.id.as_str();
            let targeted = from_step.is_some_and(|target| {
                id == target
                    || step
                        .loop_spec
                        .as_ref()
                        .is_some_and(|l| l.steps.iter().any(|c| c.id == target))
            }) || self.pending_steps.contains(id);
            if targeted || step.depends.iter().any(|d| forced.contains(d.as_str())) {
                forced.insert(id);
                continue;
            }
            let latest = history.get(id).map(|h| h.1.as_str());
            let stale = step
                .depends
                .iter()
                .any(|d| completed_at(d) > completed_at(id));
            if latest == Some(SUCCEEDED) && !stale {
                skip.insert(id);
            } else if latest == Some(SKIPPED) && !stale {
                if include_skipped {
                    skip.insert(id);
                }
            } else {
                forced.insert(id);
            }
        }
        Ok((skip, forced))
    }

    fn run_wait(
        &self,
        step: &StepSpec,
        wait: &WaitSpec,
        loop_id: Option<&str>,
        iteration: u32,
    ) -> Result<Outcome> {
        let loop_index = (iteration > 0).then_some(iteration);
        if let Some(when) = &step.when
            && !self.holds(when, loop_index)?
        {
            self.record_skipped(&step.id, loop_id, iteration)?;
            return Ok(Outcome::Succeeded);
        }
        let prompt = match &wait.prompt {
            Some(template) => {
                let ctx = self.context(loop_index)?;
                Some(interpolate(template, &ctx))
            }
            None => None,
        };
        let attempt = self.db.next_attempt(&self.run_id, &step.id, iteration)?;
        self.db.insert_waiting_step_run(
            &NewStepRun {
                run_id: &self.run_id,
                step_id: &step.id,
                loop_id,
                iteration,
                attempt,
                stdout_path: None,
                stderr_path: None,
            },
            prompt.as_deref(),
        )?;
        Ok(Outcome::Waiting {
            pending: Vec::new(),
        })
    }

    fn run_loop(&self, step: &StepSpec, body: &LoopSpec) -> Result<Outcome> {
        for child in &body.steps {
            self.db.clear_outputs(&self.run_id, &child.id)?;
        }
        if let Some(when) = &step.when
            && !self.holds(when, None)?
        {
            self.record_skipped(&step.id, None, 0)?;
            return Ok(Outcome::Succeeded);
        }
        let row = self.insert_step_run(&step.id, None, 0, None)?;
        self.finish_loop_iteration(row, self.iterate(&step.id, body, 1, &BTreeSet::new()))
    }

    fn resume_loop(&self, loop_id: &str, body: &LoopSpec, row: i64) -> Result<Outcome> {
        let step_runs = self.db.list_step_runs(&self.run_id)?;
        let child_rows: Vec<_> = match step_runs
            .iter()
            .rposition(|r| r.step_id == loop_id && r.loop_id.is_none())
        {
            Some(idx) => step_runs[idx + 1..]
                .iter()
                .filter(|r| r.loop_id.as_deref() == Some(loop_id))
                .collect(),
            None => Vec::new(),
        };
        let start_iter = child_rows.iter().map(|r| r.iteration).max().unwrap_or(1);
        let done_in_start_iter: BTreeSet<String> = child_rows
            .iter()
            .filter(|r| r.iteration == start_iter && (r.status == SUCCEEDED || r.status == SKIPPED))
            .map(|r| r.step_id.clone())
            .collect();
        self.finish_loop_iteration(
            row,
            self.iterate(loop_id, body, start_iter, &done_in_start_iter),
        )
    }

    fn finish_loop_iteration(&self, row: i64, result: Result<Outcome>) -> Result<Outcome> {
        match result {
            Ok(Outcome::Waiting { pending }) => {
                self.db.pause_step_run(row)?;
                Ok(Outcome::Waiting { pending })
            }
            Ok(outcome) => {
                let (status, code) = match &outcome {
                    Outcome::Succeeded => (SUCCEEDED, Some(0)),
                    Outcome::Failed { exit_code, .. } => (FAILED, *exit_code),
                    Outcome::Aborted => (ABORTED, None),
                    Outcome::Waiting { .. } => unreachable!(),
                };
                self.db.finish_step_run(row, status, code)?;
                Ok(outcome)
            }
            Err(e) => {
                self.db.finish_step_run(row, FAILED, None)?;
                Err(e)
            }
        }
    }

    fn iterate(
        &self,
        loop_id: &str,
        body: &LoopSpec,
        start_iter: u32,
        done_in_start_iter: &BTreeSet<String>,
    ) -> Result<Outcome> {
        let record = |iterations: u32, exhausted: bool| -> Result<()> {
            for (key, value) in [
                ("iterations", iterations.to_string()),
                ("exhausted", exhausted.to_string()),
            ] {
                self.db
                    .upsert_output(&self.run_id, loop_id, 0, key, &value)?;
            }
            Ok(())
        };
        let order = topo_order(&body.steps)?;
        for iteration in start_iter..=body.max {
            for &i in &order {
                if stop_requested() {
                    return Ok(Outcome::Aborted);
                }
                let child = &body.steps[i];
                if iteration == start_iter && done_in_start_iter.contains(&child.id) {
                    continue;
                }
                let outcome = if let Some(wait) = &child.wait {
                    self.run_wait(child, wait, Some(loop_id), iteration)?
                } else {
                    let task = Task::from_step(child, Some(loop_id), iteration);
                    self.run_task(&task)?
                };
                if matches!(outcome, Outcome::Failed { .. }) {
                    record(iteration, false)?;
                }
                if !matches!(outcome, Outcome::Succeeded) {
                    return Ok(outcome);
                }
            }
            if let Some(until) = &body.until
                && self.holds(until, Some(iteration))?
            {
                record(iteration, false)?;
                return Ok(Outcome::Succeeded);
            }
        }
        record(body.max, true)?;
        Ok(match (&body.until, body.on_exhaust) {
            (Some(_), OnExhaust::Fail) => Outcome::failed(
                Some(1),
                format!(
                    "loop `{loop_id}` exhausted {} iterations without `until` becoming true",
                    body.max
                ),
            ),
            _ => Outcome::Succeeded,
        })
    }

    /// Runs every `on_exit` step, even after one fails, and returns the first
    /// failure.
    fn run_on_exit(&self) -> Outcome {
        let mut outcome = Outcome::Succeeded;
        for step in &self.spec.on_exit {
            let task = Task::from_on_exit(step);
            let result = self
                .db
                .clear_outputs(&self.run_id, &step.id)
                .and_then(|()| self.run_task(&task))
                .unwrap_or_else(|e| Outcome::failed(None, format!("{e:#}")));
            if matches!(outcome, Outcome::Succeeded) {
                outcome = result;
            }
        }
        // Without the marker, `rd stop` may run `on_exit` again after a crash.
        let _ = File::create(self.log_dir.join(ON_EXIT_MARKER));
        outcome
    }

    fn insert_step_run(
        &self,
        step_id: &str,
        loop_id: Option<&str>,
        iteration: u32,
        logs: Option<(&Path, &Path)>,
    ) -> Result<i64> {
        self.db.insert_step_run(&NewStepRun {
            run_id: &self.run_id,
            step_id,
            loop_id,
            iteration,
            attempt: self.db.next_attempt(&self.run_id, step_id, iteration)?,
            stdout_path: logs.map(|l| l.0),
            stderr_path: logs.map(|l| l.1),
        })
    }

    fn record_skipped(&self, step_id: &str, loop_id: Option<&str>, iteration: u32) -> Result<()> {
        let row = self.insert_step_run(step_id, loop_id, iteration, None)?;
        self.db.finish_step_run(row, SKIPPED, None)
    }

    fn run_task(&self, task: &Task) -> Result<Outcome> {
        let loop_index = (task.iteration > 0).then_some(task.iteration);
        if let Some(when) = task.when
            && !self.holds(when, loop_index)?
        {
            self.record_skipped(task.id, task.loop_id, task.iteration)?;
            return Ok(Outcome::Succeeded);
        }

        let attempt = self
            .db
            .next_attempt(&self.run_id, task.id, task.iteration)?;
        let mut stem = task.id.to_string();
        if task.iteration > 0 {
            stem += &format!(".iter{}", task.iteration);
        }
        stem += &format!(".attempt{attempt}");
        let file = |suffix: &str| self.log_dir.join(format!("{stem}.{suffix}"));
        let (stdout, stderr, output) = (file("stdout.log"), file("stderr.log"), file("output"));

        let row = self.insert_step_run(
            task.id,
            task.loop_id,
            task.iteration,
            Some((&stdout, &stderr)),
        )?;
        let result = self.run_script(task, row, loop_index, &stdout, &stderr, &output);
        let _ = std::fs::remove_file(&output);

        let outcome = match result {
            Ok(None) => Outcome::Aborted,
            Ok(Some(0)) => Outcome::Succeeded,
            Ok(Some(code)) => Outcome::failed(
                Some(code),
                format!("step `{}` failed with exit code {code}", task.id),
            ),
            Err(e) => {
                let message = format!("step `{}` failed: {e:#}", task.id);
                if let Ok(mut log) = OpenOptions::new().create(true).append(true).open(&stderr) {
                    let _ = writeln!(log, "rd: {message}");
                }
                Outcome::failed(Some(1), message)
            }
        };
        let (status, code) = match &outcome {
            Outcome::Succeeded => (SUCCEEDED, Some(0)),
            Outcome::Failed { exit_code, .. } => (FAILED, *exit_code),
            Outcome::Aborted => (ABORTED, None),
            Outcome::Waiting { .. } => unreachable!("run_task does not return Waiting"),
        };
        self.db.finish_step_run(row, status, code)?;
        // An export here would eat into the time left to clean up and to record the
        // outcome before `rd stop` kills the runner, so these spans go with the last one.
        if let Some(tracer) = self.tracer
            && !task.cleanup
            && !stop_requested()
        {
            tracer.steps_finished(self.db);
        }
        Ok(outcome)
    }

    fn working_dir(&self, step: Option<&str>, ctx: &EvalContext) -> Result<PathBuf> {
        let mut dir = match self.workflow_path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => std::env::current_dir()?,
        };
        // A relative directory builds on the less specific one.
        for next in [self.spec.working_dir.as_deref(), step]
            .into_iter()
            .flatten()
        {
            let next = interpolate(next, ctx);
            dir = dir.join(db::expand_tilde(Path::new(&next))?);
        }
        if !dir.is_dir() {
            bail!("working directory {} does not exist", dir.display());
        }
        Ok(dir)
    }

    /// Runs the script and ingests its outputs. Returns the exit code, or
    /// `None` if the step was aborted.
    fn run_script(
        &self,
        task: &Task,
        row: i64,
        loop_index: Option<u32>,
        stdout: &Path,
        stderr: &Path,
        output: &Path,
    ) -> Result<Option<i32>> {
        let ctx = self.context(loop_index)?;
        let create = |path: &Path| {
            File::create(path).with_context(|| format!("cannot create {}", path.display()))
        };
        create(output)?;
        let dir = self.working_dir(task.working_dir, &ctx)?;

        let mut cmd = Command::new(self.spec.shell());
        cmd.arg("-c")
            .arg(interpolate(task.run, &ctx))
            .current_dir(&dir)
            .stdin(Stdio::null())
            .stdout(create(stdout)?)
            .stderr(create(stderr)?)
            .process_group(0)
            .envs(&self.params)
            .env("RD_RUN_ID", &self.run_id)
            .env("RD_STEP_ID", task.id)
            .env("RD_OUTPUT_FILE", output);
        match loop_index {
            Some(i) => cmd.env("RD_LOOP_INDEX", i.to_string()),
            None => cmd.env_remove("RD_LOOP_INDEX"),
        };
        if let Some(tracer) = self.tracer {
            tracer.inject(&mut cmd, row);
        }
        for (name, value) in self.spec.env.iter().chain(task.env) {
            cmd.env(name, interpolate(value, &ctx));
        }
        let mut child = cmd
            .spawn()
            .with_context(|| format!("cannot run `{}` in {}", self.spec.shell(), dir.display()))?;

        let pgid_file = self.log_dir.join(PGID_FILE);
        let started = process::start_time(child.id())
            .map(|s| format!(" {s}"))
            .unwrap_or_default();
        let _ = std::fs::write(&pgid_file, format!("{}{started}", child.id()));
        let status = self.wait(&mut child, task.cleanup);
        let _ = std::fs::remove_file(&pgid_file);
        let Some(status) = status? else {
            return Ok(None);
        };
        // As a shell reports a command killed by a signal.
        let code = status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or_default());
        if code == 0 {
            self.ingest_outputs(task, stdout, output)?;
        }
        Ok(Some(code))
    }

    /// Waits for a step, terminating it on a stop request. `on_exit` steps keep
    /// running, but only within `CLEANUP_BUDGET` once a stop was requested.
    fn wait(&self, child: &mut Child, cleanup: bool) -> Result<Option<ExitStatus>> {
        let pgid = libc::pid_t::try_from(child.id())?;
        loop {
            if let Some(status) = child.try_wait()? {
                // A stop may reach the step before the runner sees it.
                let aborted = !cleanup && stop_requested();
                if aborted {
                    terminate_group(pgid, None);
                }
                return Ok((!aborted).then_some(status));
            }
            let abort = (self.stopping && cleanup || stop_requested()) && {
                !cleanup || {
                    let deadline = self
                        .cleanup_deadline
                        .get()
                        .unwrap_or_else(|| Instant::now() + CLEANUP_BUDGET);
                    self.cleanup_deadline.set(Some(deadline));
                    Instant::now() >= deadline
                }
            };
            if abort {
                terminate_group(pgid, Some(child));
                return Ok(None);
            }
            std::thread::sleep(POLL);
        }
    }

    fn ingest_outputs(&self, task: &Task, stdout: &Path, output: &Path) -> Result<()> {
        let mut values = BTreeMap::new();
        match std::fs::read(output) {
            Ok(bytes) => {
                for line in String::from_utf8_lossy(&bytes).lines() {
                    if let Some((key, value)) = line.split_once('=') {
                        values.insert(key.to_string(), value.to_string());
                    }
                }
            }
            // The step may have removed the file.
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e).context("cannot read RD_OUTPUT_FILE"),
        }
        if !task.outputs.is_empty() {
            let text = std::fs::read(stdout).context("cannot read stdout")?;
            let json: serde_json::Value =
                serde_json::from_str(String::from_utf8_lossy(&text).trim())
                    .context("`outputs` needs stdout to be a single JSON document")?;
            for (key, extract) in task.outputs {
                if let Some(value) = extract_json_path(&json, &extract.json) {
                    values.insert(key.clone(), value);
                }
            }
        }
        for (key, value) in values {
            self.db
                .upsert_output(&self.run_id, task.id, task.iteration, &key, &value)?;
        }
        Ok(())
    }
}
