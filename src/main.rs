mod db;
mod expr;
mod process;
mod runner;
mod spec;
mod telemetry;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::bail;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;

use crate::db::{Db, LockHeld, NewRun, RunRecord, StepRun};
use crate::runner::ExecMode;
use crate::spec::{WorkflowSpec, topo_order};

/// A serverless, CLI-only local workflow runner
#[derive(Parser)]
#[command(name = "rd", version)]
struct Cli {
    /// Print machine-readable JSON
    #[arg(long, global = true)]
    json: bool,
    /// Database path [default: ~/.local/share/rustdag/rustdag.db]
    #[arg(long, global = true, env = "RUSTDAG_DB", value_name = "PATH")]
    db: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check a workflow file
    Validate { workflow: PathBuf },
    /// Start a run of a workflow
    Start {
        workflow: PathBuf,
        /// Run ID [default: a new ULID]
        #[arg(long, value_name = "ID")]
        run_id: Option<String>,
        /// Run in the background and return immediately
        #[arg(long)]
        detach: bool,
        /// Refuse to run alongside another run with this key [default: the workflow's `concurrency_key`]
        #[arg(long, value_name = "KEY")]
        lock_key: Option<String>,
        /// Wait for the lock key instead of failing
        #[arg(long)]
        wait_lock: bool,
        /// Attach a tag to the run
        #[arg(long = "tag", value_name = "K=V")]
        tags: Vec<String>,
        /// Set a workflow parameter
        #[arg(long = "param", value_name = "K=V")]
        params: Vec<String>,
        /// Workflow parameters, as with --param
        #[arg(last = true, value_name = "K=V")]
        trailing_params: Vec<String>,
    },
    /// Show a run and its steps
    Status { run_id: String },
    /// List runs
    List {
        #[arg(long)]
        status: Option<Status>,
        /// Only runs with this tag; repeat to require several
        #[arg(long = "tag", value_name = "K=V")]
        tags: Vec<String>,
        /// Show at most this many runs, newest first
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
    },
    /// Print the logs of a run
    Logs {
        run_id: String,
        #[arg(long, value_name = "ID")]
        step: Option<String>,
    },
    /// Stop a running or waiting run
    Stop { run_id: String },
    /// Abort running runs whose owner process died
    #[command(visible_alias = "reconcile")]
    Gc,
    /// Re-run a failed or aborted run
    Retry {
        run_id: String,
        #[arg(long, value_name = "ID")]
        step: Option<String>,
        /// Run in the background and return immediately
        #[arg(long)]
        detach: bool,
    },
    /// Supply outputs to a waiting step and resume the run
    Respond {
        run_id: String,
        /// Waiting step ID [default: the single waiting step]
        #[arg(long, value_name = "ID")]
        step: Option<String>,
        /// Specific waiting step run ID (from `rd status --json`)
        #[arg(long, value_name = "ID")]
        wait_id: Option<i64>,
        /// Set a step output
        #[arg(long = "output", value_name = "K=V")]
        outputs: Vec<String>,
        /// Run in the background and return immediately
        #[arg(long)]
        detach: bool,
    },
    /// Execute a recorded run (used by --detach)
    #[command(name = "__exec", hide = true)]
    Exec {
        run_id: String,
        #[arg(long)]
        retry: bool,
        #[arg(long, value_name = "ID", requires = "retry")]
        from_step: Option<String>,
        #[arg(long, conflicts_with = "retry")]
        resume: bool,
        #[arg(long, value_name = "PID")]
        owner_pid: Option<u32>,
        #[arg(long, value_name = "GEN")]
        generation: Option<i64>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Status {
    Running,
    Waiting,
    Succeeded,
    Failed,
    Aborted,
}

/// The exit code when another run holds the lock key.
const EXIT_LOCK_HELD: i32 = 2;

fn main() {
    let cli = Cli::parse();
    let json = cli.json;
    if let Err(err) = run(cli) {
        let held = err.downcast_ref::<LockHeld>();
        if json {
            let mut value = json!({ "error": format!("{err:#}") });
            if let Some(held) = held {
                value["code"] = json!("lock_held");
                value["lock_key"] = json!(held.lock_key);
                value["holder_run_id"] = json!(held.holder_run_id);
            }
            eprintln!("{value}");
        } else {
            eprintln!("error: {err:#}");
        }
        std::process::exit(if held.is_some() { EXIT_LOCK_HELD } else { 1 });
    }
}

fn run(cli: Cli) -> anyhow::Result<()> {
    let json = cli.json;
    let open = || Db::open(&db::db_path(cli.db.as_deref())?);
    let db_file =
        || -> anyhow::Result<PathBuf> { Ok(std::path::absolute(db::db_path(cli.db.as_deref())?)?) };
    match cli.command {
        Command::Validate { workflow } => validate(&workflow, json),
        Command::Status { run_id } => {
            let db = open()?;
            status(&db, &db.resolve_run_id(&run_id)?, json)
        }
        Command::List {
            status,
            tags,
            limit,
        } => list(&open()?, status, &tags, limit, json),
        Command::Logs { run_id, step } => {
            let db = open()?;
            logs(&db, &db.resolve_run_id(&run_id)?, step.as_deref(), json)
        }
        Command::Start {
            workflow,
            run_id,
            detach,
            lock_key,
            wait_lock,
            tags,
            params,
            trailing_params,
        } => start(
            &db_file()?,
            &workflow,
            StartOptions {
                run_id,
                params: params.into_iter().chain(trailing_params).collect(),
                lock_key,
                wait_lock,
                tags,
                detach,
            },
            json,
        ),
        Command::Stop { run_id } => {
            let db = open()?;
            let run_id = db.resolve_run_id(&run_id)?;
            let status = runner::stop(&db, &run_id)?;
            if json {
                println!("{}", json!({ "run_id": run_id, "status": status }));
            } else {
                println!("run {run_id} {status}");
            }
            Ok(())
        }
        Command::Gc => gc(&open()?, json),
        Command::Retry {
            run_id,
            step,
            detach,
        } => retry(&db_file()?, &run_id, step.as_deref(), detach, json),
        Command::Respond {
            run_id,
            step,
            wait_id,
            outputs,
            detach,
        } => respond(
            &db_file()?,
            &run_id,
            step.as_deref(),
            wait_id,
            &outputs,
            detach,
            json,
        ),
        Command::Exec {
            run_id,
            retry,
            from_step,
            resume,
            owner_pid,
            generation,
        } => {
            let mode = if resume {
                ExecMode::Resume
            } else if retry {
                ExecMode::Retry {
                    from_step: from_step.as_deref(),
                }
            } else {
                ExecMode::Start
            };
            let db = open()?;
            let generation = match generation {
                Some(g) => g,
                None => db.get_run(&run_id)?.generation,
            };
            runner::execute(&db, &run_id, mode, owner_pid, generation)?;
            Ok(())
        }
    }
}

struct StartOptions {
    run_id: Option<String>,
    params: Vec<String>,
    lock_key: Option<String>,
    wait_lock: bool,
    tags: Vec<String>,
    detach: bool,
}

fn parse_pairs(what: &str, pairs: &[String]) -> anyhow::Result<Vec<(String, String)>> {
    pairs
        .iter()
        .map(|p| match p.split_once('=') {
            Some((k, v)) => Ok((k.to_string(), v.to_string())),
            None => bail!("invalid {what} `{p}`: expected K=V"),
        })
        .collect()
}

fn parse_tags(tags: &[String]) -> anyhow::Result<Vec<(String, String)>> {
    let tags = parse_pairs("tag", tags)?;
    if let Some((key, _)) = tags.iter().find(|(key, _)| !expr::is_key(key)) {
        bail!("invalid tag key `{key}`: use letters, digits, `_`, `-` and `.`");
    }
    Ok(tags)
}

fn start(db_file: &Path, workflow: &Path, options: StartOptions, json: bool) -> anyhow::Result<()> {
    let detach = options.detach;
    let params = parse_pairs("parameter", &options.params)?;
    let tags = parse_tags(&options.tags)?.into_iter().collect();
    let (spec, yaml) = WorkflowSpec::load(workflow)?;
    let params = spec.resolve_params(&params)?;
    let lock_key = options.lock_key.or_else(|| spec.lock_key(&params));
    if lock_key.as_deref() == Some("") {
        bail!("the lock key is empty");
    }
    let run_id = options
        .run_id
        .unwrap_or_else(|| ulid::Ulid::generate().to_string());
    let workflow_path = std::path::absolute(workflow)?;
    let db = Db::open(db_file)?;
    if !detach {
        runner::install_signal_handlers()?;
    }
    runner::with_lock(&db, options.wait_lock, || {
        db.create_run(&NewRun {
            run_id: &run_id,
            workflow_name: spec.name.as_deref(),
            workflow_path: &workflow_path.to_string_lossy(),
            workflow_yaml: &yaml,
            params: &params,
            pid: Some(std::process::id()),
            lock_key: lock_key.as_deref(),
            tags: &tags,
        })
    })?;
    let generation = 1;
    if detach {
        let pid = runner::detach(&db, db_file, &run_id, ExecMode::Start, generation)?;
        print_detached(&run_id, pid, json);
        return Ok(());
    }
    let run = runner::execute(&db, &run_id, ExecMode::Start, None, generation)?;
    finish_foreground(&run, json)
}

fn retry(
    db_file: &Path,
    run_id: &str,
    step: Option<&str>,
    detach: bool,
    json: bool,
) -> anyhow::Result<()> {
    let db = Db::open(db_file)?;
    let run_id = &db.resolve_run_id(run_id)?;
    if !detach {
        runner::install_signal_handlers()?;
    }
    let prepared = runner::prepare_retry(&db, run_id, step, std::process::id())?;
    let mode = ExecMode::Retry { from_step: step };
    if detach {
        let pid = runner::detach(&db, db_file, run_id, mode, prepared.generation)?;
        print_detached(run_id, pid, json);
        return Ok(());
    }
    let run = runner::execute(&db, run_id, mode, None, prepared.generation)?;
    finish_foreground(&run, json)
}

fn respond(
    db_file: &Path,
    run_id: &str,
    step: Option<&str>,
    wait_id: Option<i64>,
    outputs: &[String],
    detach: bool,
    json: bool,
) -> anyhow::Result<()> {
    let outputs = parse_pairs("output", outputs)?;
    let db = Db::open(db_file)?;
    let run_id = &db.resolve_run_id(run_id)?;
    if !detach {
        runner::install_signal_handlers()?;
    }
    let prepared = db.prepare_respond(run_id, step, wait_id, &outputs, std::process::id())?;
    if detach {
        let pid = runner::detach(&db, db_file, run_id, ExecMode::Resume, prepared.generation)?;
        print_detached(run_id, pid, json);
        return Ok(());
    }
    let run = runner::execute(&db, run_id, ExecMode::Resume, None, prepared.generation)?;
    finish_foreground(&run, json)
}

fn print_detached(run_id: &str, pid: u32, json: bool) {
    if json {
        println!(
            "{}",
            json!({ "run_id": run_id, "pid": pid, "status": db::RUNNING })
        );
    } else {
        println!("run {run_id} started (pid {pid})");
    }
}

/// Prints the summary of a run and exits non-zero unless it succeeded or is waiting.
fn finish_foreground(run: &RunRecord, json: bool) -> anyhow::Result<()> {
    if json {
        println!("{}", serde_json::to_string(run)?);
    } else {
        print_run(run);
    }
    if run.status != db::SUCCEEDED && run.status != db::WAITING {
        std::process::exit(1);
    }
    Ok(())
}

fn validate(path: &Path, json: bool) -> anyhow::Result<()> {
    let (spec, _) = WorkflowSpec::load(path)?;
    let order: Vec<&str> = topo_order(&spec.steps)?
        .into_iter()
        .map(|i| spec.steps[i].id.as_str())
        .collect();
    if json {
        println!(
            "{}",
            json!({
                "valid": true,
                "name": spec.name,
                "description": spec.description,
                "steps": order,
            })
        );
    } else {
        println!("{} is valid", path.display());
        println!("order: {}", order.join(", "));
    }
    Ok(())
}

fn gc(db: &Db, json: bool) -> anyhow::Result<()> {
    let (aborted, errors) = runner::reconcile_all(db)?;
    if json {
        println!("{}", json!({ "reconciled": aborted }));
    } else {
        for run_id in &aborted {
            println!("run {run_id} {}", db::ABORTED);
        }
    }
    match errors.into_iter().next() {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Reading a run must work even if cleaning up after it fails.
fn warn(error: &anyhow::Error) {
    eprintln!("warning: {error:#}");
}

fn status(db: &Db, run_id: &str, json: bool) -> anyhow::Result<()> {
    if let Err(e) = runner::reconcile(db, &db.get_run(run_id)?) {
        warn(&e);
    }
    let run = db.get_run(run_id)?;
    let steps = db.list_step_runs(run_id)?;
    let outputs = db.get_all_outputs(run_id)?;
    let log_dir = db.log_dir_for_run(run_id);
    if json {
        let mut value = serde_json::to_value(&run)?;
        value["params"] = serde_json::from_str(&run.params_json)?;
        value["log_dir"] = json!(log_dir);
        value["steps"] = json!(steps);
        value["outputs"] = json!(outputs);
        println!("{value}");
        return Ok(());
    }

    print_run(&run);
    println!("logs:     {}", log_dir.display());
    if !steps.is_empty() {
        println!("\nsteps:");
    }
    for step in &steps {
        let exit = step
            .exit_code
            .map(|code| format!(" exit {code}"))
            .unwrap_or_default();
        let duration = step
            .duration_ms
            .map(|ms| format!(" ({})", format_duration(ms)))
            .unwrap_or_default();
        println!("  {}  {}{exit}{duration}", step_label(step), step.status);
        if let Some(prompt) = &step.prompt {
            println!("    prompt: {prompt}");
        }
        for path in [&step.stdout_path, &step.stderr_path].into_iter().flatten() {
            println!("    {path}");
        }
    }
    if !outputs.is_empty() {
        println!("\noutputs:");
    }
    for output in &outputs {
        let iteration = match output.iteration {
            0 => String::new(),
            i => format!(" [iteration {i}]"),
        };
        println!(
            "  {}.{}{iteration} = {}",
            output.step_id, output.key, output.value
        );
    }
    Ok(())
}

fn print_run(run: &RunRecord) {
    println!("run:      {}", run.run_id);
    if let Some(name) = &run.workflow_name {
        println!("workflow: {name}");
    }
    println!("status:   {}", run.status);
    if let Some(key) = &run.lock_key {
        println!("lock:     {key}");
    }
    if !run.tags.is_empty() {
        println!("tags:     {}", format_tags(&run.tags));
    }
    if let Some(code) = run.exit_code {
        println!("exit:     {code}");
    }
    if let Some(error) = &run.error {
        println!("error:    {error}");
    }
    println!("started:  {}", run.started_at);
    if let Some(finished) = &run.finished_at {
        println!("finished: {finished}");
    }
}

fn format_duration(ms: i64) -> String {
    let secs = ms / 1000;
    match secs {
        0 => format!("{ms}ms"),
        1..60 => format!("{secs}.{}s", ms % 1000 / 100),
        60..3600 => format!("{}m {}s", secs / 60, secs % 60),
        _ => format!("{}h {}m", secs / 3600, secs % 3600 / 60),
    }
}

fn format_tags(tags: &BTreeMap<String, String>) -> String {
    let pairs: Vec<String> = tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
    pairs.join(" ")
}

/// The step ID, with its iteration and attempt when they add information.
fn step_label(step: &StepRun) -> String {
    let mut label = step.step_id.clone();
    if step.iteration > 0 {
        label += &format!(" [iteration {}]", step.iteration);
    }
    if step.attempt > 1 {
        label += &format!(" [attempt {}]", step.attempt);
    }
    label
}

fn list(
    db: &Db,
    status: Option<Status>,
    tags: &[String],
    limit: Option<usize>,
    json: bool,
) -> anyhow::Result<()> {
    let tags = parse_tags(tags)?;
    let status = status.and_then(|s| s.to_possible_value());
    runner::reconcile_all(db)?.1.iter().for_each(warn);
    let mut runs = db.list_runs(status.as_ref().map(|s| s.get_name()))?;
    runs.retain(|run| tags.iter().all(|(k, v)| run.tags.get(k) == Some(v)));
    runs.truncate(limit.unwrap_or(usize::MAX));
    if json {
        println!("{}", serde_json::to_string(&runs)?);
        return Ok(());
    }
    for run in runs {
        let tags = match run.tags.is_empty() {
            true => String::new(),
            false => format!("  {}", format_tags(&run.tags)),
        };
        println!(
            "{}  {:<9}  {}  {}{tags}",
            run.run_id,
            run.status,
            run.started_at,
            run.workflow_name.unwrap_or(run.workflow_path)
        );
    }
    Ok(())
}

fn logs(db: &Db, run_id: &str, step: Option<&str>, json: bool) -> anyhow::Result<()> {
    let run = db.get_run(run_id)?;
    if let Some(step) = step
        && !WorkflowSpec::parse(&run.workflow_yaml)?.has_step(step)
    {
        bail!("run `{run_id}` has no step `{step}`");
    }
    // A loop ID selects the logs of all its child steps.
    let steps = db
        .list_step_runs(run_id)?
        .into_iter()
        .filter(|s| step.is_none_or(|id| s.step_id == id || s.loop_id.as_deref() == Some(id)));

    let mut entries = Vec::new();
    for s in steps {
        let stdout = read_log(s.stdout_path.as_deref())?;
        let stderr = read_log(s.stderr_path.as_deref())?;
        if json {
            let mut value = serde_json::to_value(&s)?;
            value["stdout"] = json!(stdout);
            value["stderr"] = json!(stderr);
            entries.push(value);
            continue;
        }
        for (stream, text) in [("stdout", stdout), ("stderr", stderr)] {
            if text.is_empty() {
                continue;
            }
            println!("==> {} {stream} <==", step_label(&s));
            print!("{text}");
            if !text.ends_with('\n') {
                println!();
            }
        }
    }
    if json {
        println!("{}", json!({ "run_id": run_id, "logs": entries }));
    }
    Ok(())
}

/// A log that was never written reads as empty.
fn read_log(path: Option<&str>) -> anyhow::Result<String> {
    let Some(path) = path else {
        return Ok(String::new());
    };
    match std::fs::read(path) {
        Ok(bytes) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(anyhow::Error::new(e).context(format!("cannot read log {path}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_durations() {
        assert_eq!(format_duration(12), "12ms");
        assert_eq!(format_duration(1_250), "1.2s");
        assert_eq!(format_duration(125_000), "2m 5s");
        assert_eq!(format_duration(3_720_000), "1h 2m");
    }
}
