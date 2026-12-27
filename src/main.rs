mod db;
mod expr;
mod spec;

use std::path::{Path, PathBuf};

use anyhow::bail;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;

use crate::db::{Db, RunRecord, StepRun};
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

// Some arguments are not read until the runner is implemented.
#[expect(dead_code)]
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
    },
    /// Print the logs of a run
    Logs {
        run_id: String,
        #[arg(long, value_name = "ID")]
        step: Option<String>,
    },
    /// Stop a running run
    Stop { run_id: String },
    /// Re-run a failed or aborted run
    Retry {
        run_id: String,
        #[arg(long, value_name = "ID")]
        step: Option<String>,
        /// Run in the background and return immediately
        #[arg(long)]
        detach: bool,
    },
    /// Execute a recorded run (used by --detach)
    #[command(name = "__exec", hide = true)]
    Exec { run_id: String },
}

#[derive(Clone, Copy, ValueEnum)]
enum Status {
    Running,
    Succeeded,
    Failed,
    Aborted,
}

fn main() {
    let cli = Cli::parse();
    let json = cli.json;
    if let Err(err) = run(cli) {
        if json {
            eprintln!("{}", serde_json::json!({ "error": format!("{err:#}") }));
        } else {
            eprintln!("error: {err:#}");
        }
        std::process::exit(1);
    }
}

fn run(cli: Cli) -> anyhow::Result<()> {
    let json = cli.json;
    let open = || Db::open(&db::db_path(cli.db.as_deref())?);
    match cli.command {
        Command::Validate { workflow } => validate(&workflow, json),
        Command::Status { run_id } => status(&open()?, &run_id, json),
        Command::List { status } => list(&open()?, status, json),
        Command::Logs { run_id, step } => logs(&open()?, &run_id, step.as_deref(), json),
        Command::Start { .. }
        | Command::Stop { .. }
        | Command::Retry { .. }
        | Command::Exec { .. } => bail!("not implemented"),
    }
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
            json!({ "valid": true, "name": spec.name, "steps": order })
        );
    } else {
        println!("{} is valid", path.display());
        println!("order: {}", order.join(", "));
    }
    Ok(())
}

fn status(db: &Db, run_id: &str, json: bool) -> anyhow::Result<()> {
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
        println!("  {}  {}{exit}", step_label(step), step.status);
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

fn list(db: &Db, status: Option<Status>, json: bool) -> anyhow::Result<()> {
    let status = status.and_then(|s| s.to_possible_value());
    let runs = db.list_runs(status.as_ref().map(|s| s.get_name()))?;
    if json {
        println!("{}", serde_json::to_string(&runs)?);
        return Ok(());
    }
    for run in runs {
        println!(
            "{}  {:<9}  {}  {}",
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
