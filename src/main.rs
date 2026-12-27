use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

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

// The arguments are not read until the commands are implemented.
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
    match cli.command {
        Command::Validate { .. }
        | Command::Start { .. }
        | Command::Status { .. }
        | Command::List { .. }
        | Command::Logs { .. }
        | Command::Stop { .. }
        | Command::Retry { .. }
        | Command::Exec { .. } => anyhow::bail!("not implemented"),
    }
}
