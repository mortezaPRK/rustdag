//! A disposable workspace for driving the `rd` binary.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

pub struct Sandbox {
    dir: TempDir,
}

impl Sandbox {
    pub fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn file(&self, name: &str) -> PathBuf {
        self.path().join(name)
    }

    pub fn write(&self, name: &str, content: &str) -> PathBuf {
        let path = self.file(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    pub fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.file(name))
            .unwrap_or_else(|e| panic!("cannot read {name}: {e}"))
    }

    /// A command isolated from the user's home, Git configuration and database.
    pub fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.current_dir(self.path())
            .env("HOME", self.path())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env_remove("RUSTDAG_DB");
        // Tracing is only on where a test asks for it.
        for (name, _) in std::env::vars_os() {
            let lower = name.to_string_lossy().to_ascii_lowercase();
            if lower.starts_with("otel_") || lower.starts_with("trace") || lower.ends_with("_proxy")
            {
                cmd.env_remove(name);
            }
        }
        cmd
    }

    pub fn rd(&self, args: &[&str]) -> Output {
        self.command(env!("CARGO_BIN_EXE_rd"))
            .arg("--db")
            .arg(self.file("rd.db"))
            .args(args)
            .output()
            .unwrap()
    }

    /// Runs `rd ... --json`, requiring success.
    pub fn json(&self, args: &[&str]) -> Value {
        let mut args = args.to_vec();
        args.insert(0, "--json");
        let output = self.rd(&args);
        assert!(
            output.status.success(),
            "rd {args:?}: {}",
            describe(&output)
        );
        serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|e| panic!("rd {args:?}: {e}: {}", describe(&output)))
    }

    pub fn status(&self, run_id: &str) -> Value {
        self.json(&["status", run_id])
    }
}

pub fn describe(output: &Output) -> String {
    format!(
        "{}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

pub fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// The rows of a step in a `status` document, in execution order.
pub fn step_rows<'a>(status: &'a Value, step: &str) -> Vec<&'a Value> {
    status["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["step_id"] == step)
        .collect()
}

/// The status of the latest execution of a step.
pub fn step_status<'a>(status: &'a Value, step: &str) -> &'a str {
    step_rows(status, step)
        .last()
        .unwrap_or_else(|| panic!("step `{step}` never ran: {status}"))["status"]
        .as_str()
        .unwrap()
}

/// The latest recorded value of an output.
pub fn output<'a>(status: &'a Value, step: &str, key: &str) -> Option<&'a str> {
    status["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["step_id"] == step && o["key"] == key)
        .max_by_key(|o| o["iteration"].as_u64())
        .and_then(|o| o["value"].as_str())
}
