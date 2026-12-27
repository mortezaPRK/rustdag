# rustdag (`rd`) specification

A serverless, CLI-only local workflow runner.
YAML workflows, one SQLite file, plain log files.

Keep it simple: implement what is written here, nothing speculative.

## Principles
- One binary, `rd`. No server, no UI/TUI/GUI, no distributed workers, no scheduler or cron daemon.
- Run state lives in one SQLite file. Step stdout and stderr are plain log files.
- Every command supports `--json` and `--db <path>`.

## Storage
Database: `~/.local/share/rustdag/rustdag.db` (override: `--db` or `RUSTDAG_DB`).
SQLite WAL and `busy_timeout`; writes use `BEGIN IMMEDIATE`, so several processes can share the file.

```sql
runs(run_id TEXT PRIMARY KEY, workflow_name TEXT, workflow_path TEXT, workflow_yaml TEXT,
     params_json TEXT, status TEXT, pid INTEGER, exit_code INTEGER, error TEXT,
     started_at TEXT, finished_at TEXT)

step_runs(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
          iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER,
          stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT)

outputs(run_id TEXT, step_id TEXT, iteration INTEGER, key TEXT, value TEXT,
        PRIMARY KEY(run_id, step_id, iteration, key))
```

Log files live under `<db_dir>/logs/<run_id>/`.

## Workflows

```yaml
name: example
description: Build, then retry the tests until they pass
shell: bash                    # default
working_dir: .
params:
  target: { type: string, default: debug, required: false }   # type: string | int | bool
  retries: 3                                                 # simple scalar default
env:
  TARGET: ${params.target}
steps:
  - id: build
    run: echo "artifact=out/$TARGET" >> "$RD_OUTPUT_FILE"
  - id: meta
    depends: [build]
    run: echo '{"items":[{"name":"a"}]}'
    outputs:
      first: { json: ".items[0].name" }
  - id: fix
    depends: [meta]
    loop:
      max: 3
      until: ${test.output.result} == "pass"
      on_exhaust: fail           # fail (default) | continue
      steps:
        - id: test
          run: ./test.sh ${build.output.artifact}
          outputs:
            result: { json: ".result" }
  - id: report
    depends: [fix]
    when: ${fix.exhausted} != "true"
    run: echo "passed after ${fix.iterations} iterations"
on_exit:
  - id: cleanup
    run: rm -rf out
```

Top-level keys: `name`, `description`, `shell`, `working_dir`, `params`, `env`, `steps`, `on_exit`.
Params are passed with `--param k=v` or `-- k=v`.

Step keys: `id`, `depends`, `working_dir`, `env`, `when`, and either `run` (with optional `outputs`) or `loop`.

### Outputs
- Every step gets `$RD_OUTPUT_FILE`; its `key=value` lines are ingested automatically.
- `outputs: { key: { json: ".field.path" } }` extracts a JSON field from stdout: a dot path with optional `[idx]`.
- An output that is missing, or belongs to a skipped step, ALWAYS resolves to the empty string `""`,
  never to raw `${...}` or `<nil>`.

### Expressions and interpolation
`when` and `until` are expressions. `${...}` is interpolated.

| Built-in | Value |
|---|---|
| `${run.id}` | run ID, also `RD_RUN_ID` |
| `${params.<name>}` | parameter value |
| `${<step_id>.output.<key>}` | step output |
| `${loop.index}` | current iteration, 1-based, also `RD_LOOP_INDEX` |
| `${<loop_id>.iterations}` | number of iterations run |
| `${<loop_id>.exhausted}` | whether the loop reached `max` without `until` becoming true |

Operators: `==`, `!=`, `&&`, `||`, `!`, parentheses, single- or double-quoted string literals, and bare truthiness.

### Loops
`loop: { max: N, until: "<expr>", on_exhaust: fail | continue, steps: [...] }` is a native, bounded,
multi-step loop.
- Child steps run in topological order in each iteration `1..=N`.
- `${<step>.output.<key>}` is the latest recorded value for `<step>`: iteration `i` sees the outputs of
  iteration `i-1`, iteration 1 sees `""`, and steps after the loop see those of the final iteration.

### `on_exit`
A list of cleanup steps, guaranteed to run on success, failure or `rd stop`.

## Commands
- `rd validate <workflow.yaml>`
- `rd start <workflow.yaml> [--run-id <id>] [--detach] [--param k=v]... [-- k=v ...]`
  Generates a ULID if `--run-id` is omitted. A duplicate run ID is refused atomically in SQLite before
  anything is spawned. `--detach` runs in a new OS session (`setsid`), confirms that the run record
  exists and returns `{ run_id, pid, status }` immediately.
- `rd status <run-id>` - exits 0 whatever the run's state. Reports the run status
  (`running | succeeded | failed | aborted`), per-step status and exit codes, loop iteration, outputs
  and log paths.
- `rd list [--status S]`
- `rd logs <run-id> [--step <id>]`
- `rd stop <run-id>` - terminates the active process group cleanly and runs `on_exit`.
- `rd retry <run-id> [--step <id>] [--detach]` - skips steps that already succeeded, keeps their outputs
  and re-runs from the failed or interrupted step. Refuses `running` and `succeeded` runs.
- Foreground `rd start` and `rd retry` exit 0 if the run `succeeded`, non-zero if it `failed` or was `aborted`.

## Engineering
Rust stable, edition 2024. `rusqlite` (bundled), `clap` derive, `serde`. Errors are clear and actionable.
CI: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` on Linux only (not macOS).
Tests are mostly CLI integration tests against temp dirs; no network in tests.
