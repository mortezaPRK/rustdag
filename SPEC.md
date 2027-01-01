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
     started_at TEXT, finished_at TEXT, pid_start_time INTEGER,
     lock_key TEXT,   -- unique among 'running' and 'waiting' runs
     trace_context TEXT)

step_runs(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, step_id TEXT, loop_id TEXT,
          iteration INTEGER, attempt INTEGER, status TEXT, exit_code INTEGER, prompt TEXT,
          stdout_path TEXT, stderr_path TEXT, started_at TEXT, finished_at TEXT, traced INTEGER)

run_tags(run_id TEXT, key TEXT, value TEXT, PRIMARY KEY(run_id, key))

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

Top-level keys: `name`, `description`, `shell`, `working_dir`, `concurrency_key`, `params`, `env`, `steps`, `on_exit`.
Params are passed with `--param k=v` or `-- k=v`.

Step keys: `id`, `depends`, `working_dir`, `env`, `when`, and one of `run` (with optional `outputs`), `loop`, or `wait` (`wait: true` or `wait: { prompt: "..." }`).

### Concurrency keys
`concurrency_key: deploy-${params.project}` or `rd start --lock-key <key>` (which overrides it and is
used literally) allows only one `running` or `waiting` run per key in a database, whatever the workflow.
The key may only refer to declared parameters and must not resolve to `""`.
- The lock is taken when the run is recorded, so `rd start --detach` holds it before returning. It is
  released when the run ends; a `waiting` run keeps it.
- A `running` holder whose owner process died is reconciled (see Dead runners) and the key reclaimed.
- Otherwise `rd start` and `rd retry` exit with code 2; `--json` prints
  `{ error, code: "lock_held", lock_key, holder_run_id }` to stderr.
- `rd start --wait-lock` polls until the key is free. `SIGINT` or `SIGTERM` ends the wait without
  recording a run. Waiters are not queued in order.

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

### Wait steps
`wait: true` or `wait: { prompt: "..." }` pauses the run in the `waiting` state with no running
process and without running `on_exit`. `${...}` expressions in `prompt` are interpolated when the
step is reached.
- `rd respond <run-id> [--step <id>] [--wait-id <id>] [--output k=v]... [--detach]` records any `--output` values on
  the waiting step, marks it `succeeded`, and resumes downstream steps (which read
  `${<step_id>.output.<key>}` normally). When passing untrusted response values to shell commands,
  bind them via step `env:` (e.g. `CHOICE: ${decide.output.choice}`) and reference `"$CHOICE"` in
  `run:` rather than interpolating directly into shell source.

### `on_exit`
A list of cleanup steps, guaranteed to run on success, failure or `rd stop`, and when a dead run is
reconciled.

## Dead runners
A `running` run whose owner process is gone (killed, out of memory, reboot) is reconciled: its step
process group is terminated, `on_exit` runs (within the same time budget as for `rd stop`), and the run
becomes `aborted` with `finished_at` set and the error `owner process <pid> exited unexpectedly`.
The owner is identified by its PID and process start time, so a zombie or an unrelated process that
reuses the PID does not count as alive. Rows without a start time only check that the PID exists.
`rd gc` reconciles all runs; `rd status` reconciles the run it shows and `rd list` all runs before
printing. Of concurrent callers only one cleans up. All processes sharing a database must be on the
same host and in the same PID namespace.

## Commands
- `rd validate <workflow.yaml>`
- `rd start <workflow.yaml> [--run-id <id>] [--detach] [--lock-key <key>] [--wait-lock] [--tag k=v]... [--param k=v]... [-- k=v ...]`
  Generates a ULID if `--run-id` is omitted. A duplicate run ID is refused atomically in SQLite before
  anything is spawned. `--detach` runs in a new OS session (`setsid`), confirms that the run record
  exists and returns `{ run_id, pid, status }` immediately.
  `--tag` attaches metadata, recorded atomically with the run; keys use letters, digits, `_`, `-` and
  `.`, and the last value of a repeated key wins.
- `rd status <run-id>` - exits 0 whatever the run's state. Reports the run status
  (`running | waiting | succeeded | failed | aborted`), per-step status and exit codes, loop iteration, outputs
  and log paths. Each step run has `started_at`, `finished_at` and `duration_ms`
  (`finished_at - started_at`, never negative): the elapsed time so far while `running`, `null` while
  `waiting`. A responded `wait` step's duration includes the time spent waiting.
- `rd list [--status S] [--tag k=v]... [--limit N]` - newest first; every `--tag` must match. Filters and
  the limit apply after dead runs are reconciled. `list` and `status` JSON include a `tags` object.
- `rd gc` (alias `reconcile`) - aborts runs whose owner process died; `--json` prints `{ reconciled: [run_id] }`.
- `rd logs <run-id> [--step <id>]`
- `rd stop <run-id>` - terminates the active process group cleanly (or aborts a `waiting` run) and runs `on_exit`.
- `rd retry <run-id> [--step <id>] [--detach]` - skips steps that already succeeded, keeps their outputs
  and re-runs from the failed or interrupted step. Refuses `running` and `succeeded` runs.
- `rd respond <run-id> [--step <id>] [--wait-id <id>] [--output k=v]... [--detach]` - supplies outputs to a `waiting`
  step, marks it `succeeded`, and resumes the run.
- Foreground `rd start`, `rd retry`, and `rd respond` exit 0 if the run `succeeded` or paused in
  `waiting`, non-zero if it `failed` or was `aborted`.

Where a command takes a `<run-id>`, a prefix of it works too (case-sensitive). An exact ID wins over
longer ones; a prefix matching several runs is an error that lists them.

## Tracing
Tracing is on only when `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` (used as is) or
`OTEL_EXPORTER_OTLP_ENDPOINT` (`/v1/traces` is appended) is set. Otherwise `rd` makes no network calls
and sets no trace variables.
- Spans are sent over OTLP/HTTP in the encoding named by `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`, else
  `OTEL_EXPORTER_OTLP_PROTOCOL`: `http/protobuf` (default) or `http/json`. Any other value prints a
  warning and nothing is sent.
  `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_SERVICE_NAME` (default `rustdag`) are honoured.
- A run has a root span (`rd.run_id`, `rd.workflow`, `rd.status`, `rd.tag.*`, `rd.param.*`; parameter
  values are exported as they are), sent when the run ends. Each step run, including loop, `wait`,
  skipped and `on_exit` steps, has a child span (`rd.step_id`, `rd.status`, `rd.attempt`,
  `rd.iteration`, `rd.exit_code`, `rd.loop_id`), sent when it has finished. Nothing is sent during
  `on_exit` or once a stop was requested: those spans follow after the run's final status is recorded.
- Every step gets `TRACEPARENT` (and `TRACESTATE`) naming its own span; the step's `env` can override it.
- The trace context is stored with the run: it continues the `TRACEPARENT` of the process that first
  executes it, or starts a new trace, so `respond`, `retry`, `stop` and reconciliation stay in the same
  trace. A retry gets a new root span. An unsampled `TRACEPARENT` is propagated but nothing is sent.
- Each process needs the variables itself. Export never fails a run: a request times out after 2 seconds,
  and after a failure the process only tries once more, when the run ends or pauses.

## Engineering
Rust stable, edition 2024. `rusqlite` (bundled), `clap` derive, `serde`. Errors are clear and actionable.
CI: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` on Linux only (not macOS).
Tests are mostly CLI integration tests against temp dirs; only loopback networking in tests.
