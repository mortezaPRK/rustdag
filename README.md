# rustdag

`rustdag` (`rd`) is a serverless, CLI-only local workflow runner.
Workflows are YAML files; run state lives in a single SQLite file, with plain log files per step.
No server, UI or scheduler.

- DAG steps with `depends` and conditional `when`
- Native, bounded, multi-step loops
- Human-in-the-loop `wait` steps with `rd respond`
- Step outputs, from `$RD_OUTPUT_FILE` or JSON on stdout
- `on_exit` cleanup, detached runs, `stop` and `retry`
- Runs whose process died are detected and aborted
- Single-flight runs with `concurrency_key` or `--lock-key`
- Optional OpenTelemetry traces
- `--json` on every command

## Install

Download the latest [release](https://github.com/mortezaPRK/rustdag/releases) for Linux (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`) or macOS (`aarch64-apple-darwin`, `x86_64-apple-darwin`):

```sh
(
  set -eu # stop before installing if anything fails
  target=aarch64-apple-darwin
  url=https://github.com/mortezaPRK/rustdag/releases/latest/download
  dir=$(mktemp -d) # so that no file of yours is overwritten
  trap 'rm -rf "$dir"' EXIT
  cd "$dir"
  curl --fail-early -fsSLO "$url/rd-$target.tar.gz" -O "$url/SHA256SUMS"
  sum=$(grep "  rd-$target.tar.gz\$" SHA256SUMS)
  echo "$sum" | shasum -a 256 -c -
  tar -xzf "rd-$target.tar.gz" rd
  mkdir -p ~/.local/bin && mv rd ~/.local/bin/
)
```

Or, with stable Rust, run this from the repository:

```sh
cargo install --path .
```

## Commands

```sh
rd validate <workflow.yaml>
rd start <workflow.yaml> [--run-id <id>] [--detach] [--lock-key <key>] [--wait-lock] [--tag k=v]... [--param k=v]... [-- k=v ...]
rd status <run-id>
rd list [--status running|waiting|succeeded|failed|aborted] [--tag k=v]... [--limit N]
rd logs <run-id> [--step <id>]
rd stop <run-id>
rd gc                      # alias: reconcile; abort runs whose process died
rd retry <run-id> [--step <id>] [--detach]
rd respond <run-id> [--step <id>] [--wait-id <id>] [--output k=v]... [--detach]
```

A `<run-id>` may be shortened to an unambiguous prefix.

The database is `~/.local/share/rustdag/rustdag.db`; override it with `--db` or `RUSTDAG_DB`.

## Example

```yaml
name: build
params:
  profile: debug
steps:
  - id: version
    run: echo "value=1.0.0" >> "$RD_OUTPUT_FILE"
  - id: test
    depends: [version]
    loop:
      max: 3
      until: ${check.output.passed} == 'true'
      steps:
        - id: check
          run: |
            if make test PROFILE="$profile" >&2; then passed=true; else passed=false; fi
            echo "passed=$passed" >> "$RD_OUTPUT_FILE"
  - id: package
    depends: [test]
    when: ${params.profile} == 'release'
    run: tar czf "app-${version.output.value}.tar.gz" target
on_exit:
  - id: cleanup
    run: rm -rf tmp
```

```sh
rd start build.yaml --param profile=release
```

## Tracing

Set `OTEL_EXPORTER_OTLP_ENDPOINT` (for example `http://localhost:4318`) to export one trace per run, with a
span per step, over OTLP/HTTP protobuf, or JSON with `OTEL_EXPORTER_OTLP_PROTOCOL=http/json`.
Steps receive `TRACEPARENT`, so tools they start join the trace.

See [SPEC.md](SPEC.md) for the full workflow format and semantics.
