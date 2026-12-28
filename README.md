# rustdag

`rustdag` (`rd`) is a serverless, CLI-only local workflow runner.
Workflows are YAML files; run state lives in a single SQLite file, with plain log files per step.
No server, UI or scheduler.

- DAG steps with `depends` and conditional `when`
- Native, bounded, multi-step loops
- Human-in-the-loop `wait` steps with `rd respond`
- Step outputs, from `$RD_OUTPUT_FILE` or JSON on stdout
- `on_exit` cleanup, detached runs, `stop` and `retry`
- `--json` on every command

## Install

```sh
cargo install --path .
```

## Commands

```sh
rd validate <workflow.yaml>
rd start <workflow.yaml> [--run-id <id>] [--detach] [--param k=v]... [-- k=v ...]
rd status <run-id>
rd list [--status running|waiting|succeeded|failed|aborted]
rd logs <run-id> [--step <id>]
rd stop <run-id>
rd retry <run-id> [--step <id>] [--detach]
rd respond <run-id> [--step <id>] [--wait-id <id>] [--output k=v]... [--detach]
```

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

See [SPEC.md](SPEC.md) for the full workflow format and semantics.
