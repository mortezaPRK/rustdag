//! End-to-end tests of the `rd` command line.

mod common;

use common::{Sandbox, describe, output, step_rows, step_status, wait_until};

/// Stops a detached run even when an assertion fails first.
struct StopOnDrop<'a>(&'a Sandbox, &'a str);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.rd(&["stop", self.1]);
    }
}

const SLEEPER: &str = r#"
steps:
  - id: wait
    run: touch started; sleep 60
on_exit:
  - id: cleanup
    run: echo stopped > exit-marker
"#;

#[test]
fn linear_dag_depends_when_and_empty_skipped_outputs() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "flow.yaml",
        r#"
steps:
  - id: report
    depends: [meta, skipped]
    env:
      FILE: ${skipped.output.file}
      FIELD: ${skipped.output.field}
    run: |
      printf '%s' "[$FILE][$FIELD][${skipped.output.file}][${skipped.output.field}]" > skipped.txt
      printf '%s' "${first.output.word} ${meta.output.name}" > used.txt
  - id: first
    run: echo "word=alpha" >> "$RD_OUTPUT_FILE"
  - id: skipped
    depends: [first]
    when: ${first.output.word} != 'alpha'
    run: |
      echo "file=nope" >> "$RD_OUTPUT_FILE"
      echo '{"field":"nope"}'
    outputs:
      field: { json: ".field" }
  - id: meta
    depends: [first]
    run: echo '{"items":[{"name":"beta"}]}'
    outputs:
      name: { json: ".items[0].name" }
"#,
    );

    sandbox.json(&["start", "flow.yaml", "--run-id", "linear"]);

    assert_eq!(sandbox.read("skipped.txt"), "[][][][]");
    assert_eq!(sandbox.read("used.txt"), "alpha beta");
    let status = sandbox.status("linear");
    assert_eq!(status["status"], "succeeded");
    assert_eq!(step_status(&status, "skipped"), "skipped");
    assert_eq!(step_status(&status, "report"), "succeeded");
    assert_eq!(output(&status, "skipped", "file"), None);
}

#[test]
fn bounded_loop_repair_and_exhaustion() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "repair.yaml",
        r#"
steps:
  - id: fix
    loop:
      max: 4
      until: ${verify.output.ok} == 'true'
      steps:
        - id: implement
          env:
            REASON: ${verify.output.reason}
          run: |
            echo "$RD_LOOP_INDEX [$REASON]" >> seen.txt
            echo "patch=p$RD_LOOP_INDEX" >> "$RD_OUTPUT_FILE"
        - id: verify
          depends: [implement]
          run: |
            if [ "$RD_LOOP_INDEX" -lt 3 ]; then
              echo "ok=false" >> "$RD_OUTPUT_FILE"
              echo "reason=bad-$RD_LOOP_INDEX" >> "$RD_OUTPUT_FILE"
            else
              echo "ok=true" >> "$RD_OUTPUT_FILE"
              echo "reason=fixed" >> "$RD_OUTPUT_FILE"
            fi
  - id: after
    depends: [fix]
    run: echo "${fix.iterations} ${fix.exhausted} ${implement.output.patch} ${verify.output.reason}" > after.txt
"#,
    );

    sandbox.json(&["start", "repair.yaml", "--run-id", "repair"]);

    assert_eq!(sandbox.read("seen.txt"), "1 []\n2 [bad-1]\n3 [bad-2]\n");
    assert_eq!(sandbox.read("after.txt"), "3 false p3 fixed\n");
    let status = sandbox.status("repair");
    assert_eq!(status["status"], "succeeded");
    assert_eq!(step_rows(&status, "implement").len(), 3);
    assert_eq!(step_rows(&status, "verify").len(), 3);
    assert_eq!(output(&status, "fix", "iterations"), Some("3"));
    assert_eq!(output(&status, "fix", "exhausted"), Some("false"));

    sandbox.write(
        "exhaust.yaml",
        r#"
steps:
  - id: fix
    loop:
      max: 2
      until: ${verify.output.ok} == 'true'
      steps:
        - id: verify
          run: echo "ok=false" >> "$RD_OUTPUT_FILE"
  - id: after
    depends: [fix]
    run: touch after-exhaustion
"#,
    );

    let result = sandbox.rd(&["start", "exhaust.yaml", "--run-id", "exhaust"]);

    assert!(!result.status.success(), "{}", describe(&result));
    assert!(!sandbox.file("after-exhaustion").exists());
    let status = sandbox.status("exhaust");
    assert_eq!(status["status"], "failed");
    assert_eq!(step_rows(&status, "verify").len(), 2);
    assert_eq!(step_status(&status, "fix"), "failed");
    assert_eq!(output(&status, "fix", "exhausted"), Some("true"));
}

#[test]
fn on_exit_runs_on_success_failure_and_stop() {
    let sandbox = Sandbox::new();
    for (name, script, succeeds) in [("ok", "true", true), ("bad", "exit 1", false)] {
        sandbox.write(
            &format!("{name}.yaml"),
            &format!(
                "steps:\n  - id: main\n    run: {script}\n\
                 on_exit:\n  - id: cleanup\n    run: touch {name}-marker\n"
            ),
        );
        let result = sandbox.rd(&["start", &format!("{name}.yaml"), "--run-id", name]);
        assert_eq!(result.status.success(), succeeds, "{}", describe(&result));
        assert!(sandbox.file(&format!("{name}-marker")).exists());
    }

    sandbox.write("sleep.yaml", SLEEPER);
    let _guard = StopOnDrop(&sandbox, "sleeper");
    sandbox.json(&["start", "sleep.yaml", "--run-id", "sleeper", "--detach"]);
    wait_until("the step to start", || sandbox.file("started").exists());
    assert!(!sandbox.file("exit-marker").exists());

    let stopped = sandbox.json(&["stop", "sleeper"]);

    assert_eq!(stopped["status"], "aborted");
    assert_eq!(sandbox.read("exit-marker"), "stopped\n");
    assert_eq!(sandbox.status("sleeper")["status"], "aborted");
}

#[test]
fn duplicate_run_id_refused_atomically() {
    let sandbox = Sandbox::new();
    sandbox.write("first.yaml", "steps: [{id: a, run: echo x >> first}]\n");
    sandbox.write("second.yaml", "steps: [{id: b, run: touch second}]\n");
    sandbox.json(&["start", "first.yaml", "--run-id", "fixed-1"]);
    let before = sandbox.status("fixed-1");

    for args in [&[][..], &["--detach"][..]] {
        let mut command = vec!["start", "second.yaml", "--run-id", "fixed-1"];
        command.extend(args);
        let result = sandbox.rd(&command);

        assert!(!result.status.success(), "{}", describe(&result));
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("`fixed-1` already exists"), "{error}");
    }

    assert!(!sandbox.file("second").exists());
    assert_eq!(sandbox.read("first"), "x\n");
    assert_eq!(sandbox.status("fixed-1"), before);
}

#[test]
fn detach_survives_and_readable_via_status_list_logs() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "gated.yaml",
        r#"
steps:
  - id: gated
    run: |
      for _ in $(seq 600); do
        [ -e gate ] && break
        sleep 0.05
      done
      [ -e gate ] && echo "through the gate"
  - id: after
    depends: [gated]
    run: echo done
"#,
    );
    let _guard = StopOnDrop(&sandbox, "detached");

    let started = sandbox.json(&["start", "gated.yaml", "--run-id", "detached", "--detach"]);

    assert_eq!(started["run_id"], "detached");
    assert_eq!(started["status"], "running");
    assert!(started["pid"].as_u64().unwrap() > 0);
    assert_eq!(sandbox.status("detached")["status"], "running");

    sandbox.write("gate", "");
    wait_until("the run to succeed", || {
        sandbox.status("detached")["status"] == "succeeded"
    });

    let status = sandbox.status("detached");
    for step in ["gated", "after"] {
        let row = step_rows(&status, step)[0];
        assert_eq!(row["exit_code"], 0);
        for stream in ["stdout_path", "stderr_path"] {
            assert!(std::path::Path::new(row[stream].as_str().unwrap()).is_file());
        }
    }
    let list = sandbox.json(&["list", "--status", "succeeded"]);
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .any(|run| run["run_id"] == "detached"),
        "{list}"
    );
    let logs = sandbox.rd(&["logs", "detached", "--step", "gated"]);
    assert!(logs.status.success(), "{}", describe(&logs));
    let text = String::from_utf8_lossy(&logs.stdout);
    assert!(text.contains("through the gate"), "{text}");
    assert!(!text.contains("done"), "{text}");
}

#[test]
fn retry_skips_succeeded_preserves_outputs_and_refuses_invalid_states() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "retry.yaml",
        r#"
steps:
  - id: step_a
    run: |
      echo ran >> counter
      echo "val=hello" >> "$RD_OUTPUT_FILE"
  - id: step_b
    depends: [step_a]
    run: |
      test -f gate || exit 1
      echo "${step_a.output.val}" > b.txt
      echo "res=world" >> "$RD_OUTPUT_FILE"
  - id: step_c
    depends: [step_b]
    run: echo "${step_a.output.val} ${step_b.output.res}" > c.txt
"#,
    );
    let first = sandbox.rd(&["start", "retry.yaml", "--run-id", "again"]);
    assert!(!first.status.success(), "{}", describe(&first));
    assert_eq!(sandbox.status("again")["status"], "failed");

    sandbox.write("gate", "");
    sandbox.json(&["retry", "again"]);

    let status = sandbox.status("again");
    assert_eq!(status["status"], "succeeded");
    assert_eq!(sandbox.read("counter"), "ran\n");
    assert_eq!(step_rows(&status, "step_a").len(), 1);
    assert_eq!(step_rows(&status, "step_b").len(), 2);
    assert_eq!(sandbox.read("b.txt"), "hello\n");
    assert_eq!(sandbox.read("c.txt"), "hello world\n");

    let refused = sandbox.rd(&["retry", "again"]);
    assert!(!refused.status.success(), "{}", describe(&refused));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("succeeded"));

    sandbox.write("sleep.yaml", SLEEPER);
    let _guard = StopOnDrop(&sandbox, "busy");
    sandbox.json(&["start", "sleep.yaml", "--run-id", "busy", "--detach"]);
    wait_until("the step to start", || sandbox.file("started").exists());

    let refused = sandbox.rd(&["retry", "busy"]);

    assert!(!refused.status.success(), "{}", describe(&refused));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("running"));
    assert_eq!(sandbox.status("busy")["status"], "running");
    assert_eq!(sandbox.json(&["stop", "busy"])["status"], "aborted");
}
