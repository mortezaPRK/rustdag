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

#[test]
fn wait_step_pauses_and_respond_resumes_with_branching() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "approve.yaml",
        r#"
steps:
  - id: build
    run: echo "artifact=app-1.0" >> "$RD_OUTPUT_FILE"
  - id: decide
    depends: [build]
    wait:
      prompt: "Approve ${build.output.artifact}?"
  - id: deploy
    depends: [decide]
    when: ${decide.output.choice} == 'approve'
    run: echo "deployed ${build.output.artifact} (${decide.output.choice})" > result.txt
  - id: abort_msg
    depends: [decide]
    when: ${decide.output.choice} != 'approve'
    run: echo "aborted" > abort.txt
on_exit:
  - id: cleanup
    run: touch exit-marker
"#,
    );

    let started = sandbox.json(&["start", "approve.yaml", "--run-id", "gate-1"]);
    assert_eq!(started["status"], "waiting");
    assert!(!sandbox.file("exit-marker").exists());

    let status = sandbox.status("gate-1");
    assert_eq!(status["status"], "waiting");
    assert_eq!(step_status(&status, "decide"), "waiting");
    assert_eq!(
        step_rows(&status, "decide")[0]["prompt"],
        "Approve app-1.0?"
    );

    let human = sandbox.rd(&["status", "gate-1"]);
    assert!(human.status.success(), "{}", describe(&human));
    let human_stdout = String::from_utf8_lossy(&human.stdout);
    assert!(
        human_stdout.contains("prompt: Approve app-1.0?"),
        "{human_stdout}"
    );

    let waiting_list = sandbox.json(&["list", "--status", "waiting"]);
    assert!(
        waiting_list
            .as_array()
            .unwrap()
            .iter()
            .any(|run| run["run_id"] == "gate-1"),
        "{waiting_list}"
    );

    let resumed = sandbox.json(&[
        "respond",
        "gate-1",
        "--step",
        "decide",
        "--output",
        "choice=approve",
    ]);
    assert_eq!(resumed["status"], "succeeded");

    assert_eq!(sandbox.read("result.txt"), "deployed app-1.0 (approve)\n");
    assert!(!sandbox.file("abort.txt").exists());
    assert!(sandbox.file("exit-marker").exists());

    let final_status = sandbox.status("gate-1");
    assert_eq!(final_status["status"], "succeeded");
    assert_eq!(step_status(&final_status, "decide"), "succeeded");
    assert_eq!(step_status(&final_status, "deploy"), "succeeded");
    assert_eq!(step_status(&final_status, "abort_msg"), "skipped");
    assert_eq!(output(&final_status, "decide", "choice"), Some("approve"));
}

#[test]
fn respond_optional_step_and_detach() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "detach-wait.yaml",
        r#"
steps:
  - id: decide
    wait: true
  - id: approve_branch
    depends: [decide]
    when: ${decide.output.choice} == 'approve'
    run: echo approved > approved.txt
  - id: reject_branch
    depends: [decide]
    when: ${decide.output.choice} != 'approve'
    run: echo "rejected (${decide.output.choice})" > rejected.txt
"#,
    );

    let started = sandbox.json(&["start", "detach-wait.yaml", "--run-id", "det-wait"]);
    assert_eq!(started["status"], "waiting");

    let _guard = StopOnDrop(&sandbox, "det-wait");
    let resumed = sandbox.json(&[
        "respond",
        "det-wait",
        "--output",
        "choice=reject",
        "--detach",
    ]);
    assert_eq!(resumed["run_id"], "det-wait");
    assert_eq!(resumed["status"], "running");
    assert!(resumed["pid"].as_u64().unwrap() > 0);

    wait_until("detached respond run to succeed", || {
        sandbox.status("det-wait")["status"] == "succeeded"
    });

    assert!(!sandbox.file("approved.txt").exists());
    assert_eq!(sandbox.read("rejected.txt"), "rejected (reject)\n");
    let status = sandbox.status("det-wait");
    assert_eq!(step_status(&status, "approve_branch"), "skipped");
    assert_eq!(step_status(&status, "reject_branch"), "succeeded");
}

#[test]
fn sequential_wait_steps_and_skipped_steps_preserved() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "seq-wait.yaml",
        r#"
steps:
  - id: init
    run: echo "mode=fast" >> "$RD_OUTPUT_FILE"
  - id: skipped_early
    depends: [init]
    when: ${init.output.mode} == 'slow'
    run: touch should-not-exist
  - id: skipped_wait
    depends: [init]
    when: ${init.output.mode} == 'slow'
    wait:
      prompt: "Never shown"
  - id: first_wait
    depends: [skipped_early, skipped_wait]
    wait:
      prompt: "First gate"
  - id: second_wait
    depends: [first_wait]
    wait: true
  - id: finish
    depends: [second_wait]
    run: echo "note=${first_wait.output.note}" > done.txt
"#,
    );

    let s1 = sandbox.json(&["start", "seq-wait.yaml", "--run-id", "seq-1"]);
    assert_eq!(s1["status"], "waiting");
    let st1 = sandbox.status("seq-1");
    assert_eq!(step_status(&st1, "skipped_early"), "skipped");
    assert_eq!(step_status(&st1, "skipped_wait"), "skipped");
    assert_eq!(step_status(&st1, "first_wait"), "waiting");

    let s2 = sandbox.json(&["respond", "seq-1", "--output", "note=ok"]);
    assert_eq!(s2["status"], "waiting");
    let st2 = sandbox.status("seq-1");
    assert_eq!(step_status(&st2, "first_wait"), "succeeded");
    assert_eq!(step_status(&st2, "second_wait"), "waiting");

    let s3 = sandbox.json(&["respond", "seq-1"]);
    assert_eq!(s3["status"], "succeeded");
    assert_eq!(sandbox.read("done.txt"), "note=ok\n");
    assert!(!sandbox.file("should-not-exist").exists());

    let final_status = sandbox.status("seq-1");
    assert_eq!(final_status["status"], "succeeded");
    assert_eq!(step_rows(&final_status, "skipped_early").len(), 1);
    assert_eq!(step_rows(&final_status, "skipped_wait").len(), 1);
    assert_eq!(step_status(&final_status, "skipped_early"), "skipped");
    assert_eq!(step_status(&final_status, "skipped_wait"), "skipped");
    assert_eq!(step_status(&final_status, "first_wait"), "succeeded");
    assert_eq!(step_status(&final_status, "second_wait"), "succeeded");
    assert_eq!(step_status(&final_status, "finish"), "succeeded");
}

#[test]
fn wait_step_inside_bounded_loop() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "loop-wait.yaml",
        r#"
steps:
  - id: fix
    loop:
      max: 3
      until: ${decide.output.action} == 'approve'
      steps:
        - id: check
          run: echo "check-$RD_LOOP_INDEX" >> log.txt
        - id: decide
          depends: [check]
          wait: true
        - id: apply
          depends: [decide]
          run: echo "apply-$RD_LOOP_INDEX-${decide.output.action}" >> log.txt
  - id: after
    depends: [fix]
    run: echo "${fix.iterations} ${fix.exhausted} ${decide.output.action}" > after.txt
"#,
    );

    let s1 = sandbox.json(&["start", "loop-wait.yaml", "--run-id", "loop-w"]);
    assert_eq!(s1["status"], "waiting");
    let st1 = sandbox.status("loop-w");
    assert_eq!(st1["status"], "waiting");
    assert_eq!(step_status(&st1, "fix"), "waiting");
    assert_eq!(step_status(&st1, "decide"), "waiting");
    assert_eq!(sandbox.read("log.txt"), "check-1\n");

    let s2 = sandbox.json(&["respond", "loop-w", "--output", "action=retry"]);
    assert_eq!(s2["status"], "waiting");
    let st2 = sandbox.status("loop-w");
    assert_eq!(st2["status"], "waiting");
    assert_eq!(step_status(&st2, "fix"), "waiting");
    assert_eq!(step_status(&st2, "decide"), "waiting");
    assert_eq!(step_rows(&st2, "decide").len(), 2);
    assert_eq!(sandbox.read("log.txt"), "check-1\napply-1-retry\ncheck-2\n");

    let s3 = sandbox.json(&["respond", "loop-w", "--output", "action=approve"]);
    assert_eq!(s3["status"], "succeeded");
    assert_eq!(
        sandbox.read("log.txt"),
        "check-1\napply-1-retry\ncheck-2\napply-2-approve\n"
    );
    assert_eq!(sandbox.read("after.txt"), "2 false approve\n");

    let final_status = sandbox.status("loop-w");
    assert_eq!(final_status["status"], "succeeded");
    assert_eq!(output(&final_status, "fix", "iterations"), Some("2"));
    assert_eq!(output(&final_status, "fix", "exhausted"), Some("false"));
    assert_eq!(step_status(&final_status, "after"), "succeeded");
}

#[test]
fn stop_waiting_run_and_invalid_respond_or_retry() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "stop-wait.yaml",
        r#"
steps:
  - id: prep
    run: echo ran >> prep.txt
  - id: gate
    depends: [prep]
    wait: true
on_exit:
  - id: cleanup
    run: echo cleaned >> exit-marker
"#,
    );

    let started = sandbox.json(&["start", "stop-wait.yaml", "--run-id", "stop-w"]);
    assert_eq!(started["status"], "waiting");
    assert!(!sandbox.file("exit-marker").exists());

    let retry_waiting = sandbox.rd(&["retry", "stop-w"]);
    assert!(
        !retry_waiting.status.success(),
        "{}",
        describe(&retry_waiting)
    );

    let wrong_step = sandbox.rd(&["respond", "stop-w", "--step", "nope"]);
    assert!(!wrong_step.status.success(), "{}", describe(&wrong_step));

    let stopped = sandbox.json(&["stop", "stop-w"]);
    assert_eq!(stopped["status"], "aborted");
    assert_eq!(sandbox.read("exit-marker"), "cleaned\n");
    let st_aborted = sandbox.status("stop-w");
    assert_eq!(st_aborted["status"], "aborted");
    assert_eq!(step_status(&st_aborted, "gate"), "aborted");

    let respond_aborted = sandbox.rd(&["respond", "stop-w"]);
    assert!(
        !respond_aborted.status.success(),
        "{}",
        describe(&respond_aborted)
    );

    let retried = sandbox.json(&["retry", "stop-w"]);
    assert_eq!(retried["status"], "waiting");
    let st_retried = sandbox.status("stop-w");
    assert_eq!(st_retried["status"], "waiting");
    assert_eq!(step_status(&st_retried, "gate"), "waiting");
    assert_eq!(sandbox.read("prep.txt"), "ran\n");
}

#[test]
fn retry_from_wait_step_invalidates_transitive_descendants_on_respond() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "chain.yaml",
        r#"
steps:
  - id: gate
    wait: true
  - id: mid
    depends: [gate]
    run: |
      echo "mid-${gate.output.v}" >> trace.txt
      echo "m=mid-${gate.output.v}" >> "$RD_OUTPUT_FILE"
  - id: leaf
    depends: [mid]
    run: echo "leaf-${mid.output.m}" >> trace.txt
  - id: end
    depends: [leaf]
    run: |
      if [ ! -f allow-end ]; then
        touch allow-end
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "chain.yaml", "--run-id", "chain"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.rd(&["respond", "chain", "--output", "v=1"]);
    assert!(!r1.status.success(), "{}", describe(&r1));
    assert_eq!(sandbox.status("chain")["status"], "failed");
    assert_eq!(sandbox.read("trace.txt"), "mid-1\nleaf-mid-1\n");

    let retried = sandbox.json(&["retry", "chain", "--step", "gate"]);
    assert_eq!(retried["status"], "waiting");

    let r2 = sandbox.json(&["respond", "chain", "--output", "v=2"]);
    assert_eq!(r2["status"], "succeeded");
    assert_eq!(
        sandbox.read("trace.txt"),
        "mid-1\nleaf-mid-1\nmid-2\nleaf-mid-2\n"
    );
    let st = sandbox.status("chain");
    assert_eq!(step_rows(&st, "mid").len(), 2);
    assert_eq!(step_rows(&st, "leaf").len(), 2);
}

#[test]
fn respond_keeps_workflow_dir_after_yaml_deleted_while_waiting() {
    let sandbox = Sandbox::new();
    let sub = sandbox.file("sub");
    std::fs::create_dir_all(&sub).unwrap();
    let yaml_path = sandbox.write(
        "sub/flow.yaml",
        r#"
steps:
  - id: gate
    wait: true
  - id: after
    depends: [gate]
    run: pwd > where.txt
"#,
    );

    let started = sandbox.json(&["start", "sub/flow.yaml", "--run-id", "del-yaml"]);
    assert_eq!(started["status"], "waiting");

    std::fs::remove_file(&yaml_path).unwrap();

    let resumed = sandbox.json(&["respond", "del-yaml"]);
    assert_eq!(resumed["status"], "succeeded");
    let recorded = std::fs::canonicalize(sandbox.read("sub/where.txt").trim()).unwrap();
    let expected = std::fs::canonicalize(&sub).unwrap();
    assert_eq!(recorded, expected);
}

#[test]
fn consecutive_skipped_rows_before_wait_do_not_rerun_succeeded_dependents() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "skip-wait.yaml",
        r#"
params:
  run_opt:
    default: "no"
steps:
  - id: opt
    when: ${params.run_opt} == 'yes'
    run: echo opt >> opt.txt
  - id: expensive
    depends: [opt]
    run: echo ran >> expensive.txt
  - id: gate
    depends: [opt]
    wait: true
"#,
    );

    let s1 = sandbox.json(&["start", "skip-wait.yaml", "--run-id", "skip-w"]);
    assert_eq!(s1["status"], "waiting");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");

    // Abort while `gate` is waiting so plain `retry` must pause at `gate` again.
    let stopped = sandbox.json(&["stop", "skip-w"]);
    assert_eq!(stopped["status"], "aborted");

    // Retry re-evaluates `opt` (recording a second consecutive `skipped` row),
    // skips `expensive`, and pauses at `gate`.
    let retried = sandbox.json(&["retry", "skip-w"]);
    assert_eq!(retried["status"], "waiting");

    // Resuming must not treat `expensive` as stale due to the second `skipped` row.
    let r2 = sandbox.json(&["respond", "skip-w"]);
    assert_eq!(r2["status"], "succeeded");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");
    let st = sandbox.status("skip-w");
    assert_eq!(step_rows(&st, "opt").len(), 2);
    assert_eq!(step_rows(&st, "expensive").len(), 1);
}

#[test]
fn retry_step_preserves_pending_targets_across_wait_pause() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "pending-retry.yaml",
        r#"
params:
  run_opt:
    default: "no"
steps:
  - id: opt
    when: ${params.run_opt} == 'yes'
    run: echo opt >> opt.txt
  - id: gate
    depends: [opt]
    wait: true
  - id: expensive
    depends: [opt]
    run: echo ran >> expensive.txt
  - id: end
    depends: [gate, expensive]
    run: |
      if [ ! -f allow-end ]; then
        touch allow-end
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "pending-retry.yaml", "--run-id", "pend"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.rd(&["respond", "pend"]);
    assert!(!r1.status.success(), "{}", describe(&r1));
    assert_eq!(sandbox.status("pend")["status"], "failed");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");

    // Explicit `retry --step opt` pauses at `gate` before reaching `expensive`.
    let retried = sandbox.json(&["retry", "pend", "--step", "opt"]);
    assert_eq!(retried["status"], "waiting");

    // Resuming must remember that `expensive` was forced by `--step opt` and re-run it.
    let r2 = sandbox.json(&["respond", "pend"]);
    assert_eq!(r2["status"], "succeeded");
    assert_eq!(sandbox.read("expensive.txt"), "ran\nran\n");
    let st = sandbox.status("pend");
    assert_eq!(step_rows(&st, "expensive").len(), 2);
}

#[test]
fn repeated_skip_after_rebuilt_dependency_does_not_reset_wait_response() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "rebuilt-skip.yaml",
        r#"
params:
  run_opt:
    default: "no"
steps:
  - id: build
    run: echo built >> build.txt
  - id: optional
    depends: [build]
    when: ${params.run_opt} == 'yes'
    run: echo opt >> opt.txt
  - id: approve
    depends: [optional]
    wait: true
  - id: tail
    depends: [approve]
    run: |
      echo tail >> tail.txt
      if [ ! -f allow-tail ]; then
        touch allow-tail
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "rebuilt-skip.yaml", "--run-id", "rebuilt"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.rd(&["respond", "rebuilt"]);
    assert!(!r1.status.success(), "{}", describe(&r1));
    assert_eq!(sandbox.status("rebuilt")["status"], "failed");

    // Retry from `build` re-runs `build`, records a second `skipped` row for `optional`,
    // and pauses at `approve`.
    let retried = sandbox.json(&["retry", "rebuilt", "--step", "build"]);
    assert_eq!(retried["status"], "waiting");

    // Responding must complete `approve` and run `tail` without re-pausing at `approve`.
    let r2 = sandbox.json(&["respond", "rebuilt"]);
    assert_eq!(r2["status"], "succeeded");
    assert_eq!(sandbox.read("build.txt"), "built\nbuilt\n");
    assert_eq!(sandbox.read("tail.txt"), "tail\ntail\n");
    let st = sandbox.status("rebuilt");
    assert_eq!(step_rows(&st, "approve").len(), 2);
    assert_eq!(step_status(&st, "approve"), "succeeded");
}

#[test]
fn plain_retry_does_not_rerun_succeeded_descendants_of_unchanged_skip() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "plain-skip.yaml",
        r#"
params:
  run_opt:
    default: "no"
steps:
  - id: opt
    when: ${params.run_opt} == 'yes'
    run: echo opt >> opt.txt
  - id: expensive
    depends: [opt]
    run: echo ran >> expensive.txt
  - id: end
    depends: [expensive]
    run: |
      echo end >> end.txt
      if [ ! -f allow-end ]; then
        touch allow-end
        exit 1
      fi
"#,
    );

    let s1 = sandbox.rd(&["start", "plain-skip.yaml", "--run-id", "plain-skip"]);
    assert!(!s1.status.success(), "{}", describe(&s1));
    assert_eq!(sandbox.status("plain-skip")["status"], "failed");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");

    // Plain `retry` re-evaluates `opt` (still skipped) but does NOT re-run `expensive`.
    let retried = sandbox.json(&["retry", "plain-skip"]);
    assert_eq!(retried["status"], "succeeded");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");
    assert_eq!(sandbox.read("end.txt"), "end\nend\n");
    let st = sandbox.status("plain-skip");
    assert_eq!(step_rows(&st, "expensive").len(), 1);
    assert_eq!(step_rows(&st, "end").len(), 2);
}

#[test]
fn respond_wait_id_rejects_stale_wait_generation() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "loop-wait-id.yaml",
        r#"
steps:
  - id: review
    loop:
      max: 3
      until: ${gate.output.done} == 'yes'
      steps:
        - id: gate
          wait: { prompt: "iter ${loop.index}" }
"#,
    );

    let s1 = sandbox.json(&["start", "loop-wait-id.yaml", "--run-id", "wid"]);
    assert_eq!(s1["status"], "waiting");

    let st1 = sandbox.status("wid");
    let id1 = step_rows(&st1, "gate")[0]["id"].as_i64().unwrap();
    let id1_str = id1.to_string();

    // Respond to iteration 1 using its exact wait_id; loop advances to iteration 2.
    let r1 = sandbox.json(&[
        "respond",
        "wid",
        "--wait-id",
        &id1_str,
        "--output",
        "done=no",
    ]);
    assert_eq!(r1["status"], "waiting");

    let st2 = sandbox.status("wid");
    let gate_rows = step_rows(&st2, "gate");
    assert_eq!(gate_rows.len(), 2);
    assert_eq!(gate_rows[1]["status"], "waiting");
    let id2 = gate_rows[1]["id"].as_i64().unwrap();
    assert_ne!(id1, id2);

    // Re-submitting stale --wait-id <id1> must fail and NOT approve iteration 2.
    let stale = sandbox.rd(&[
        "respond",
        "wid",
        "--wait-id",
        &id1_str,
        "--output",
        "done=yes",
    ]);
    assert!(!stale.status.success(), "{}", describe(&stale));
    let stderr = String::from_utf8_lossy(&stale.stderr);
    assert!(
        stderr.contains(&format!("wait step id {id1} is not waiting")),
        "{stderr}"
    );
    let st_after_stale = sandbox.status("wid");
    assert_eq!(st_after_stale["status"], "waiting");
    assert_eq!(step_rows(&st_after_stale, "gate")[1]["status"], "waiting");

    // Responding with iteration 2's --wait-id succeeds.
    let id2_str = id2.to_string();
    let r2 = sandbox.json(&[
        "respond",
        "wid",
        "--wait-id",
        &id2_str,
        "--output",
        "done=yes",
    ]);
    assert_eq!(r2["status"], "succeeded");
}

#[test]
fn pending_retry_targets_survive_stop_and_subsequent_retry() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "pending-stop.yaml",
        r#"
params:
  run_opt:
    default: "no"
steps:
  - id: opt
    when: ${params.run_opt} == 'yes'
    run: echo opt >> opt.txt
  - id: gate
    depends: [opt]
    wait: true
  - id: expensive
    depends: [opt]
    run: echo ran >> expensive.txt
  - id: end
    depends: [gate, expensive]
    run: |
      if [ ! -f allow-end ]; then
        touch allow-end
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "pending-stop.yaml", "--run-id", "pstop"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.rd(&["respond", "pstop"]);
    assert!(!r1.status.success(), "{}", describe(&r1));
    assert_eq!(sandbox.status("pstop")["status"], "failed");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");

    // Explicit `retry --step opt` pauses at `gate`, leaving `expensive` pending.
    let retried = sandbox.json(&["retry", "pstop", "--step", "opt"]);
    assert_eq!(retried["status"], "waiting");

    // Stop while waiting; `pending_steps` must be preserved across abort.
    let stopped = sandbox.json(&["stop", "pstop"]);
    assert_eq!(stopped["status"], "aborted");

    // Plain `rd retry` pauses at `gate` again while keeping `expensive` pending.
    let retried2 = sandbox.json(&["retry", "pstop"]);
    assert_eq!(retried2["status"], "waiting");

    // Resuming must still re-run `expensive`.
    let r2 = sandbox.json(&["respond", "pstop"]);
    assert_eq!(r2["status"], "succeeded");
    assert_eq!(sandbox.read("expensive.txt"), "ran\nran\n");
    let st = sandbox.status("pstop");
    assert_eq!(step_rows(&st, "expensive").len(), 2);
}

#[test]
fn respond_fails_when_workflow_directory_deleted_while_waiting() {
    let sandbox = Sandbox::new();
    let sub = sandbox.file("sub");
    let other = sandbox.file("other");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    sandbox.write(
        "sub/flow.yaml",
        r#"
steps:
  - id: gate
    wait: true
  - id: after
    depends: [gate]
    run: pwd > where.txt
"#,
    );

    let started = sandbox.json(&["start", "sub/flow.yaml", "--run-id", "del-dir"]);
    assert_eq!(started["status"], "waiting");

    std::fs::remove_dir_all(&sub).unwrap();

    // Run `rd respond` from a different directory; it must fail instead of using responder's cwd.
    let out = sandbox
        .command(env!("CARGO_BIN_EXE_rd"))
        .current_dir(&other)
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(["respond", "del-dir"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "{}", describe(&out));
    assert!(!other.join("where.txt").exists());
    let st = sandbox.status("del-dir");
    assert_eq!(st["status"], "failed");
    let err = st["error"].as_str().unwrap_or_default();
    assert!(
        err.contains("working directory") && err.contains("does not exist"),
        "{err}"
    );
}

#[test]
fn completed_pending_steps_do_not_rerun_after_on_exit_failure() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "pending-onexit.yaml",
        r#"
steps:
  - id: approve1
    wait: true
  - id: approve2
    depends: [approve1]
    wait: true
  - id: deploy
    depends: [approve2]
    run: echo deployed >> deploy.log
on_exit:
  - id: cleanup
    run: |
      if [ ! -f cleanup-ok ]; then
        touch cleanup-ok
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "pending-onexit.yaml", "--run-id", "pon"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.json(&["respond", "pon"]);
    assert_eq!(r1["status"], "waiting");

    // Responding to approve2 runs `deploy`, then `on_exit` fails on its first run.
    let r2 = sandbox.rd(&["respond", "pon"]);
    assert!(!r2.status.success(), "{}", describe(&r2));
    assert_eq!(sandbox.status("pon")["status"], "failed");
    assert_eq!(sandbox.read("deploy.log"), "deployed\n");

    // Plain `rd retry` re-runs `on_exit` (which now succeeds) without re-running `deploy`.
    let retried = sandbox.json(&["retry", "pon"]);
    assert_eq!(retried["status"], "succeeded");
    assert_eq!(sandbox.read("deploy.log"), "deployed\n");
    let st = sandbox.status("pon");
    assert_eq!(step_rows(&st, "deploy").len(), 1);
}

#[test]
fn every_completed_step_reports_timestamps_and_duration() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "timed.yaml",
        r#"
steps:
  - id: skipped
    when: "'a' == 'b'"
    run: "true"
  - id: fix
    loop:
      max: 1
      steps:
        - id: slow
          run: sleep 0.2
  - id: gate
    depends: [fix]
    wait: true
"#,
    );

    sandbox.json(&["start", "timed.yaml", "--run-id", "timed"]);
    let status = sandbox.status("timed");
    let gate = step_rows(&status, "gate")[0];
    assert!(gate["duration_ms"].is_null(), "{gate}");

    sandbox.json(&["respond", "timed"]);
    let status = sandbox.status("timed");
    for step in status["steps"].as_array().unwrap() {
        assert!(step["started_at"].is_string(), "{step}");
        assert!(step["finished_at"].is_string(), "{step}");
        assert!(step["duration_ms"].as_i64().unwrap() >= 0, "{step}");
    }
    assert!(step_rows(&status, "slow")[0]["duration_ms"].as_i64() >= Some(200));
    let text = sandbox.rd(&["status", "timed"]);
    let text = String::from_utf8_lossy(&text.stdout);
    assert!(text.contains("skipped  skipped ("), "{text}");
}

#[test]
fn running_and_stopped_steps_report_durations() {
    let sandbox = Sandbox::new();
    sandbox.write("sleep.yaml", SLEEPER);
    let _guard = StopOnDrop(&sandbox, "live");
    sandbox.json(&["start", "sleep.yaml", "--run-id", "live", "--detach"]);
    wait_until("the step to start", || sandbox.file("started").exists());

    let step = step_rows(&sandbox.status("live"), "wait")[0].clone();
    assert!(step["finished_at"].is_null(), "{step}");
    assert!(step["duration_ms"].as_i64().unwrap() >= 0, "{step}");

    sandbox.json(&["stop", "live"]);
    let step = step_rows(&sandbox.status("live"), "wait")[0].clone();
    assert!(step["finished_at"].is_string(), "{step}");
    assert!(step["duration_ms"].is_i64(), "{step}");
}

/// Starts a foreground run and waits until its step is running.
fn start_orphanable(sandbox: &Sandbox, run_id: &str) -> std::process::Child {
    sandbox.write(
        "orphan.yaml",
        r#"
steps:
  - id: wait
    run: echo $$ > step-pid; touch started-$RD_RUN_ID; sleep 60
on_exit:
  - id: cleanup
    run: echo "$RD_RUN_ID" >> exit-marker
"#,
    );
    let child = sandbox
        .command(env!("CARGO_BIN_EXE_rd"))
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(["start", "orphan.yaml", "--run-id", run_id])
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    wait_until("the step to start", || {
        sandbox.file(&format!("started-{run_id}")).exists()
    });
    child
}

#[test]
fn gc_aborts_killed_runs_and_leaves_live_ones() {
    let sandbox = Sandbox::new();
    let _guard = StopOnDrop(&sandbox, "live");
    let mut live = start_orphanable(&sandbox, "live");
    let mut dead = start_orphanable(&sandbox, "dead");
    let pid = dead.id();
    dead.kill().unwrap();

    // The killed runner is still an unreaped zombie here.
    let swept = sandbox.json(&["gc"]);
    assert_eq!(swept["reconciled"], serde_json::json!(["dead"]));
    dead.wait().unwrap();

    let status = sandbox.status("dead");
    assert_eq!(status["status"], "aborted");
    assert!(status["finished_at"].is_string(), "{status}");
    assert_eq!(
        status["error"],
        format!("owner process {pid} exited unexpectedly")
    );
    assert_eq!(step_status(&status, "wait"), "aborted");
    assert_eq!(sandbox.read("exit-marker"), "dead\n");
    assert_eq!(sandbox.status("live")["status"], "running");

    assert_eq!(
        sandbox.json(&["reconcile"])["reconciled"],
        serde_json::json!([])
    );
    sandbox.json(&["stop", "live"]);
    live.wait().unwrap();
}

#[test]
fn status_and_list_reconcile_lazily_and_run_on_exit_once() {
    let sandbox = Sandbox::new();
    for run_id in ["one", "two", "three"] {
        let mut runner = start_orphanable(&sandbox, run_id);
        runner.kill().unwrap();
        runner.wait().unwrap();
    }

    assert_eq!(sandbox.status("one")["status"], "aborted");
    assert_eq!(sandbox.read("exit-marker"), "one\n");

    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| sandbox.json(&["list"]));
        }
    });
    wait_until("both runs to be aborted", || {
        let runs = sandbox.json(&["list", "--status", "aborted"]);
        runs.as_array().unwrap().len() == 3
    });
    let mut cleaned: Vec<String> = sandbox
        .read("exit-marker")
        .lines()
        .map(str::to_string)
        .collect();
    cleaned.sort();
    assert_eq!(cleaned, ["one", "three", "two"]);
}

const LOCKED: &str = r#"
concurrency_key: deploy-${params.project}
params:
  project: app
steps:
  - id: work
    run: |
      touch started-$RD_RUN_ID
      while [ ! -f release ]; do sleep 0.05; done
on_exit:
  - id: cleanup
    run: echo "$RD_RUN_ID" >> exit-marker
"#;

fn assert_lock_held(sandbox: &Sandbox, args: &[&str], key: &str, holder: &str) {
    let mut command = vec!["--json"];
    command.extend(args);
    let result = sandbox.rd(&command);
    assert_eq!(result.status.code(), Some(2), "{}", describe(&result));
    let error: serde_json::Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["code"], "lock_held");
    assert_eq!(error["lock_key"], key);
    assert_eq!(error["holder_run_id"], holder);
    assert!(error["error"].is_string());
}

#[test]
fn concurrency_key_is_single_flight_until_the_holder_ends() {
    let sandbox = Sandbox::new();
    sandbox.write("locked.yaml", LOCKED);
    let _guard = StopOnDrop(&sandbox, "a");
    sandbox.json(&["start", "locked.yaml", "--run-id", "a", "--detach"]);

    for extra in [&[][..], &["--detach"][..]] {
        let mut args = vec!["start", "locked.yaml", "--run-id", "b"];
        args.extend(extra);
        assert_lock_held(&sandbox, &args, "deploy-app", "a");
    }
    // Another key, from a parameter or the command line, is free.
    let _other = StopOnDrop(&sandbox, "other");
    let _manual = StopOnDrop(&sandbox, "manual");
    sandbox.json(&[
        "start",
        "locked.yaml",
        "--run-id",
        "other",
        "--detach",
        "--param",
        "project=web",
    ]);
    sandbox.json(&[
        "start",
        "locked.yaml",
        "--run-id",
        "manual",
        "--detach",
        "--lock-key",
        "mine",
    ]);
    assert_eq!(sandbox.status("manual")["lock_key"], "mine");

    let mut waiter = sandbox
        .command(env!("CARGO_BIN_EXE_rd"))
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(["start", "locked.yaml", "--run-id", "b", "--wait-lock"])
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!sandbox.file("started-b").exists());
    assert!(waiter.try_wait().unwrap().is_none());
    sandbox.write("release", "");
    assert!(waiter.wait().unwrap().success());
    assert_eq!(sandbox.status("b")["status"], "succeeded");
}

#[test]
fn wait_lock_is_interrupted_by_a_signal() {
    let sandbox = Sandbox::new();
    sandbox.write("gate.yaml", "steps: [{id: gate, wait: true}]\n");
    sandbox.json(&["start", "gate.yaml", "--run-id", "a", "--lock-key", "k"]);
    // A waiting run holds its key.
    let start = ["start", "gate.yaml", "--run-id", "b", "--lock-key", "k"];
    assert_lock_held(&sandbox, &start, "k", "a");

    for extra in [&[][..], &["--detach"][..]] {
        let mut waiter = sandbox
            .command(env!("CARGO_BIN_EXE_rd"))
            .arg("--db")
            .arg(sandbox.file("rd.db"))
            .args(start)
            .arg("--wait-lock")
            .args(extra)
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(waiter.try_wait().unwrap().is_none());
        sandbox
            .command("kill")
            .args(["-INT", &waiter.id().to_string()])
            .status()
            .unwrap();
        assert!(!waiter.wait().unwrap().success());
        assert_eq!(sandbox.json(&["list"]).as_array().unwrap().len(), 1);
    }
}

#[test]
fn detached_wait_is_cancelled_even_if_sigint_was_inherited_as_ignored() {
    let sandbox = Sandbox::new();
    sandbox.write("gate.yaml", "steps: [{id: gate, wait: true}]\n");
    sandbox.json(&["start", "gate.yaml", "--run-id", "a", "--lock-key", "k"]);

    let mut waiter = sandbox
        .command("sh")
        .args(["-c", r#"trap "" INT; exec "$@""#, "sh"])
        .arg(env!("CARGO_BIN_EXE_rd"))
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(["start", "gate.yaml", "--run-id", "b", "--lock-key", "k"])
        .args(["--wait-lock", "--detach"])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(waiter.try_wait().unwrap().is_none());
    sandbox
        .command("kill")
        .args(["-INT", &waiter.id().to_string()])
        .status()
        .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let status = loop {
        if let Some(status) = waiter.try_wait().unwrap() {
            break status;
        }
        if std::time::Instant::now() > deadline {
            let _ = waiter.kill();
            panic!("the waiter ignored SIGINT");
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    };
    assert!(!status.success());
    assert_eq!(sandbox.json(&["list"]).as_array().unwrap().len(), 1);
}

#[test]
fn killed_holder_is_reclaimed_and_retry_respects_the_lock() {
    let sandbox = Sandbox::new();
    sandbox.write("locked.yaml", LOCKED);
    let mut holder = sandbox
        .command(env!("CARGO_BIN_EXE_rd"))
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(["start", "locked.yaml", "--run-id", "dead"])
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    wait_until("the step to start", || {
        sandbox.file("started-dead").exists()
    });
    holder.kill().unwrap();
    holder.wait().unwrap();

    let _guard = StopOnDrop(&sandbox, "next");
    sandbox.json(&["start", "locked.yaml", "--run-id", "next", "--detach"]);
    assert_eq!(sandbox.status("dead")["status"], "aborted");
    assert_eq!(sandbox.read("exit-marker"), "dead\n");
    assert_lock_held(&sandbox, &["retry", "dead"], "deploy-app", "next");

    // A run started after a reclaim is not treated as stopped.
    sandbox.write("release", "");
    wait_until("the next run to succeed", || {
        sandbox.status("next")["status"] == "succeeded"
    });
    assert_eq!(sandbox.json(&["retry", "dead"])["status"], "succeeded");
}

#[test]
fn concurrency_key_may_only_use_declared_params() {
    let sandbox = Sandbox::new();
    for key in ["${run.id}", "${params.nope}", "${HOME}"] {
        sandbox.write(
            "bad.yaml",
            &format!("concurrency_key: \"{key}\"\nsteps: [{{id: a, run: x}}]\n"),
        );
        let result = sandbox.rd(&["validate", "bad.yaml"]);
        assert!(!result.status.success(), "{key}: {}", describe(&result));
    }
}

#[test]
fn tags_are_shown_and_filter_the_list() {
    let sandbox = Sandbox::new();
    sandbox.write("gate.yaml", "steps: [{id: gate, wait: true}]\n");
    sandbox.write("ok.yaml", "steps: [{id: a, run: 'true'}]\n");
    let start = |file: &str, run_id: &str, tags: &[&str]| {
        let mut args = vec!["start", file, "--run-id", run_id];
        for tag in tags {
            args.extend(["--tag", tag]);
        }
        sandbox.json(&args)
    };
    let started = start("gate.yaml", "a", &["ticket=T-1", "project=x"]);
    assert_eq!(started["tags"]["ticket"], "T-1");
    start("ok.yaml", "b", &["ticket=T-1", "note=a=b c"]);
    start("ok.yaml", "c", &[]);

    assert_eq!(sandbox.status("b")["tags"]["note"], "a=b c");
    assert_eq!(sandbox.status("c")["tags"], serde_json::json!({}));
    let ids = |args: &[&str]| -> Vec<String> {
        let mut command = vec!["list"];
        command.extend(args);
        sandbox
            .json(&command)
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["run_id"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(ids(&["--tag", "ticket=T-1"]), ["b", "a"]);
    assert_eq!(ids(&["--tag", "ticket=T-1", "--tag", "project=x"]), ["a"]);
    assert_eq!(ids(&["--tag", "ticket=T-1", "--status", "waiting"]), ["a"]);
    assert_eq!(ids(&["--tag", "ticket=T-1", "--limit", "1"]), ["b"]);
    assert!(ids(&["--tag", "ticket=T-2"]).is_empty());
    let text = sandbox.rd(&["list"]);
    let text = String::from_utf8_lossy(&text.stdout);
    assert!(text.contains("project=x ticket=T-1"), "{text}");

    let bad = sandbox.rd(&["start", "ok.yaml", "--run-id", "d", "--tag", "=v"]);
    assert!(!bad.status.success(), "{}", describe(&bad));
    assert_eq!(ids(&[]).len(), 3);
}

#[test]
fn run_id_prefixes_work_in_every_run_command() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "flow.yaml",
        "steps:\n  - id: gate\n    wait: true\n  - id: end\n    depends: [gate]\n    run: test -f ok\n",
    );
    for run_id in ["alpha-111", "alpha-222", "beta-333"] {
        sandbox.json(&["start", "flow.yaml", "--run-id", run_id]);
    }

    let ambiguous = sandbox.rd(&["stop", "alpha"]);
    assert!(!ambiguous.status.success(), "{}", describe(&ambiguous));
    let error = String::from_utf8_lossy(&ambiguous.stderr);
    assert!(error.contains("alpha-111, alpha-222"), "{error}");

    assert_eq!(sandbox.status("b")["run_id"], "beta-333");
    assert_eq!(sandbox.json(&["logs", "b"])["run_id"], "beta-333");
    assert_eq!(sandbox.json(&["stop", "alpha-1"])["run_id"], "alpha-111");
    let failed = sandbox.rd(&["respond", "b"]);
    assert!(!failed.status.success(), "{}", describe(&failed));
    sandbox.write("ok", "");
    let retried = sandbox.json(&["retry", "be"]);
    assert_eq!(retried["run_id"], "beta-333");
    assert_eq!(retried["status"], "succeeded");
}
