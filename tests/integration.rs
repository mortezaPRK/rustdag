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
  - id: gate
    depends: [opt]
    wait: true
  - id: expensive
    depends: [opt]
    run: echo ran >> expensive.txt
  - id: end
    depends: [expensive]
    run: |
      if [ ! -f allow-end ]; then
        touch allow-end
        exit 1
      fi
"#,
    );

    let s1 = sandbox.json(&["start", "skip-wait.yaml", "--run-id", "skip-w"]);
    assert_eq!(s1["status"], "waiting");

    let r1 = sandbox.rd(&["respond", "skip-w"]);
    assert!(!r1.status.success(), "{}", describe(&r1));
    assert_eq!(sandbox.status("skip-w")["status"], "failed");
    assert_eq!(sandbox.read("expensive.txt"), "ran\n");

    // Retry re-evaluates `opt` (recording a second consecutive `skipped` row)
    // and pauses at `gate` before reaching `expensive`.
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
