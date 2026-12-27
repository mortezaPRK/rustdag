//! A real delivery workflow shape — claim, a bounded author/verify loop, a
//! conditional land, outcome recording and cleanup — against a throwaway Git
//! repository, a file-backed tracker and a scripted author.

mod common;

use common::{Sandbox, output, step_rows, step_status};
use serde_json::Value;

const WORKFLOW: &str = r#"
name: deliver-ticket
params:
  TICKET: { type: string, required: true }
  MODE: { type: string, required: true }
steps:
  - id: claim
    run: |
      set -euo pipefail
      state="$(./tracker.sh get state)"
      case "$state" in
        queued/auto) policy=auto ;;
        queued/ask) policy=ask ;;
        *) echo "ticket is $state" >&2; exit 1 ;;
      esac
      ./tracker.sh set state "running/$policy"
      echo "policy=$policy" >> "$RD_OUTPUT_FILE"
      echo "base=$(git -C repo rev-parse main)" >> "$RD_OUTPUT_FILE"

  - id: author_verify
    depends: [claim]
    loop:
      max: 2
      until: ${verify.output.verified} == 'true'
      on_exhaust: continue
      steps:
        - id: implement
          env:
            BASE: ${claim.output.base}
            SESSION_ID: ${implement.output.session_id}
            VERIFY_REASON: ${verify.output.reason}
          run: |
            set -euo pipefail
            wt="$PWD/author-$TICKET-$RD_RUN_ID"
            if [ ! -d "$wt" ]; then
              git -C repo worktree add -q -b "author/$TICKET" "$wt" "$BASE" >&2
            fi
            ./author.sh "$wt" "$SESSION_ID" "$VERIFY_REASON"
          outputs:
            session_id: { json: ".session_id" }
            candidate: { json: ".candidate" }
        - id: verify
          depends: [implement]
          env:
            CANDIDATE: ${implement.output.candidate}
          run: |
            set -euo pipefail
            wt="$PWD/verify-$RD_RUN_ID-$RD_LOOP_INDEX"
            git -C repo worktree add -q --detach "$wt" "$CANDIDATE" >&2
            trap 'git -C repo worktree remove --force "$wt" >&2' EXIT
            if (cd "$wt" && test "$(sh answer.sh)" = 42) >&2; then
              echo '{"verified":"true","reason":"ok"}'
            else
              echo '{"verified":"false","reason":"wrong_answer"}'
            fi
          outputs:
            verified: { json: ".verified" }
            reason: { json: ".reason" }

  - id: land
    depends: [author_verify]
    when: ${verify.output.verified} == 'true' && ${claim.output.policy} == 'auto'
    env:
      CANDIDATE: ${implement.output.candidate}
    run: |
      set -euo pipefail
      git -C repo merge -q --no-ff -m "Deliver $TICKET" "$CANDIDATE" >&2
      echo "status=landed" >> "$RD_OUTPUT_FILE"
      echo "merge_sha=$(git -C repo rev-parse HEAD)" >> "$RD_OUTPUT_FILE"

  - id: record_outcome
    depends: [land]
    env:
      POLICY: ${claim.output.policy}
      VERIFIED: ${verify.output.verified}
      ATTEMPTS: ${author_verify.iterations}
      LAND_STATUS: ${land.output.status}
      MERGE_SHA: ${land.output.merge_sha}
      REVERT_SHA: ${land.output.revert_sha}
      LAND_REASON: ${land.output.reason}
    run: |
      set -euo pipefail
      printf '%s|%s|%s|%s' "$LAND_STATUS" "$MERGE_SHA" "$REVERT_SHA" "$LAND_REASON" > land-env.txt
      printf '%s' "${land.output.status}|${land.output.merge_sha}|${land.output.revert_sha}|${land.output.reason}" > land-inline.txt
      if [ "$VERIFIED" != true ]; then
        outcome=rejected state=needs_decision
      elif [ "$POLICY" = ask ]; then
        outcome=completed state=awaiting_merge
      elif [ "$LAND_STATUS" = landed ]; then
        outcome=merged state=done
      else
        echo "ambiguous outcome" >&2
        exit 1
      fi
      ./tracker.sh set outcome "$outcome"
      ./tracker.sh set state "$state"
      ./tracker.sh set attempts "$ATTEMPTS"

on_exit:
  - id: cleanup
    run: |
      wt="$PWD/author-$TICKET-$RD_RUN_ID"
      if [ -e "$wt" ]; then
        git -C repo worktree remove --force "$wt"
      fi
"#;

const TRACKER: &str = r#"#!/bin/sh
set -eu
mkdir -p tracker
case "$1" in
  get) cat "tracker/$2" ;;
  set) printf '%s' "$3" > "tracker/$2" ;;
  *) exit 2 ;;
esac
"#;

/// Fails its first attempt. In `repair` mode the second one fixes the code, but
/// only when resumed with the first session and the verification failure.
const AUTHOR: &str = r#"#!/bin/sh
set -eu
wt="$1" session="$2" reason="$3"
echo "session=[$session] reason=[$reason]" >> author.log
if [ -z "$session" ]; then
  session="ses-$$"
  echo "$session" > session.id
  answer=41
else
  test "$session" = "$(cat session.id)"
  test "$reason" = wrong_answer
  if [ "$MODE" = repair ]; then answer=42; else answer=40; fi
fi
echo "echo $answer" > "$wt/answer.sh"
git -C "$wt" add answer.sh
git -C "$wt" commit -q -m "answer $answer"
printf '{"session_id":"%s","candidate":"%s"}\n' "$session" "$(git -C "$wt" rev-parse HEAD)"
"#;

fn git(sandbox: &Sandbox, args: &[&str]) -> String {
    let result = sandbox
        .command("git")
        .args(["-C", "repo"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "git {args:?}: {}",
        common::describe(&result)
    );
    String::from_utf8(result.stdout).unwrap().trim().to_string()
}

/// Runs the workflow and returns the sandbox, the original `main` and the status.
fn deliver(mode: &str) -> (Sandbox, String, Value) {
    let sandbox = Sandbox::new();
    std::fs::create_dir(sandbox.file("repo")).unwrap();
    git(&sandbox, &["init", "-q", "-b", "main"]);
    sandbox.write("repo/answer.sh", "echo 0\n");
    git(&sandbox, &["add", "answer.sh"]);
    git(&sandbox, &["commit", "-q", "-m", "initial"]);
    let base = git(&sandbox, &["rev-parse", "main"]);

    for (name, script) in [("tracker.sh", TRACKER), ("author.sh", AUTHOR)] {
        use std::os::unix::fs::PermissionsExt;
        let path = sandbox.write(name, script);
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::create_dir(sandbox.file("tracker")).unwrap();
    sandbox.write("tracker/state", "queued/auto");
    sandbox.write("deliver-ticket.yaml", WORKFLOW);

    let mode = format!("MODE={mode}");
    sandbox.json(&[
        "start",
        "deliver-ticket.yaml",
        "--run-id",
        "delivery",
        "--param",
        "TICKET=T-1",
        "--param",
        &mode,
    ]);
    let status = sandbox.status("delivery");
    (sandbox, base, status)
}

/// What both scenarios share: two attempts in one session, then no worktrees left.
fn assert_two_attempts_and_cleanup(sandbox: &Sandbox, status: &Value) {
    assert_eq!(status["status"], "succeeded", "{status}");
    assert_eq!(step_rows(status, "implement").len(), 2);
    assert_eq!(step_rows(status, "verify").len(), 2);
    assert_eq!(output(status, "author_verify", "iterations"), Some("2"));
    assert_eq!(sandbox.read("tracker/attempts"), "2");

    let session = sandbox.read("session.id");
    let session = session.trim();
    assert_eq!(
        sandbox.read("author.log"),
        format!("session=[] reason=[]\nsession=[{session}] reason=[wrong_answer]\n")
    );

    assert_eq!(step_status(status, "cleanup"), "succeeded");
    assert!(!sandbox.file("author-T-1-delivery").exists());
    assert_eq!(git(sandbox, &["worktree", "list"]).lines().count(), 1);
}

#[test]
fn deliver_ticket_scenario_a_fail_repair_land() {
    let (sandbox, base, status) = deliver("repair");

    assert_two_attempts_and_cleanup(&sandbox, &status);
    assert_eq!(output(&status, "author_verify", "exhausted"), Some("false"));
    assert_eq!(step_status(&status, "land"), "succeeded");
    assert_eq!(sandbox.read("tracker/outcome"), "merged");
    assert_eq!(sandbox.read("tracker/state"), "done");

    let head = git(&sandbox, &["rev-parse", "main"]);
    assert_ne!(head, base);
    assert_eq!(output(&status, "land", "merge_sha"), Some(head.as_str()));
    assert_eq!(git(&sandbox, &["show", "main:answer.sh"]), "echo 42");
}

#[test]
fn deliver_ticket_scenario_b_budget_exhausted_needs_decision() {
    let (sandbox, base, status) = deliver("always-bad");

    assert_two_attempts_and_cleanup(&sandbox, &status);
    assert_eq!(output(&status, "author_verify", "exhausted"), Some("true"));
    assert_eq!(step_status(&status, "land"), "skipped");
    assert_eq!(step_status(&status, "record_outcome"), "succeeded");
    assert_eq!(sandbox.read("tracker/outcome"), "rejected");
    assert_eq!(sandbox.read("tracker/state"), "needs_decision");

    // Exactly empty: neither a raw `${...}` nor `<nil>`.
    assert_eq!(sandbox.read("land-env.txt"), "|||");
    assert_eq!(sandbox.read("land-inline.txt"), "|||");

    assert_eq!(git(&sandbox, &["rev-parse", "main"]), base);
}
