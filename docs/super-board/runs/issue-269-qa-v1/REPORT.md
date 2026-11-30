# QA #269 v1 · head 4bbc962

Local tests: `cargo test -p minga-node` (192 lib + 17 other, all pass) · `cargo fmt --all --check` · `cargo clippy -p minga-node --all-targets -- -D warnings`

| AC | Test (crates/minga-node/src/supervisor.rs) | Result |
|---|---|---|
| 1 retried after 2/4/8 s, cap 5 min | `start_backoff_doubles_from_two_seconds_and_caps_at_five_minutes`, `failed_start_backs_off_and_a_success_resets_it` | pass |
| 2 crashed task restarts while another backs off | `crashed_task_restarts_while_a_failed_start_backs_off` | pass (MockRuntime) |
| 3 success resets backoff | `failed_start_backs_off_and_a_success_resets_it` | pass |

Mutation check (mutations.log): skip set ignores start backoff → AC2 test red; success skips reset → AC3 test red; cap removed → AC1 test red. Source restored, never committed.

Test gaps (not written):
- Medium: AC2 proven with a start that fails at once. A real pull that times out still holds the loop for up to PULL_TIMEOUT (300 s) per attempt, and the backoff is measured from the failure. Owned by #275 (containerd call timeouts).
- Low: agent-start failure path (`WorkloadKind::Agent`) shares `back_off_start` but has no own test.

Screenshots: n/a. Daemon code with no UI, evidence is test logs.
