# Issue #235 · QA v3 · head `542e234`

| AC | Test | Result |
|---|---|---|
| 1 No restart settings → `Any`, as the Docker API path | `translate::tests::restart_policy_default_is_any`, `restart_deploy::empty_restart_is_unset`, `restart_deploy::empty_condition_is_unset` | pass |
| 2 `condition: none` → `None` | `translate::tests::restart_policy_none_and_no_stay_none` | pass |
| 3 `minga validate` refuses `condition: sometimes`, names it | `validate::validate_rejects_unknown_restart_condition` | pass |
| 4 CHANGELOG upgrade note | `CHANGELOG.md:6` names an empty `condition` as unset | pass |

Review finding R6 re-checked:
- `restart_deploy::empty_condition_is_unset` runs the deploy round-trip with `condition: ""` and gets `Any`.
- Mutant (drop `Some("")` from the condition match) turns it red: `mutant-empty-condition.txt`.

Gates: `cargo fmt --all --check` clean · `cargo clippy -p minga-scheduler -p minga-cli --all-targets -D warnings` clean · 270 passed, 0 failed.
Branch contains `origin/main` (`d3e4545`). Workspace test left to the merge gate.
Test gap (Low, not written): no `minga validate` binary test for `condition: ""`; validate uses the same translator as deploy.
Not run: a live kill-and-restart on a node (the restart loop is unchanged). No UI, no screenshots.
