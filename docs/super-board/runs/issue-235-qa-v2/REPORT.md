# Issue #235 · QA v2 · head `ef286d1`

| AC | Test | Result |
|---|---|---|
| 1 No restart settings → `Any`, as the Docker API path | `translate::tests::restart_policy_default_is_any`, `restart_deploy::empty_restart_is_unset`, `restart_policy_block_decides_over_restart` | pass |
| 2 `condition: none` → `None` | `translate::tests::restart_policy_none_and_no_stay_none` | pass |
| 3 `minga validate` refuses `condition: sometimes`, names it | `validate::validate_rejects_unknown_restart_condition`, `validate_rejects_unknown_legacy_restart` | pass |
| 4 CHANGELOG upgrade note | `CHANGELOG.md:6` | pass |

Rebuild findings R1 to R5 re-checked:
- R1 `restart_deploy::zero_attempts_mean_unlimited_and_deploy` runs the deploy round-trip check. Mutant (drop the `max_attempts > 0` filter) turns it red: `mutant-zero-attempts.txt`.
- R2 R3 covered by `empty_restart_is_unset` and `restart_policy_unknown_value_is_refused` (case with `restart_policy` block).
- R4 R5 named in the CHANGELOG entry.

Gates: `cargo fmt --all --check` clean · `cargo clippy -p minga-scheduler -p minga-cli --all-targets -D warnings` clean · 269 passed, 0 failed.
Only `minga-scheduler` and `minga-cli` call `translate_project`; workspace test left to the merge gate.
Not run: a live kill-and-restart on a node (the restart loop is unchanged). No UI, no screenshots.
