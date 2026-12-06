# Issue #235 QA v1

Head under test: `c46dc45` plus the QA tests in this commit.

| AC | Proof |
|---|---|
| 1. No restart settings → `Any` | `translate::tests::restart_policy_default_is_any` (no `restart_policy`, and one with `delay` only) |
| 2. `condition: none` → `None` | `translate::tests::restart_policy_none_and_no_stay_none` (also `restart: "no"`) |
| 3. `minga validate` refuses `condition: sometimes`, names it | `tests/validate.rs::validate_rejects_unknown_restart_condition` runs the `minga` binary; also `validate_rejects_unknown_legacy_restart`. Mutation (unknown → `None`) turned both red; restored. |
| 4. CHANGELOG upgrade note | `CHANGELOG.md:6` `[Unreleased]` "Breaking, upgrade note" entry (`changelog.txt`) |

Edge cases: `validate_accepts_known_restart_values` keeps `no` (unquoted), `"no"`, `always`, `unless-stopped`, `on-failure`, `on-failure:3`, and conditions `none`/`on-failure`/`any` accepted.

Gates: `cargo fmt --all --check` clean · `cargo clippy -p minga-scheduler -p minga-cli --all-targets -D warnings` clean · `cargo test -p minga-scheduler` + `-p minga-cli`: 266 passed, 0 failed.

Not run: a live kill-and-restart on a node (the scheduler restart loop for `Any` is unchanged code; only translation changed). Workspace-wide test is left to the merge gate.

Local tests: `CARGO_INCREMENTAL=0 cargo test -p minga-scheduler restart && CARGO_INCREMENTAL=0 cargo test -p minga-cli --test validate`
