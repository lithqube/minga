# QA v1 · issue #294 · branch issue-294-egress-stream-timeout

Command: `cargo test -p minga-egress` (97 passed, 0 failed) · `cargo clippy -p minga-egress --all-targets -- -D warnings` clean · `cargo fmt --all --check` clean.

| AC | Test | Result |
|---|---|---|
| 1 Stream outlives the timeout | `a_live_stream_outlasts_the_upstream_timeout` (6 chunks over 600 ms, 200 ms timeout) | pass · fails on the old `.timeout()` |
| 2 Slow whole answer relayed, charged from usage | `a_slow_whole_answer_is_relayed_and_charged_from_provider_usage` (400 ms answer, 200 ms timeout, used = 7) | pass · fails on the old `.timeout()` |
| 3 Silent stream ends at idle timeout | `a_silent_stream_still_ends_at_the_idle_timeout` | pass |
| 4 Unreachable upstream fails within connect timeout | `an_unreachable_upstream_fails_within_the_connect_timeout` (added by QA, 502 within 5 s) | pass |

Red check: swapping `.connect_timeout` back to `.timeout` fails AC1 and AC2, as expected.
Scaled times stand in for 90 s / 70 s: the client behaviour is the same at any duration.

Test gaps (not written): no test of the 10-minute `UPSTREAM_READ_TIMEOUT` for an upstream that hangs before its first byte (Medium; covered by Risk in the PR); no test through the `route_client` path (shares the same builder).
