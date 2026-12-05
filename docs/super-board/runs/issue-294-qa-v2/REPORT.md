# QA v2 · issue #294 · head `109dcce`

`7680f20` changed only docs since v1 (`30f922e`). v2 adds one test for reviewer finding R2.

`cargo test -p minga-egress`: 98 passed, 0 failed. `clippy -p minga-egress --all-targets -D warnings` and `fmt --all --check` clean.

| AC | At the written duration, default config (temporary probe, not committed) | Scaled test in the suite |
|---|---|---|
| 1 | 18 chunks 5 s apart arrived whole after 90.0 s | `a_live_stream_outlasts_the_upstream_timeout` |
| 2 | 200 after 70.0 s, budget used = 7 (provider usage) | `a_slow_whole_answer_is_relayed_and_charged_from_provider_usage` |
| 3 | silent stream ended in an error after 60.0 s | `a_silent_stream_still_ends_at_the_idle_timeout` |
| 4 | unreachable upstream: 502 after 60.0 s | `an_unreachable_upstream_fails_within_the_connect_timeout` |

| Mutant | Failing tests |
|---|---|
| `.timeout()` instead of `.connect_timeout()` | AC1, AC2, ten-minute hold |
| no `.connect_timeout()` | AC4 |
| no `.read_timeout()` | ten-minute hold |
| `UPSTREAM_READ_TIMEOUT` = 60 s | ten-minute hold |

R2: `an_upstream_that_never_answers_is_held_for_ten_minutes` passed 20 of 20 repeat runs.

R1 docs against the code: connect 60 s, headers 10 min, 10 min silence for whole and error bodies, 60 s idle for streams, no total deadline. They match `upstream_client_builder`, the buffered branch and the relay loop; the headers limit is now tested.

Test gaps (not written): no test of the 10-minute silence inside a response body; no test through `route_client` (same builder).
