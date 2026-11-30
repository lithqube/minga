# issue-262 QA v1

Tested head `5b9f251` (Builder) plus the QA test commit.

| AC | Test | Result |
|---|---|---|
| AC1 local name < 50 ms while upstream times out | `a_local_name_answers_while_capped_upstream_queries_wait` | pass, 10/10 repeats |
| AC2 upstream queries capped | same test, asserts exactly 256 reach the upstream | pass; mutant cap+100 goes red (296 != 256), `mutation-cap.log` |
| AC3 recv error logged, loop keeps serving | `a_udp_receive_error_keeps_the_listener_serving` (added by QA) | pass; mutant `continue` -> `return` goes red, `mutation-recv-error.log` |

Commands: `cargo test -p minga-net` (88 + 6 + 1 pass), `cargo clippy -p minga-net --all-targets -- -D warnings` clean, `cargo fmt --all` clean.

Test gaps (not written):
- Medium: AC3 "logged" is not asserted (no tracing capture in dev-deps); the `warn!` is read from code.
- Low: a persistent recv error logs one `warn!` every 50 ms.
