# QA v1 · #247 · PR #349

Head under test: `decf406` (builder `9d73e1b` + 2 QA test commits). No UI: no screenshots.

## Results

| AC | Proof | Result |
|---|---|---|
| A test flushes the minga chains and the next pass restores them | `restore_task_firewall_reinstalls_rules_after_a_flush`: deletes the test's bridge, subnet and source-guard rules, one `restore_task_firewall`, all six rules back | pass |
| After a flush, task egress works again within one pass | `restore_task_firewall_brings_back_egress_and_isolation` (new): egress to a NAT-only external host works, fails after the flush, works after one restore | pass |
| After a flush, network isolation is back within one pass | same test: after one restore a task on network A cannot reach a task on network B | pass |

## Runs (Linux, root, `MINGA_REQUIRE_NETNS=1`)

- Overlay network paths, `decf406`: https://github.com/lithqube/minga/actions/runs/47580230021/job/145864399188 (6 passed)
- fmt, clippy, workspace tests, `decf406`: https://github.com/lithqube/minga/actions/runs/47580230021/job/145864367882 (pass after one re-run; first try failed in `minga-bus` `nats_cluster` with `503 no responders`, a crate this PR does not touch)
- Overlay network paths, `f2feb98`: https://github.com/lithqube/minga/actions/runs/47579425859/job/145860219431. Failed: the builder test's `MINGA_` matcher deleted another test's POSTROUTING jump (`Bad rule`). Fixed in `decf406` by matching only that test's own bridge, subnet and veth.
- macOS host: `cargo test -p minga-node` passes (Linux-only code is not compiled there).

## Test gaps (not written)

Medium:
- `Supervisor::sync_networks` (pick networks with a task on this node, `subnet_for`) has no test; AC1 is proven at `restore_task_firewall`, not through a supervisor tick.
- `restore_task_source_rules` returns on the first bad state file or failed guard install, so no bridge is restored that pass (witness: one state file with `veths.len() != ips.len()`).
- The probe checks only `POSTROUTING -s <subnet> -j MINGA_MASQUERADE` and `FORWARD -i <br> -j ACCEPT`; flushing only `MINGA_MASQUERADE` or the isolation rules is not detected.
- Not restored: nft required-egress tables, fail-closed chains, published-port DNAT, WireGuard mesh rules (for example after `nft flush ruleset`).

Local tests: sudo -E env "PATH=$PATH" MINGA_REQUIRE_NETNS=1 cargo test -p minga-node --test netns -- restore_task_firewall --nocapture
