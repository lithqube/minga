# QA #293 · v1 · head 8b9b07c

Local tests: `cargo test -p minga-scheduler`

| AC | Test | Result |
|---|---|---|
| 1 host port 8080, slots on different nodes | `reconcile::tests::a_kept_replica_leaves_its_host_port_node_to_no_second_replica` | ok |
| 2 two 3-CPU replicas, 4-CPU node | `reconcile::tests::a_kept_replica_leaves_no_room_for_a_second_on_a_full_node` | ok |
| 3 single replica stays on its node | `reconcile::tests::reassigned_task_stays_on_replacement_when_old_node_returns` | ok |
| 4 second pass, no moves | second `pass` in AC1 and AC2 tests | ok |
| QA gap: state already stacked by the old bug converges | `reconcile::tests::two_replicas_already_stacked_on_one_host_port_node_spread_in_one_pass` | ok |

Mutants (not committed): dropping `fits` from `claim` fails AC2 (`mutant-no-fits.log`); dropping `host_ports_free` fails AC1 and the QA test (`mutant-no-host-ports.log`).
Verify: `cargo fmt --all --check`, `cargo clippy -p minga-scheduler --all-targets -D warnings`, `cargo test -p minga-scheduler` (`verify.log`).
