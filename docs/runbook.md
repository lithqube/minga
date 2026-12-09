# Operations runbook

Runbook for the failures that take a whole cluster or manager down: quorum loss, NATS down, a manager that will not start, and rollback. Task-level problems (a single task will not start, DNS, iptables) stay in [troubleshooting](troubleshooting.md).

Every section follows the same shape: the **signal to watch**, the **check**, and the **fix**.

The Prometheus alert rules in [ops/prometheus/minga-alert-rules.yml](../ops/prometheus/minga-alert-rules.yml) fire on these failures; each alert's `runbook_url` annotation points at the matching section here. Scrape each manager's metrics endpoint (`--metrics-bind` / `MINGA_METRICS_BIND`, e.g. `0.0.0.0:9100`, serving `/metrics`, `/healthz`, `/readyz`) as job `minga`, and the NATS monitor port as job `nats`.

## Quorum loss (no Raft leader)

Managers keep desired state in Raft. With no leader known, writes through the API answer **503** and `/readyz` fails on every manager, but reads still answer and running tasks keep running.

**Signal to watch:**

- Alert `MingaNoLeader` (`max(minga_raft_leader) == 0` for 5m).
- `/readyz` answers 503 with a Raft reason on every manager.
- `minga_raft_leader` is `0` on all scraped managers.

**Check:**

```bash
minga-ctl manager ls          # the voter set the leader should come from
minga-ctl doctor              # read-only API/Raft/bus observations
journalctl -u minga -n 200     # election errors, heartbeat timeouts, disk errors
```

Confirm the managers can reach each other on the Raft port and that the data directory is not full. A leader is lost when a majority of voters is down or partitioned: with 5 managers, losing 2 (even the leader) still leaves quorum — see the live proof in [scripts/five-manager-loss-proof.sh](../scripts/five-manager-loss-proof.sh).

**Fix:**

1. Start or restart the managers that are down (`systemctl start minga`, or the Talos container). Quorum returns as soon as a majority of voters is back and connected.
2. A manager started with `--join` never initializes a pristine store; it waits until an existing manager adds it (`minga-ctl manager add`). That is normal, not quorum loss.
3. Replace a dead voter only after quorum is back: start the new manager with `--join`, then `minga-ctl manager add <id> --raft-addr <addr>`, and `minga-ctl manager remove <old-id>` for the dead one. Never wipe a manager's data directory and re-add it to the voter set — that diverges the log.
4. If the whole cluster is lost (no majority recoverable), restore from a backup: `minga state export` for desired state, or the cold redb copy for an exact image. See [backup and restore](backup.md).

## NATS down

NATS/JetStream is the event bus: `minga-ctl` commands, task status, logs and events all go over it. Tasks keep running locally while the bus is down; control-plane operations stop.

**Signal to watch:**

- Alert `MingaNatsDown` (the `nats` scrape target is down) or `MingaBusPublishFailing` (`minga_log_chunks_dropped_total{reason=~"publish_failed|buffer_full"}` rising — nodes cannot publish).
- `/readyz` answers 503 with a bus reason; `minga-ctl` commands time out.
- `minga_bus_publish_latency_seconds` stops being recorded.

**Check:**

```bash
# Embedded sidecar (the default on managers): the nats-server child process
pgrep -a nats-server
journalctl -u minga -n 200 | jq 'select(.level == "ERROR")'

# External NATS: its monitor endpoint and cluster health
curl -s http://<nats-host>:8222/varz | jq '{jetstream: .jetstream.enabled, streams: .jetstream.stats.streams}'
nats server list   # or: nats server check
```

Verify `--nats-url` points at the right servers (a comma-separated seed list; TLS seed lists connect only to the named servers), and that client certificates have not expired.

**Fix:**

1. Restart the manager to respawn the sidecar, or restart the external NATS server/cluster. Clients reconnect on their own once the servers answer.
2. With a NATS cluster at `--nats-replicas 3`, losing one server loses no bus state: `MINGA_EVENTS` and the `KV_MINGA_STATUS` / `KV_MINGA_LEASES` buckets are replicated; log and audit streams are single-copy and best effort (edge disks are small). Check stream health after recovery: `nats stream ls`.
3. Do not delete or recreate streams by hand; the bus creates them idempotently on reconnect.

## Manager will not start

**Signal to watch:**

- Alert `MingaManagerDown` (its `minga` scrape target is down for 5m) or the process exiting at boot; systemd shows the unit `failed`.

**Check:**

```bash
systemctl status minga
journalctl -u minga -n 200
# On Talos:
talosctl logs minga-manager
```

Common causes, in the order they appear in the logs:

| Log line | Cause | Fix |
|---|---|---|
| data directory not writable / `redb` open error | `--data-dir` permissions | Fix ownership; do not delete the directory — it holds Raft state |
| Raft bind address in use | Another process on the Raft/API port | Free the port; the CLI reserves the NATS sidecar monitor port too |
| TLS flags incomplete | Only some of `--raft-tls-ca/cert/key` set (partial TLS is a hard error) | Pass all three or none |
| `--join` on a pristine store | By design it waits to be added, it does not fail | `minga-ctl manager add` from an existing manager |
| data format refused | A newer `minga` build wrote the data directory | Start the matching version, or restore from a backup (formats v2–v13 migrate to v14 on open) |

**Fix:** resolve the logged cause and start again. From another manager, run `minga-ctl doctor` to confirm the rejoining manager is seen and healthy before sending traffic.

## Service crash-looping

**Signal to watch:**

- Alert `MingaServiceCrashLooping` (`sum(increase(minga_task_restarts_total[10m])) >= 5`).
- The `ERROR` column of `minga-ctl service ps` repeats the same exit reason.

**Check:**

```bash
minga-ctl service ps <stack>.<service>
minga-ctl service inspect <stack>.<service>
minga-ctl service logs <stack>.<service>
```

Match the exit code against the table in [troubleshooting](troubleshooting.md#task-will-not-start).

**Fix:** correct the image, config or resource that made the task exit. If the loop started right after a deploy, roll the service back (next section).

## Rollback

**Service rollback** restores the spec saved before the last change made on the same machine:

```bash
minga-ctl service rollback <stack>.<service> [--yes]
```

- One revision only: a second rollback returns to the newer spec. `service rm` also saves a revision, so a removed service can be rolled back into existence.
- The revision is saved on the machine that ran the command: a deploy from CI cannot be rolled back from a laptop. Redeploy the previous Compose file instead.

**Upgrade rollback.** Before an upgrade, `minga-ctl upgrade preflight --to <version>` is read-only and includes a rollback plan (Raft membership/quorum, apply-rule level, NATS). Follow that plan to go back; the NATS upgrade path is proven in [scripts/nats-upgrade-proof.sh](../scripts/nats-upgrade-proof.sh).

**Cluster-state rollback.** Take `minga state export` before risky changes — it is a desired-state backup without downtime (see [backup and restore](backup.md)). To undo an import: a refused write answers **409** naming every object already written; import the earlier export again with `--overwrite` to restore replaced objects. Revoked NATS user keys stay revoked either way.
