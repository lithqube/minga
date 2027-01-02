# Release notes: v1.3.0 (candidate v1.3.0-rc.6)

The authoritative change list is the [changelog](../CHANGELOG.md); this page
records what 1.3.0 contains, what was checked, what was not, and how to
upgrade from 1.2.0. The release workflow checks that the tag matches
`[workspace.package] version` in `Cargo.toml`, so the candidate is tagged
`v1.3.0-rc.6` and the final release `v1.3.0`, each after the version is bumped.
The earlier candidates `v1.3.0-rc.3` and `v1.3.0-rc.4` published an image but no
archives (#383, #415). `v1.3.0-rc.5` published everything, but its workers do
not start (#419).

**This is a release candidate.** It exists so the checks that need real
machines can run against one exact build. Those checks are listed under
[Not yet verified](#not-yet-verified); 1.3.0 is not released until they pass.

## What is in it

1.3.0 changes how a cluster is built, not just what it does. Raft moves to the
managers alone, nodes talk over a WireGuard overlay, tenants are isolated from
each other, and agents get an egress and usage plane. Pull requests are the
numbers in the list; the changelog has the detail and the upgrade steps.

| Area | Change | PRs |
| --- | --- | --- |
| Raft | Only managers vote. Workers get assignments, leases and task status over JetStream with identity-scoped mTLS and no longer open a Raft store. Managers join and leave at runtime; `minga api` is folded into `minga manager --api-bind` | #70 to #76 |
| Overlay | Unique per-network subnets allocated by the leader from `--overlay-supernet`; kernel WireGuard between nodes with `/32` routes and network isolation; NAT-isolated workers relay through a manager; routing-mesh ingress publishing | #68, #79 to #84, #86, #100, #104 |
| NATS | nats-server 2.15.3 is bundled; 2.14 and 2.15 are supported and tested; the 2.10.22 store upgrade is proven; the per-stream consumer cap of 2.15 is lifted | #87 to #90 |
| Tenants | Tenants are first-class: ownership on every resource, tenant in the API client certificate, signed node enrollment, tenant-first bus subjects and keys, per-tenant quotas, audit, assignment buckets and NATS signing keys | #92 to #99 |
| Tenant hardening | Names unique per tenant; a deleted tenant's bus data is deleted; one tenant cannot list another's keys, exhaust its consumers, stall managers with a duplicate WireGuard key, take its subnets or ports, or read its metrics; required-egress tasks get no recursive DNS | #119, #147, #149, #152, #158, #167 to #171, #174 to #177, #182 |
| Agents | WASM sandbox hardened with epoch timeouts, memory caps and a shared module cache; explicit capability grants; egress proxy with routes, budgets, redirects and private destinations refused, and usage events | #101 to #103, #105, #106, #108 |
| Operations | `minga-ctl` gains `manager`, `node`, `network`, `config`, `task`, `info`, `doctor` and `upgrade preflight`; `minga mcp serve` gives agents tenant-scoped reads; changes proposed by an agent need approval by a distinct deployer or admin identity | #112, #114 |
| Compose | `ports` host IPs deploy and publish on that IPv4 node address only; an IPv6 host IP other than `::` is refused (#162, #397); `deploy.labels` are rejected instead of silently dropped; `read_only`, `tmpfs`, `cap_drop`, `no-new-privileges` and process limits reach the container, and settings that loosen isolation are refused (#400); a container is stopped with its image's stop signal (#398); a task keeps its MAC address across restarts (#399); Compose keys that used to load and then be silently ignored are now refused by `minga validate`, each naming the key: `working_dir`, `hostname`, `logging`, `healthcheck.start_interval`, `deploy.endpoint_mode`, `deploy.placement.preferences`, `deploy.placement.max_replicas_per_node`, `deploy.resources.reservations.cpus` and `deploy.resources.reservations.memory` (`deploy.resources.reservations.devices` still requests GPUs) (#273) | #155, #159, #162, #273, #407 to #410 |
| Build and CI | The nats-server checksum is verified in CI, the release build no longer caches Rust artifacts, one shared NATS version pin | #156, #166, #172 |

## Upgrade notes

Upgrading a 1.2.0 cluster is **one coordinated window**, and **1.2.0 cannot
report which of its nodes are Raft voters**. Nothing you can read from a
running 1.2.0 cluster, the node list included, proves it. So the default is
to export the state and import it into a fresh cluster, and a single host may
convert in place only on the evidence described under [Order](#order). The
1.3.0 tools that report the voter set cannot read a 1.2.0 API:
`minga-ctl upgrade preflight --to v1.3.0` is read-only and reports the Raft
membership and quorum, backups, NATS, tenants and a rollback plan, and it
fails closed when it cannot check something. Its diagnostics endpoints are new
in 1.3.0, so run it against an upgraded manager, not a 1.2.0 one.

**State migrates in place, one way.** 1.2.0 state is format 2; 1.3.0 is format
17. Opening a store migrates state and Raft logs from v2 through v16, and a
binary of an older format refuses a store of a newer one. Nodes of different
formats refuse each other's Raft messages, so every node must change together.
Take the backup in [docs/backup.md](backup.md) first, including the Raft data
and JetStream directories while stopped, because a migrated store cannot be
converted back: [rolling back](#rolling-back-to-120) starts from that copy.

**From 1.3.0-rc.3** (format 16) the same rules apply: back up, stop every node,
replace the binary on all of them, then start them. Running tasks are not
replaced, and the apply-rules level stays 2. To go back to rc.3, stop every
node, put the rc.3 binary back and restore the data directory from the cold
copy; changes made since the copy are lost. rc.3 can neither open a v17 store
nor import a v17 export.

**From 1.3.0-rc.4 or rc.5** the state format does not change.

### Before you start

- **Manager certificates.** The Raft server accepts a peer only if its
  certificate has a SAN `minga-manager-<id>`, and the client pins the exact
  SAN of the manager it dials. Reissue any manager certificate that lacks it
  with `minga tls issue-node --role manager`.
- **NATS route certificates.** Sidecar routes accept a peer only with the SAN
  `minga-nats-route`. Reissue every `--nats-cluster-cert` from the route CA
  with `minga tls issue-node --role manager`; a manager refuses to start with
  one that lacks it. The route CA must be separate from the client CA.
- **Refused at start.** A manager no longer starts on a non-loopback API bind
  (the default is `0.0.0.0:2375`) without `--api-token` or API client TLS, on
  an empty token, or on plaintext Raft off loopback. These used to log a
  warning.
- **Overlay supernet.** A network's subnet must lie inside `--overlay-supernet`,
  outside the node mesh `10.200.0.0/16`, and be no longer than `/28`. Widen
  the supernet on every node to cover any Compose `ipam` subnet you use, or
  recreate those networks.
- **WireGuard.** Multi-node managers need a reachable `--wg-endpoint`. No two
  nodes may share a WireGuard key. A relay decrypts and re-encrypts traffic
  and can read container payloads.
- **Ports.** Short-syntax Compose ports now publish on every node of the
  service's tenant. Use
  `mode: host` to keep a port on the node that runs the task. Conflicting
  ingress ports return 409.
- **Host kernel.** The task source-address guard uses the iptables `physdev` match (`xt_physdev`, and `nft_compat` on `iptables-nft`), which 1.2.0 did not. A node on `--runtime containerd` checks every match it needs at start and exits naming the missing module. See [host requirements](networking.md#host-requirements).
- **Data volume.** The NATS sidecar's JetStream file store cap rose from 1 GB
  to 8 GB, not preallocated. It shares the data volume with Raft and
  containerd, so size it for that.
- **Agents.** `--agent-dir-root` now grants only `<DIR>/<tenant-id>/` to the
  node's tenant, so directory grants directly under a root must move into the
  tenant's subdirectory. The worker egress proxy is opt-in: it needs
  `--egress-bind`.
- **Building from source.** The minimum Rust version is 1.97.

### Order

**First check the voter set.** In 1.2.0 every node is a Raft voter, and nodes
of different formats refuse each other's messages. The membership change that
removes the worker voters is a Raft write, so it needs a majority of the
1.2.0 voter set, and during step 1 the upgraded managers may be the only
voters that can answer. Upgrading the workers first does not help: an
upgraded worker no longer votes. This candidate has not shown that the
conversion commits when the managers are a minority of the voters, so treat
that shape as unsupported.

**1.2.0 cannot tell you its voter set.** Its API reports leader status and
node counts from the node registry, which is not the Raft membership: nodes
can be registered through the API without being voters, and Raft initializes
its voter set from each node's ID and `--peer` list when the store is created,
so current flags do not prove it for a store that already exists. In 1.2.0
every `minga manager`, `minga worker` and `minga api` process that opened a
store is a voter, and `minga api` is retired in 1.3.0, so it never counts
toward the managers. Counting `docker node ls` rows plus your `minga api`
processes gives an estimate that can be wrong in either direction.

**Fail closed.** For every cluster with more than one node, including one
where your count shows a manager majority, use
[the export and import path](#when-the-managers-are-not-a-majority). Nothing
in 1.2.0 shows which nodes are voters, and nothing here shows that converting
in place works for any shape but the one proof above.

**A single host** (one `minga manager`, no workers, no `minga api` process)
is the one case you may convert in place, and only on this evidence, not on
the flags it was started with: 1.2.0 uses `--peer` only when a store is first
created, so a store started once with peers may still list them as voters.
Take the cold copy, upgrade the manager, and require that it **becomes leader
on its own and accepts a Raft write** (deploy a test service). A node cannot
become leader without a majority of its persisted voters, so that outcome
shows the voter set is only that manager. If it does not become leader, stop,
and restore the copy as described below. `minga migrate-v1` without `--apply`
and `upgrade preflight` run only against an upgraded manager, as a second
check; they cannot replace this one.

**What the in-place conversion does.** The live proof ran it, and a single
host above may run it; it is the only in-place path this candidate offers:

1. Upgrade the managers first, then, on the leader, change membership once to
   the manager set, removing worker voters. `minga migrate-v1` previews that
   voter set before applying it.
2. Upgrade the workers. They ignore an old `raft_log.redb` or `state.redb` in
   `--data-dir`, log once that it can be deleted, and never open it. They join
   as NATS clients.
3. `minga api` exits with a message pointing to `minga manager --api-bind`.
   It is not kept as an alias. A systemd unit that still runs it fails on every
   start and restarts in a loop, so disable it:
   `systemctl disable --now <unit>`. Find it with `systemctl list-units 'minga*'`
   (it shows `activating (auto-restart)` and its log says `minga api` was folded
   into the manager), or with
   `grep -l -e "minga api" -e "MINGA_ROLE=api" /etc/systemd/system/*.service /etc/minga/*.env`,
   since the shipped unit takes its role from `MINGA_ROLE`.

**Binaries-only upgraders must replace the systemd unit.** A 1.2.0 unit
keeps the old `ExecStart` path and flags, and a 1.3.0 binary at a different
path (or given the old `--bind`) refuses to start, so the unit fails on
every start. `install.sh --with-systemd` now writes the unit with
`ExecStart` pointing at the binary it installed, so after updating only the
binaries rerun `install.sh --with-systemd` (or copy `minga.service` from the
new archive and point `ExecStart` at your binary), then:

```bash
sudo systemctl daemon-reload
sudo systemctl restart minga
```

**Adding a manager afterwards** is safe once the upgraded manager has started
once on 1.3.0 (`v1.3.0-rc.3` or later) and purged its old log. After that first
start it snapshots its state and purges every Raft log entry an earlier build
wrote. A manager added later installs the snapshot, so it holds the same state
instead of replaying old entries under 1.3.0's refusals
([#242](https://github.com/lithqube/minga/issues/242)).

- The purge runs in the background, usually for a few seconds. The manager
  starts and serves its API meanwhile.
- Until the leader has purged, adding a manager is refused: `minga-ctl manager
  add` exits 2 with `API error 503: cannot add a manager yet`. Run it again once
  the leader logs `purged the Raft log an older build wrote`.
- If the leader logs `cannot purge the Raft log an older build wrote`, the
  purge has stopped and that message never comes: fix the error it names, then
  restart the leader's manager, which tries again.
- Each manager purges its own log and refuses only for itself, and a build
  before this one never refuses. Start every existing manager once on this build
  before adding another, or before restarting one on an empty data directory.
- A manager that was removed, or that the leader cannot reach, may log
  `still purging the Raft log an older build wrote` indefinitely. It adds
  nobody while that lasts. Check its Raft address and certificate, or stop it if
  it was removed.
- A manager added after an upgrade on `v1.3.0-rc.1` or `rc.2` may already
  differ: remove it (`minga-ctl manager rm ID`), stop it, delete its
  `raft_log.redb` and `state.redb`, start it with `--join` and add it again
  (`minga-ctl manager add ID --raft-addr ADDR`).
- Do not roll a manager back to `v1.3.0-rc.2` or earlier once it has purged.
  Those builds cannot send a snapshot
  ([#234](https://github.com/lithqube/minga/issues/234)), so adding a manager
  there, or one falling far behind, can stop the leader. This follows from the
  code and has not been run.

A 1.2.0 cluster went through this in a live proof with a service and a running
container intact, and the upgraded worker adopted the same task. The proof
converted the voters `{1, 2, 99}` to `{1}` with one manager upgraded; the
record does not explain how that reached a majority, so do not rely on it for
a different shape. See [supported topologies](topologies.md) for what it did
and did not cover.

#### Rolling back to 1.2.0

An older binary refuses a migrated store, and an upgraded node refuses 1.2.0
messages, so a half-upgraded cluster does not recover by restarting it with
the old binary. The way back is the copy you took first
([backup.md](backup.md#cold-copy-the-alternative)). 1.3.0 also changes things
that 1.2.0 never changes back: the streams of the NATS cluster it connects to,
and the firewall of each node that runs containers. Follow these steps after
an in-place conversion and after a fresh 1.3.0 cluster.

1. **Stop 1.3.0 on every node.** Disable its units too
   (`systemctl disable --now <unit>`), so the reboot in step 6 does not start
   it again. Then stop the task containers, and continue only when `tasks ls`
   shows nothing `RUNNING`:
   ```bash
   sudo ctr -n minga tasks ls
   sudo ctr -n minga tasks kill <id>   # each RUNNING task; add --signal SIGKILL if it stays
   ```

2. **Put back the 1.2.0 files** on each node: the `minga` and `nats-server`
   binaries, unit files, `/etc/minga`, and the certificates and flags they
   had. Keep the old certificates until the upgrade has succeeded; issue the
   new ones beside them, not over them. Do not start anything yet.

3. **Restore the data.**
   - **Converted in place:** on each node, move the migrated data directory
     aside and unpack the cold copy. The bundled sidecar's JetStream store is
     in it (`<data-dir>/nats`). Do not unpack over the migrated directory,
     which would keep files that 1.3.0 added. The paths are examples; if the
     directory is a mount point, move its contents aside instead.
     ```bash
     sudo mv /var/lib/minga /var/lib/minga-1.3-failed
     sudo tar -xpf /root/minga-1.2.0-data.tar -C /
     ```
     Volumes under the data directory go back to the copy. What 1.3.0
     containers wrote to them stays in the directory you moved aside.
   - **Fresh 1.3.0 cluster** (export and import): 1.3.0 never opened the old
     data directories, so leave them and their `nats` store as they are.

   On both, a writable bind mount keeps its host path, so 1.3.0 containers
   wrote to it. Move each source aside and restore it from your copy.

4. **External NATS only** (`--nats-url`): put the 1.2.0 subjects back. Do this
   with every 1.3.0 manager stopped, because a starting 1.3.0 manager moves
   them again. A bundled sidecar needs nothing here. Connect as an identity
   that may update streams, with the `nats` CLI (the release archive does not
   include it), and keep this order: while `MINGA_EVENTS` has the
   1.3.0 subjects, the other two edits fail with
   `subjects overlap with an existing stream (10065)`.
   ```bash
   export NATS_URL=tls://nats.internal:4222   # yours, with NATS_CA and NATS_CERT/NATS_KEY or NATS_CREDS
   nats stream edit MINGA_EVENTS --subjects 'minga.node.>' --subjects 'minga.task.>' --subjects 'minga.egress.>' -f
   nats stream edit MINGA_LOGS --subjects 'minga.log.>' -f
   nats stream edit MINGA_COMMANDS --subjects 'minga.ctl.node.>' -f
   ```
   Without these edits, 1.2.0 events and logs match no stream, and its node
   commands are stored in `MINGA_EVENTS` instead of the command queue.

   - If a tenant named `log`, `node`, `task` or `egress` was created under
     1.3.0, its `MINGA_LOGS_<id>`, `MINGA_AUDIT_<id>` and `MINGA_USAGE_<id>`
     streams overlap these subjects and an edit fails with the same error.
     Save what you need from them, then remove them with `nats stream rm`.
   - If you changed the NATS server's users or permissions for 1.3.0, restore
     the 1.2.0 configuration.
   - The other things 1.3.0 added can stay: the per-tenant streams and
     buckets, and the 30 s maximum age on `KV_MINGA_LEASES`, which is longer
     than the 15 s lease of 1.2.0.

5. **Delete the 1.3.0 firewall rules** on every node that ran 1.3.0. 1.3.0
   leaves its `MINGA_*` chains (among them `MINGA_TASK_FAIL_CLOSED_IN` and
   `_OUT`, which hold `DROP` rules while a node starts or repairs its task
   filters), rules for `minga-wg0`, and `minga_*` nftables tables. 1.2.0
   creates none of them and removes none. Run this with the iptables backend the node used (`iptables -V`; see
   [host requirements](networking.md#host-requirements)):
   ```bash
   sudo bash <<'EOF'
   for t in filter nat mangle; do
     # first the rules in built-in chains that jump to 1.3.0 chains or name its interface
     iptables -w 5 -t "$t" -S |
       grep -E '^-A (PREROUTING|INPUT|FORWARD|OUTPUT|POSTROUTING) .*(-j MINGA_| minga-wg0 )' |
       sed 's/^-A/-D/' |
       while read -r rule; do iptables -w 5 -t "$t" $rule; done
     # then the chains: flush all before deleting, because some jump to others
     chains=$(iptables -w 5 -t "$t" -S | awk '$1 == "-N" && $2 ~ /^MINGA_/ { print $2 }')
     for c in $chains; do iptables -w 5 -t "$t" -F "$c"; done
     for c in $chains; do iptables -w 5 -t "$t" -X "$c"; done
   done
   if command -v nft >/dev/null; then
     nft list tables |
       awk '$3 ~ /^minga_(egr_|egress_listener$)/ { print $2, $3 }' |
       while read -r family table; do nft delete table "$family" "$table"; done
   fi
   EOF
   ```
   Then check. Both commands must print nothing:
   ```bash
   sudo iptables-save | grep -E 'MINGA_|minga-wg0'
   sudo nft list tables | grep minga_
   ```
   If the host saves firewall rules and loads them at boot (for example with
   `netfilter-persistent`), remove the lines that contain `MINGA_` or `minga`
   from the saved rules, or the reboot brings them back.

6. **Reboot every node, then start 1.2.0**, managers first
   (`systemctl enable --now <unit>`). Do not skip the reboot: it clears what
   step 5 leaves, such as published-port `DNAT` rules, bridges and their
   addresses, task network namespaces and the `minga-wg0` interface. Wait for
   a leader, deploy a test service, and check that its task reaches `Running`,
   that traffic to it and from it passes, that the state is what it was when
   the copy was taken, and that `sudo iptables -S` names no `MINGA_` chain.

**What has been tested.** Steps 1, 2, 3, 5 and 6 ran in full after a fresh 1.3.0
cluster, on three managers and on a single host
([release gates](#release-gates-268)). Not run:

- restoring a directory that was **converted in place** (step 3);
- step 4 as part of a whole rollback: the gates gave 1.3.0 its own NATS. Its
  commands ran alone against a nats-server 2.15.3, on streams that a source
  build of 1.2.0 had created and a source build of `main` at `54ff2fb` had
  migrated, both with the mock runtime; after them 1.2.0 deployed a service and
  published its task status and logs;
- deleting `minga_*` nftables tables (step 5): the test nodes had none.

Rehearse the procedure before the window, on a disposable copy of the cluster,
and do not start the window without the copy.

#### When the managers are not a majority

Do not try to convert in place. Export the desired state from the running
1.2.0 cluster with `minga state export`, build a fresh 1.3.0 cluster, and
restore with `minga state import`, which accepts snapshots from format v2
upward. The export carries services, networks, volumes and secret and config
names, not secret values, volume data or TLS material: copy those as
[backup.md](backup.md) describes. This path ran on a
three-manager test cluster ([release gates](#release-gates-268)), not yet on a
production one.

#### Upgrading a v1.2.0 single-host layout (manager + api + `--peer`)

The v1.2.0 quick-start runs `minga manager` and `minga api` as separate
processes, both started with `--peer`. That adds `minga api` as a Raft voter
and leaves `--peer` flags in systemd units or start scripts. This section
gives numbered steps for that layout. It is the export and import path on one
host, not the in-place path: 1.3.0 starts on a new data directory with no
Raft state and never opens the old ones, so the old voter set does not matter
and minga's own state in the old directories stays untouched for rollback. A
writable bind mount keeps its host path, so 1.3.0 containers write to it even
when it lies inside an old directory; step 3 covers it. The paths below
are the quick-start ones (`/var/lib/minga` for the manager,
`/var/lib/minga-api` for `minga api`); use yours. These steps ran on one
test host ([release gates](#release-gates-268)), not yet on a production one.

Before you start: read [Before you start](#before-you-start) above. Certificate
and NATS reissuance applies here too. Run the steps as root. Workloads are
down from step 2 until step 8.

**Steps:**

1. **Export desired state from the running 1.2.0 cluster.**
   ```bash
   export MINGA_API_TOKEN=...   # if the API requires a token
   minga state export -o /root/minga-state.json --api-url http://127.0.0.1:2375
   ```
   The file holds service specs including environment values; store it
   encrypted and keep its mode 0600. See [backup.md](backup.md) for what the
   export does and does not cover. Make no changes after the export.

2. **Stop both processes and the task containers.**
   Stop `minga api` and `minga manager`, and disable their units
   (`systemctl disable --now <unit>`) so neither comes back on a reboot.
   Containers keep running without them and can still write to volumes, so
   stop those too:
   ```bash
   sudo ctr -n minga tasks ls
   sudo ctr -n minga tasks kill <id>   # each RUNNING task; add --signal SIGKILL if it stays
   ```
   Continue only when `tasks ls` shows nothing `RUNNING`.

3. **Take a cold copy while everything is stopped.**
   ```bash
   sudo tar -cpf /root/minga-1.2.0-data.tar /var/lib/minga /var/lib/minga-api
   ```
   Add the secret store, TLS files, `/etc/minga`, unit files and the source of
   every writable bind mount in your services if they live elsewhere
   ([backup.md](backup.md)). Also keep copies of the 1.2.0 `minga`
   and `nats-server` binaries and the unit files: `install.sh` replaces the
   binaries, and `--with-systemd` the shipped unit.

4. **Create the new data directory.**
   It starts with no `raft_log.redb`, `state.redb` or `nats/`. Copy in only
   what the export does not carry:
   ```bash
   sudo mkdir -m 0700 /var/lib/minga-1.3
   sudo cp -a /var/lib/minga/secrets /var/lib/minga/volumes /var/lib/minga-1.3/
   ```
   Skip a directory that does not exist. If 1.2.0 ran with another
   `--secret-store`, copy that directory to `/var/lib/minga-1.3/secrets`
   instead of `/var/lib/minga/secrets`. If you run agents, copy `modules` too
   and pass `--module-dir`.

5. **Install the 1.3.0 binary.**
   Leave the `minga api` unit disabled: under 1.3.0 it restarts in a loop.
   Remove `--peer` from the `minga manager` unit or start script; in 1.3.0 the
   API is served by `minga manager --api-bind`.

6. **Start the manager on the new directory, without `--peer`.**
   The import and the checks after it need an API token. If 1.2.0 had none,
   `export MINGA_API_TOKEN=...` now.
   ```bash
   sudo MINGA_API_TOKEN="$MINGA_API_TOKEN" minga manager \
     --node-id <YOUR_NODE_ID> \
     --bind 127.0.0.1:50051 \
     --api-bind 127.0.0.1:2375 \
     --data-dir /var/lib/minga-1.3 \
     --secret-store /var/lib/minga-1.3/secrets \
     --runtime containerd
   ```
   A single-host manager does not need `--wg-endpoint`. Add
   `--overlay-supernet` if your networks need it. From now on, give
   `minga secret put` the new `--secret-store` too.

   With systemd, use the unit instead of the command above. In the shipped
   unit, edit `--data-dir` in `ExecStart` and pass the other flags in
   `MINGA_EXTRA_ARGS`. A token exported in your shell does not reach the
   service: set `MINGA_API_TOKEN` in `/etc/minga/minga.env` (or your unit's
   environment) and export the same value in your shell for steps 7 to 9.
   Step 2 disabled the unit, so enable it again, and leave the `minga api` unit
   disabled:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now minga   # your manager unit's name
   ```

7. **Wait until the API is ready and the node has registered.**
   ```bash
   curl -sf -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/readyz
   curl -sf -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/v1.41/nodes
   ```

8. **Import the desired state into the empty store.**
   ```bash
   minga state import /root/minga-state.json --api-url http://127.0.0.1:2375
   ```
   A 409 that lists services means the store already holds them: check that
   step 6 used the new directory. A `published port conflicts` 409 means two
   services publish the same port; services written before it stay, so fix the
   file and run the import again with `--overwrite`. `--overwrite` removes
   nothing: if you took an already imported service out of the file, delete it
   first, or it still holds its port:
   ```bash
   curl -sf -X DELETE -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/v1.41/services/<service-id>
   ```
   A 400 that names a network
   writes nothing: widen `--overlay-supernet` or fix that subnet
   ([Before you start](#before-you-start)).

9. **Verify the result.**
   Check that your services are listed, tasks are placed and the volume data is
   there:
   ```bash
   curl -sf -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/v1.41/services
   curl -sf -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/v1.41/tasks
   ```
   Task status and restart counts start from zero (see
   [What changes after](#what-changes-after)).

**To roll back,** follow [Rolling back to 1.2.0](#rolling-back-to-120) as a
fresh 1.3.0 cluster, restoring writable bind mounts from the step 3 copy above.
Volume writes made under 1.3.0 stay in `/var/lib/minga-1.3`. The rollback ran
on one test host ([release gates](#release-gates-268)).

### What changes after

- **Task status and restart counts reset** once: tenant-first bus names replace
  the old untenanted keys, and desired state is rebuilt from Raft.
- **Tenant objects get qualified IDs.** A tenant other than `default` creates
  services, networks, secrets and configs with the ID `<tenant>.<name>`; the
  API accepts a name or an ID. Existing objects keep their bare IDs and stay
  owned by their tenant. A non-default tenant's node-local secret value is
  provisioned under the qualified ID, the `SecretID` the API shows.
- **Network removal** returns 409 while a service, a rollback revision or a
  running task still uses the network. `minga-ctl stack rm --with` waits up to
  15 seconds for the stack's tasks to be reaped.
- **Secret removal** returns 409 while a service or its rollback revision names
  the secret, once the manager has it (see
  [apply rules](#apply-rules-raise-the-level-to-2) for the guarantee).
- **`docker stack rm`** removes the secrets, configs and networks that carry the
  stack's label, and no others (#289). Objects imported from 1.2.0 have no
  labels, so remove them by hand.
- **Compose** rejects `deploy.labels` it used to drop. `ports` host IPs are published on that IPv4 address only; an IPv6 host IP other than `::` is refused (#162, #397).
- **One-time tasks** whose end the node recorded no longer run again when Minga
  or the node restarts (#413). A service with `restart: "no"` that exited with
  an error now stays stopped too, as with Docker. A finished task can still run
  again in these cases, so make a task that must not repeat safe to repeat:
  - on the first start after an upgrade from 1.2.0, whose task reports are not
    carried over; if a repeat would do harm, remove the service before the
    upgrade;
  - if the node could not save the task's last report, for example because the
    bus was unreachable;
  - if the task ended while Minga was down and the node rebooted before Minga
    started again;
  - if it is an agent (`x-minga-agent`) with `restart: "no"` that failed.
- **Unreleased builds.** Entries in the changelog marked "upgrade action
  needed" also describe changes between unreleased builds of `main`: the
  per-tenant assignment buckets, the NATS operator/JWT mode and the worker ACL
  changes. They matter only to a cluster that ran such a build. If yours did,
  follow those entries, including the flag-day order for the assignment
  buckets and the deletion of the old shared `KV_MINGA_ASSIGN` stream.

### Apply rules: raise the level to 2

1.3.0 adds a replicated apply-rule level ([ADR 0009](adr/0009-raft-apply-rule-versions.md)).
The level exists because a manager that replays the log (a new or replaced
manager) or runs a newer build would otherwise answer a committed entry with an
error that an older manager applied as `Ok`. It starts at 1, on a new cluster
too. Level 2 is one refusal: the Raft apply does not remove a secret that a
service names (#289). Below level 2 only the manager that serves the delete
checks it, against its own copy of the state, so a delete that races a service
write or reaches a lagging follower can get the wrong answer. At either level,
a service write accepted just before the delete committed is still stored and
refers to the removed secret. **After every upgrade to 1.3.0, raise the level
to 2:**

1. Upgrade every manager. Until the level is raised, the new build applies
   every entry by the old rules, so managers of different builds that share a
   state format agree. Builds of a different state format still refuse each
   other, as above.
2. Check that every manager runs the new build.
3. Raise the level, once, from any machine with a cluster-operator admin
   identity (`O=*`, OU `admin`, or the admin token):

   ```bash
   minga-ctl info                                  # level in force, level each manager implements
   minga-ctl upgrade apply-rules --to 2 --yes
   ```

   `info` and `upgrade preflight` show the level in force and the level each
   manager's build implements. `upgrade apply-rules` refuses unless every
   manager reports a build that implements the level, and a manager that does not
   answer counts as behind. The manager checks again before it proposes the
   raise, so the refusal does not rest on the client. It goes through Raft as
   one `SetApplyRules` entry, and each raise is logged with the caller's name.
   The API route behind it is `GET` and `POST /minga/apply-rules`; a tenant
   identity gets `403` on both.

Do not raise it while a manager is still old: a manager that implements a lower
level stops applying at that entry instead of applying it by older rules. The
level never goes down, so a raise is not undone by a downgrade; do not roll a
manager back to a build from before 1.3.0 after one. A manager added after the
raise that runs an older build also stops at that entry when it replays the
log, so add managers only with a build that implements the level in force.

Unit tests replay a log on a live and on a rebuilt replica and show the
same results before and after a raise, for the level-2 rule too. Tests with two managers on different
maximum levels show the refusal, through the store, the API and `minga-ctl`.
No live rolling upgrade has exercised it.

**A Raft log written by `v1.3.0-rc.1` is not supported for replay on this
build or later (#243).** rc.1 refused a cross-tenant ingress-port conflict
inside the Raft apply; #210 scoped that refusal to the tenant without gating
it on a level, so an entry rc.1 refused replays as applied on rc.2 and later,
and ADR 0009 §2 would require a new level for that. rc.1 was a pre-release,
so its logs are declared unsupported for replay instead of gated, and a CI
check now fails any later change to an apply refusal that does not bump the
level. A cluster that ran rc.1 moves by export and import, not by replay:

1. On the rc.1 cluster, run `minga state export -o minga-state.json` (see
   [docs/cli.md](cli.md#client-commands) and [docs/backup.md](backup.md); it carries
   desired state, not secret values, volume data or TLS material).
2. Build a fresh cluster on this build and deploy its managers and workers.
3. Restore with `minga state import minga-state.json` (add `--overwrite` to
   replace objects that already exist). The import is written through Raft
   under the new cluster's apply rules, so nothing replays an rc.1 entry.

Do not rejoin a manager whose `raft_log.redb` was written by rc.1 to an
rc.2-or-later cluster; the purge of #242 disposes of old logs after a first
start on this build but cannot undo an entry already applied differently.

## Known issues and limits in this candidate

Open on 2027-01-02: the high-priority bugs, and the medium ones that affect a
deploy or an upgrade. Each needs a decision before 1.3.0: fix, or document and
defer. The [issue tracker](https://github.com/lithqube/minga/issues) has every
open issue.

| Issue | Summary |
| --- | --- |
| #249 | Releases are not gated on CI and `main` is not protected |
| #268 | The 1.3.0 release gates passed, but were not repeated on this exact build |
| #280 | A removed `default` tenant node can be registered again |
| #296 | An agent run blocks the supervisor until it finishes |
| #297 | A restarted agent's output is never shipped |
| #298 | Tasks adopted after a failed recovery ship no logs |
| #299 | Sub-second or zero healthcheck values kill tasks |
| #300 | Service configs are accepted, then never mounted |
| #301 | `docker service rollback` returns 200 and changes nothing |
| #302 | A write forwarded to a dead leader hangs |
| #303 | A learner left by a failed manager add cannot be removed |
| #304 | An overlay supernet over the node mesh stalls a tenant |
| #305 | Node DNS cannot return answers over 512 bytes |
| #306 | Compose durations such as `500ms` or `1.5s` are dropped |
| #307 | Security: Anthropic cached tokens skip egress budgets and cost |
| #308 | `env_file` paths resolve from the shell, not the Compose file |
| #309 | Compose volume sub-options and mode flags are ignored |
| #310 | `env_file` values keep quotes and `export` prefixes |
| #333 | containerd can delete a fresh snapshot before the task starts |
| #334 | Redeploying a stack with configs or secrets may fail |
| #384 | `env_file` as one string is refused |
| #385 | Compose network attachment settings load and are ignored |
| #401 | `depends_on` conditions are not honoured |
| #402 | `minga deploy` refuses secrets defined with `file:` |
| #405 | `entrypoint` without `command` still runs the image's `CMD` |
| #406 | The restart count never resets, so a rare crash can wait minutes |
| #412 | Containers are stopped one at a time, so one slow stop delays the rest |
| #422 | A manager that is not the leader can answer 404 for an object it just created; send the request again |
| #423 | curl and other OpenSSL clients refuse certificates from `minga tls issue-node` as self-signed |

Limits that are documented rather than open issues:

- A finished one-time task can run again when its end was not recorded. This
  includes every failed agent (`x-minga-agent`) with `restart: "no"`, because
  an agent's report has no exit code. The upgrade notes list all cases (#413).
- **Several API managers and tenant lifecycle.** Each tenant has a generation
  in the replicated record, and a marker on the bus names the generation that
  owns its resources (#203). A create claims the ID first, a delete takes it
  before the record goes, and every delete step checks that it still holds it,
  so a delete that pauses on one manager cannot remove what another manager
  made after it. What remains: a step is checked before each bus call, not
  during it, so one call already in flight can still land; the record removal
  itself is not checked against the generation; and a create that failed with
  an unknown outcome leaves its claim, which a delete may take over after two
  minutes. A manager's cached tenant setup is dropped when a status write finds
  the bucket missing, not when any other resource is. While a tenant has a
  record, its delete is refused with 409 if the marker names another
  generation, 0 included (#252). A starting manager writes a missing marker
  from the record, but a running manager that provisions a tenant on a bus that
  lost its data writes generation 0, and that tenant's delete is then refused.
  To clear it, remove the key `incarnation.<tenant>` from the `MINGA_STATUS` KV
  bucket and restart a manager. A running manager that has not set the tenant up
  again can write generation 0 once more before that restart; if the delete
  still answers 409 with `is not the one on the bus (0)`, repeat both steps. A
  409 without that text is another refusal, which these steps do not clear. Do
  not stop the other managers: a restarted manager waits for a leader with
  quorum before it starts.
- **A delete can leave names taken.** Object names are unique per tenant, but a
  legacy bare ID, or a `default` name containing a dot, can equal another
  tenant's qualified ID. The later creation is refused with 409.
- **Scale.** The overlay at T4 scale is untested, and `MINGA_LOGS` is a single
  replica.
- **WASM agents.** Capability grants are validated, but WASI host imports are
  not linked, so grants are not yet enforced in the sandbox.
- **Subnet-overlap 409 reveals other tenants' networks (#254).** Creating a
  network with an explicit subnet that overlaps any existing cluster network
  answers 409 `network subnet overlaps an existing cluster network`, so a
  tenant can sweep the overlay supernet and learn which subnets other tenants
  use, and from the count how many networks they have. Subnets stay unique
  across the cluster because relay routing needs one cluster-unique address
  per task. Known cross-tenant leak, accepted for 1.3.0 and documented in
  [ADR 0008](adr/0008-multi-tenancy.md); per-tenant allocation ranges, which
  remove the oracle, are the 1.4 follow-up [#379](https://github.com/lithqube/minga/issues/379).

## Verification

CI runs on every change: format, clippy and the workspace tests; the daemon-
backed tests against a real containerd; the real-kernel overlay tests; the
NATS suites against 2.14.10 and 2.15.3; and the nats-server 2.10.22 to 2.15.3
store upgrade. Live proofs on OrbStack Ubuntu VMs covered manager restart,
worker partition and rejoin, runtime worker join, manager failover and
membership changes, NAT worker relays, manager relay failover, cross-network
isolation and anti-spoofing, ingress, and a 1.2.0 to 1.3.0 migration.
Throughput samples are in the [benchmark notes](benchmark.md); they are short
virtualized runs, not capacity figures.

### Manager rejoin after NATS credential changes (#198)

The Phase 13 run log was not kept, so that exact failure was not replayed. A
test against a real `nats-server` in operator/JWT mode reproduced one cause,
and it is fixed. The sidecar copied the account JWT into the resolver
directory only when the file was missing, so a rotated account JWT (for
example a new tenant signer) was ignored on restart and users from the new
signer got an authorization violation. The sidecar now replaces the resolver
claim when the provisioned JWT is at least as new, and keeps a newer claim
that a revocation push wrote. A changed manager credentials file under the
same account was already accepted on restart. A multi-VM rerun on the
candidate build would still confirm that this was the Phase 13 cause.

### KlubHub DJ 1.6.1 on one host

Run on two Ubuntu 24.04 VMs, next to the same checks on rc.3 with KlubHub DJ
1.6.0. The arm64 VM ran a release build of #397 to #400 together. The x86_64 VM
ran a build of the merged `main` at version 1.3.0-rc.4, on an arm64 machine
that translates x86_64 programs, so its times are slower than on real hardware.

| Check | rc.3, arm64 | arm64 | x86_64, translated |
| --- | --- | --- | --- |
| API tests | 53 of 53 | 53 of 53 | 53 of 53 |
| Outage after killing Postgres | about 35 s | 1.1 to 1.8 s, 5 runs | 3.4 to 5.0 s, 6 runs |
| Outage after killing the app | 3.3 s | 1.5 and 3.0 s | 7.6 s |
| Restore from backup | 8 s | 10 s, data intact | 27 s, data intact |
| Reboot | 7 s after boot | 13 s with shutdown | 33 s with shutdown |

On both, a `127.0.0.1` port stayed closed on the host address through a
redeploy and a Minga restart, and the hardening settings were seen from inside
the container. An rc.3 store opened on the arm64 build and its four containers
kept running.

Two limits showed up. Kills a few seconds apart still caused outages of 13 to
36 s on arm64 (#406). Containers are stopped one at a time, so one that ignores
its stop signal delays the others (#412).

The one-time task fix (#413) was checked on the arm64 VM with a build of its
branch: a finished job ran once through two Minga restarts and a reboot, a job
that ended while Minga was down did not run again, and a job cut off by the
reboot started again. KlubHub DJ answered after that reboot. The full KlubHub
checks were not repeated.

### Release gates (#268)

Run on 2027-01-02 on Ubuntu 24.04 arm64 VMs on one machine. The single-host
upgrade and the cluster import ran on the published `v1.3.0-rc.5`. Everything
that needs a worker or traffic between nodes ran on rc.5 plus the fixes for
#419 and #420, which these runs found and which this candidate contains.

| Gate | Result |
| --- | --- |
| Export from a 1.2.0 cluster, import into three managers | Services, volume, bind mount and secret intact; 3 tasks running after 6 s |
| The same on one host | Services and data intact; 3 tasks running after 5 s |
| Tenant isolation, one worker for each of two tenants | 4 of 4 attempts to place on the other tenant's node refused with 409; 19 of 19 requests for the other tenant's objects answered 404, reads through each manager; no traffic between the tenants' task networks |
| More than 6,000 writes for two tenants, then a fourth manager | 11,172 Raft entries; the new manager joined from a snapshot and holds the same state |
| Rollback to 1.2.0 after a fresh 1.3.0 cluster, on three managers and on one host, by the [steps above](#rolling-back-to-120) | No 1.3.0 firewall rule left; leader elected; services as before; a test service ran and had traffic in and out |

### Not yet verified

1.3.0 waits for these:

- **A short repeat of the gates on this exact build**: the worker start, the
  node mesh, tenant placement and a manager join.
- **The per-tenant assignment bucket upgrade** against real old-server data.
  Its upgrade job in CI passes, but only on the bundled test data.

These were not checked and do not hold the release:

- real x86_64 hardware, and a network between separate machines;
- the in-place conversion with `minga migrate-v1 --apply` on this candidate.

## Publishing the candidate

1. Merge the pull request that bumps the version to `1.3.0-rc.6`.
2. Tag the merge commit: `git tag v1.3.0-rc.6 <commit> && git push origin
   v1.3.0-rc.6`. The workflow refuses a tag that does not match the workspace
   version, builds the archives and the image, and marks any tag containing a
   `-` as a pre-release, so `releases/latest` stays on 1.2.0.
3. Run the checks above against that build. Fix what they find on the release
   branch and cut `-rc.7` if needed.
4. For 1.3.0: bump the version to `1.3.0`, turn the changelog section into
   `[1.3.0]`, update the README, site data, `install.sh` and
   `scripts/setup-talos-minga.sh` as the 1.2.0 release did, and tag `v1.3.0`.
