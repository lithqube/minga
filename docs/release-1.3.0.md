# Release notes: v1.3.0 (candidate v1.3.0-rc.3)

The authoritative change list is the [changelog](../CHANGELOG.md); this page
records what 1.3.0 contains, what was checked, what was not, and how to
upgrade from 1.2.0. The release workflow checks that the tag matches
`[workspace.package] version` in `Cargo.toml`, so the candidate is tagged
`v1.3.0-rc.3` and the final release `v1.3.0`, each after the version is bumped.
The earlier candidate was `v1.3.0-rc.2`.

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
| Compose | `ports` host IPs reach desired state and publish on that IPv4 node address only (an IPv6 host IP is accepted and stored but not published) (#162); `deploy.labels` are rejected instead of silently dropped; container hardening fields the runtime does not implement are refused with 400 | #155, #159, #162 |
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
13. Opening a store migrates state and Raft logs from v2 through v12, and a
binary of an older format refuses a store of a newer one. Nodes of different
formats refuse each other's Raft messages, so every node must change together.
Take the backup in [docs/backup.md](backup.md) first, including the Raft data
directory while stopped, because there is no documented way back once a store
has migrated.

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
- **Ports.** Short-syntax Compose ports now publish on every node. Use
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

#### If the conversion stalls or a step fails

An older binary refuses a migrated store, and an upgraded node refuses 1.2.0
messages, so a half-upgraded cluster does not recover by restarting it with
the old binary. The way back is the copy you took first:

1. Stop every node.
2. On each node, restore the full data directory you copied before the upgrade
   (`raft_log.redb`, `state.redb` and the rest, [backup.md](backup.md) says to
   cold-copy it) over the migrated one.
3. Start the 1.2.0 binaries with the certificates and flags they had. Keep the
   old certificates until the upgrade has succeeded; issue the new ones beside
   them, not over them.

This follows from how the stores and the wire format behave and from the
backup guide. **It has not been rehearsed**, not in a live run and not in CI,
so rehearse it before the window, on a disposable copy of the cluster, and do
not start the window without the copy. A rehearsal should:

1. Restore each node's cold data directory with its original node ID, address,
   flags and certificates.
2. Start the 1.2.0 binaries and wait for a leader to be elected.
3. Check quorum, perform a Raft write (deploy a test service), and check that
   the state is what it was when the copy was taken.

#### When the managers are not a majority

Do not try to convert in place. Export the desired state from the running
1.2.0 cluster with `minga state export`, build a fresh 1.3.0 cluster, and
restore with `minga state import`, which accepts snapshots from format v2
upward. The export carries services, networks, volumes and secret and config
names, not secret values, volume data or TLS material: copy those as
[backup.md](backup.md) describes. Tests cover importing v2-format snapshots;
this path has not been run as a live upgrade.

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
`/var/lib/minga-api` for `minga api`); use yours. These steps **have not been
run as a live upgrade**.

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

**To roll back,** stop the 1.3.0 manager and its task containers, put back the
1.2.0 binaries and units, and start them on the old directories. Volume writes
made under 1.3.0 stay in `/var/lib/minga-1.3`. Writable bind mounts do not:
before you start 1.2.0, move each bind-mount source aside and restore it from
the step 3 copy. 1.3.0 also leaves firewall DROP
rules on the host, and changes the streams of an external NATS cluster, that
1.2.0 does not undo ([#237](https://github.com/lithqube/minga/issues/237)).
The rollback has not been rehearsed.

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
- **Compose** rejects `deploy.labels` it used to drop. `ports` host IPs are published on that IPv4 address only; an IPv6 host IP is accepted and stored but not published (#162). State is format 13 (tenant generation, #203), so every node changes together.
- **Unreleased builds.** Entries in the changelog marked "upgrade action
  needed" also describe changes between unreleased builds of `main`: the
  per-tenant assignment buckets, the NATS operator/JWT mode and the worker ACL
  changes. They matter only to a cluster that ran such a build. If yours did,
  follow those entries, including the flag-day order for the assignment
  buckets and the deletion of the old shared `KV_MINGA_ASSIGN` stream.

### Later upgrades: apply rules

1.3.0 adds a replicated apply-rule level ([ADR 0009](adr/0009-raft-apply-rule-versions.md)).
It starts at 1, which is every apply-time refusal in this release, so **an
upgrade to 1.3.0 has no step for it**. The level exists for the first later
release that adds a refusal to the Raft apply, because a manager that replays
the log (a new or replaced manager) or runs a newer build would otherwise
answer a committed entry with an error that an older manager applied as `Ok`.
That release's notes will name the step. The order is:

1. Upgrade every manager. Until the level is raised, the new build applies
   every entry by the old rules, so managers of different builds that share a
   state format agree. Builds of a different state format still refuse each
   other, as above.
2. Check that every manager runs the new build.
3. Raise the level, once, from any machine with a cluster-operator admin
   identity (`O=*`, OU `admin`, or the admin token):

   ```bash
   minga-ctl info                                  # level in force, level each manager implements
   minga-ctl upgrade apply-rules --to N --yes      # omit --to for the highest level the manager you reach implements
   ```

   `info` and `upgrade preflight` show the level in force and the level each
   manager's build implements. `upgrade apply-rules` refuses unless every
   manager reports a build that implements `N`, and a manager that does not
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

A unit test replays a log on a live and on a rebuilt replica and shows the
same results before and after a raise. Tests with two managers on different
maximum levels show the refusal, through the store, the API and `minga-ctl`.
No live rolling upgrade has exercised it, and no rule is gated yet.

## Known issues and limits in this candidate

Open on 2026-11-30: the high-priority issues and the medium ones that affect an
upgrade. Each needs a decision before 1.3.0: fix, or document and defer. The
[issue tracker](https://github.com/lithqube/minga/issues) has every open issue.

| Issue | Summary |
| --- | --- |
| #235 | A Compose service without `restart_policy` never restarts |
| #237 | Rolling back to 1.2.0 leaves broken NATS streams and DROP rules |
| #238 | A containerd `UNKNOWN` status is read as a clean exit |
| #239 | A task missing from containerd is reported Running |
| #240 | Security: tenant services can bind-mount any host path |
| #243 | An apply refusal changed without a level gate (#210) |
| #244 | One failed DNS bind takes node DNS down for every network |
| #245 | The metrics-port `/readyz` reports ready without quorum |
| #247 | Bridge firewall rules are lost after a firewall reload |
| #248 | Archives and image are not signed; no provenance or SBOM |
| #249 | Releases are not gated on CI and `main` is not protected |
| #251 | State export and import are refused once a second tenant exists |
| #252 | Tenants that existed before the upgrade have no generation fencing |
| #255 | Import drops `default` tenant quotas and NATS revocations |
| #268 | The 1.3.0 release gates have not been run on rc.3 |
| #269 | A failed task start is retried every 2 s with no backoff |
| #275 | containerd calls have no timeout and can hang the supervisor |
| #276 | Log shipping waits on JetStream before restarts run |
| #287 | Losing 2 of 5 managers is not proven |
| #288 | Security: a volume mount name can point at any host path |
| #289 | `docker stack rm` deletes all secrets and configs |
| #290 | `docker stack deploy` fails to redeploy for non-default tenants |
| #291 | A refused tenant delete stops managers from restarting |
| #292 | A task can get its network's gateway address |
| #293 | A replica kept on its node skips capacity checks |
| #294 | Streamed completions are cut off after 60 seconds |
| #295 | Compose service configs are accepted but never mounted |

Limits that are documented rather than open issues:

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
  the bucket missing, not when any other resource is.
- **A delete can leave names taken.** Object names are unique per tenant, but a
  legacy bare ID, or a `default` name containing a dot, can equal another
  tenant's qualified ID. The later creation is refused with 409.
- **Scale.** The overlay at T4 scale is untested, and `MINGA_LOGS` is a single
  replica.
- **WASM agents.** Capability grants are validated, but WASI host imports are
  not linked, so grants are not yet enforced in the sandbox.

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

### Not yet verified

These are what the candidate is for. 1.3.0 waits for them.

- **The tenant-isolation proof on real machines** (tenant B cannot place on
  tenant A's node), recorded against the exact candidate build.
- **A staging upgrade from 1.2.0** on the candidate, with the backup and
  rollback steps rehearsed.
- **The per-tenant assignment bucket upgrade** against real old-server data.
  Its upgrade job in CI passes, but only on the bundled test data.
- **Several managers and several tenants together**, including the tenant
  lifecycle cases above.

## Publishing the candidate

1. Merge the pull request that bumps the version to `1.3.0-rc.3`.
2. Tag the merge commit: `git tag v1.3.0-rc.3 <commit> && git push origin
   v1.3.0-rc.3`. The workflow refuses a tag that does not match the workspace
   version, builds the archives and the image, and marks any tag containing a
   `-` as a pre-release, so `releases/latest` stays on 1.2.0.
3. Run the checks above against that build. Fix what they find on the release
   branch and cut `-rc.4` if needed.
4. For 1.3.0: bump the version to `1.3.0`, turn the changelog section into
   `[1.3.0]`, update the README, site data, `install.sh` and
   `scripts/setup-talos-minga.sh` as the 1.2.0 release did, and tag `v1.3.0`.
