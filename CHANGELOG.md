# Changelog

## [1.3.0-rc.6] — 2027-01-02

### Changes
- **Worker nodes start again (#419).** Since 1.3.0-rc.3 every `minga worker` exited at once with `--nats-max-file-store must be a positive byte size`, a manager setting that a worker may not set, so no cluster could have a worker. Managers still default to `8GB` and still refuse an invalid size.
- **Nodes connect on a host that has not loaded the WireGuard module (#420).** That is normal for a fresh Ubuntu server and after each reboot. The cluster looked healthy, but a published port answered only when the chosen task ran on the node that was called, and tasks on different nodes could not reach each other. The kernel loads the module when the node creates its interface; the node used to stop before that step.

## [1.3.0-rc.5] — 2027-01-02

### Changes
- **A one-time task whose end was recorded stays finished (#413).** A node remembered finished tasks only in memory, so a task with `restart: "no"` or `on-failure` that had already ended ran again at every Minga restart, node reboot and upgrade: a database migration was repeated. The node now reads its own last report once after it starts. It also records a task that ended while Minga was down, which used to run again too. A task that was interrupted, for example by a reboot, still starts again, and so does a one-time task that is removed and deployed again. While the last report cannot be read, such a task waits. **Upgrade note:** a service with `restart: "no"` that exited with an error is no longer started again by a Minga restart, as with Docker; deploy a change, or remove it and deploy it again. **A finished task can still run again** on the first start after an upgrade from 1.2.0, whose reports are not carried over; if the node could not save the last report, for example because the bus was unreachable; if the task ended while Minga was down and the node rebooted before Minga started again; and if it is an agent (`x-minga-agent`) with `restart: "no"` that failed.
- **The release workflow gets past its provenance step (#415).** It passed the files under an input name the action does not know, so the job stopped before publishing: `v1.3.0-rc.4` has container images but no archives, `SHA256SUMS`, signature bundles or SBOM. They ship with the next tag. A manual run of the workflow now executes every step except the upload.

## [1.3.0-rc.4] — 2027-01-01

### Changes
- **`minga deploy` accepts ports limited to one host address (#397).** A file with `127.0.0.1:8080:80` was refused with `the Docker API cannot carry ports`, because the Docker port model has no host address. Minga's API now carries it in an extra `HostIP` field on each port. A Docker client drops that field, so `docker service update` keeps the stored address of a port it does not change. An IPv6 address other than `::` is refused, because nodes publish through IPv4 rules. `minga deploy` refuses such a file against an older manager, which would publish the port on every address: upgrade the managers first.
- **A tagged release publishes its archives again (#383).** The release workflow looked up the pushed image's digest by the git tag (`v1.3.0-rc.3`), but the image is tagged without the `v` (`1.3.0-rc.3`), so the lookup failed and the publish job never ran: `v1.3.0-rc.3` has no archives, `SHA256SUMS`, signatures or SBOM. The digest now comes from the push itself. Re-running the rc.3 workflow does not help, because it runs the workflow file from the tag; the archives ship with the next tag. The rc.3 image is published as `ghcr.io/lithqube/minga:1.3.0-rc.3`.
- **A restarted task answers its neighbours at once (#399).** A task keeps its address across a restart, but its network interface got a new random MAC each time, so a client on the same network kept sending to the old one until its ARP entry expired: about 35 s of outage after a database restart. The MAC is now derived from the address. A network's bridge also gets a fixed MAC, where it used to take one of its ports' and change it as tasks came and went. **Upgrade note:** a running task gets its stable MAC at its next restart, so that one restart still has the old outage; a bridge that already exists keeps its changing MAC until the host reboots.
- **`minga image pull` labels the image as preloaded again (#394).** The label update sent containerd its field mask as a bare string instead of a `FieldMask` message, so containerd refused it, the pull printed `warning: pulled, but cannot label as preloaded`, and `minga image prune` (#274) then treated the image as unused. The update now sends the stored image, target included, and names only the `minga/preloaded` key, so labels containerd set itself are kept. Images pulled on rc.3 have no label: pull them again to keep them out of a prune.
- **A container is stopped with its image's stop signal (#398).** Without `stop_signal` in the Compose file, Minga always sent SIGTERM and ignored the `StopSignal` an image declares. A stock Postgres image asks for SIGINT; on SIGTERM it waits for its clients, so a connected client made every stop run into the 10 s grace period and end in SIGKILL. The order is now the service's `stop_signal`, the image's, then SIGTERM. The signal and the grace period are also kept in labels on the container: after a restart of Minga, a container it had already been running used to lose both, even when the file set them. **Upgrade note:** a container started by an earlier build has no labels and is stopped with SIGTERM and 10 s once more.

### Security
- **Compose hardening settings reach the container (#400).** `read_only`, `tmpfs`, `cap_drop`, `pids_limit` and `deploy.resources.limits.pids` were refused; they are now applied, from Compose and through the Docker API (`ReadOnly`, `tmpfs` mounts, `CapabilityDrop`, `Limits.Pids`). `security_opt` accepts exactly `no-new-privileges:true`, which every container already has. A process limit above 4096, an unknown capability name, a `tmpfs` option other than `size` and `mode`, and a `tmpfs` on `/`, `/proc` or `/sys` are refused. Every `tmpfs` is `noexec`, `nosuid` and `nodev`. `privileged`, `cap_add`, `devices`, `sysctls`, `ulimits` and `init` are still refused.
  - **Upgrade action, every node together:** the state and wire format is now v17. A v16 store (1.3.0-rc.3) migrates in place on open, a v16 snapshot still imports, and v16 and v17 nodes refuse each other. Running tasks are not replaced. A v17 store cannot be opened by the previous binary: take the backup first, because [rolling back](docs/release-1.3.0.md#upgrade-notes) starts from it.

## [1.3.0-rc.3] — 2026-12-09

### Changes
- **A Raft log written by v1.3.0-rc.1 is not supported for replay (#243).** #210 scoped the cross-tenant ingress-port refusal to the tenant inside the Raft apply without a level gate, so an entry rc.1 refused replays as applied on rc.2 and later. rc.1 was a pre-release, so its logs are declared unsupported for replay rather than gated: a cluster that ran rc.1 moves by `minga state export` on rc.1 and `minga state import` into a fresh cluster on this build. The `codec.rs` apply-level comment now matches the code, and a CI check fails any change to an apply refusal that does not bump `APPLY_RULES_VERSION` (ADR 0009 §2). See [docs/release-1.3.0.md](docs/release-1.3.0.md#apply-rules-raise-the-level-to-2).
- **Breaking, upgrade note: a Compose service without restart settings now restarts (#235).** With no `deploy.restart_policy` and no `restart:`, or a `restart_policy` without `condition`, `minga deploy` and `minga-ctl stack deploy` stored the condition `none`, so a task whose process exited stayed down. The condition is now `any`, as in Swarm and the Docker API path. `minga validate` and both deploy commands now refuse an unknown `condition` or `restart` value and name it, where it used to mean `none`; `restart` is checked even when `deploy.restart_policy` decides the policy, and an empty `restart` or `condition` counts as unset. `restart: on-failure:N` is read as `on-failure` with N attempts, and an attempt limit of 0, there or in `max_attempts`, means unlimited, as in the Docker API, instead of failing the deploy. **Upgrade note:** a stored service keeps its condition until its stack is deployed again, and that first redeploy of an unchanged file replaces the tasks of each affected service, because the restart policy is part of the task revision. To keep a service down after it exits, set `deploy.restart_policy.condition: none` before redeploying; `restart: "no"` works only when the service has no `restart_policy` block. This includes `x-minga-agent` services: an agent without restart settings used to run once and is now started again after every successful run, so a one-shot agent needs `deploy.restart_policy.condition: none`.
- **install.sh: correct unit path and offline installs (#265).** With `--prefix DIR --with-systemd` the installed unit now runs `DIR/minga` instead of the hardcoded `/usr/local/bin/minga`, so a binaries-only update no longer leaves a unit that fails on every start. New `--archive PATH` installs from a local release archive (air-gapped) and verifies its checksum via `--checksum FILE`, `PATH.sha256`, or a `SHA256SUMS` next to the archive; one checksum source is required.
- **Compose keys that loaded and were then silently ignored are now refused by `minga validate`, each naming the key (#273).** **Behaviour change:** a file that sets `working_dir`, `hostname`, `logging`, `healthcheck.start_interval`, `deploy.endpoint_mode`, `deploy.placement.preferences`, `deploy.placement.max_replicas_per_node`, `deploy.resources.reservations.cpus` or `deploy.resources.reservations.memory` now fails validation instead of deploying without them; remove the key or move the intent elsewhere (the error names the alternative). `deploy.resources.reservations.devices` is unchanged and still requests GPUs. A guard test now fails the build if a modelled Compose field is neither applied nor refused.
- **A paused delete can no longer remove a recreated tenant that existed before the upgrade (#252).** Such tenants have generation 0, which matched any generation, so a delete that stalled on one manager could remove the bus resources of a tenant created again under the same ID on another. Generations now have to be equal. A starting manager also records each tenant's generation on a bus that has no marker for it, so a tenant keeps its own delete after the bus data is lost.
- **A containerd UNKNOWN task state no longer reads as a clean exit (#238).** When the shim's State call failed, the node took the task as exited with code 0: it stopped a container that might be healthy, and under `on-failure` never started it again. A minga restart also killed such a container. The node now waits: a task is failed with `containerd state unknown`, and no exit code, only after 5 UNKNOWN reads in a row, and a Running read in between starts the count again. At startup a desired container that reads UNKNOWN is adopted and the same count applies. A container given up this way is not adopted again until a start for its task succeeds.
- **The egress proxy no longer cuts a response off after 60 seconds (#294).** The 60 seconds were a total deadline on the whole upstream exchange: a streamed completion stopped there while tokens were still arriving, and a slower non-streamed answer became a 502 charged as an estimate. They now limit only connecting. **Behaviour change:** the response headers may take 10 minutes, as may a silence inside a non-streamed or error response, and there is no total deadline; a stream still ends after 60 seconds of silence. An upstream that hangs before it answers therefore holds the request and its budget reservation for up to 10 minutes instead of 60 seconds, and a request without an output cap can leave its workload with 429 for that long. A stream that keeps sending is read with no time limit, even after its client has left. See [proxy limits](docs/agent-usage.md#proxy-limits).
- **A manager restarts while the leader it last saw is down (#341).** On every start a manager writes the `default` tenant, and it exited if that write failed. After losing the leader, a restarted manager sent the write to the dead leader and exited, so it might never help elect the next one. It now retries until a leader that has quorum takes the write, logging `no leader has taken the startup write yet; retrying`. Until then it votes in elections but starts neither its NATS sidecar nor its API and scheduler. A former leader restarted without quorum now waits the same way instead of exiting.
- **Breaking, upgrade action: `docker stack rm` removes only the named stack's secrets, configs and networks (#289).** Their lists ignored the stack's label filter, so removing one stack deleted every secret and config of the tenant, and no network. Minga now stores the `Labels` of all three, returns them, and applies `label` filters to `GET /secrets`, `/configs` and `/networks`. `minga deploy` gives the networks and configs a stack owns their Compose `labels` and the stack namespace label; an `external: true` network, secret or config gets none, so `docker stack rm` leaves it. `DELETE /secrets/{id}` now answers 409 while a service, or the rollback revision it keeps, names the secret. After an update drops a secret, the delete is refused until the rollout settles, or until a later change replaces the rollback revision. Configs have no such refusal yet: no stored service refers to a config (#300).
  - **Upgrade action, every node together:** the state and wire format is now v14. A v13 store migrates in place on open, a v13 snapshot still imports, and v13 and v14 nodes refuse each other. A v14 store cannot be opened by the previous binary: take the backup first.
  - **Upgrade action, then raise the apply rules** once every manager runs this build: `minga-ctl upgrade apply-rules --to 2 --yes`. This is needed on a new cluster too, and cannot be undone. Until then only the manager that serves a delete checks it, against its own copy of the state: a delete that races a service write, or reaches a lagging follower, can remove a secret in use, or answer 409 for one just freed (retry it). At either level, a service write that was accepted just before the delete committed is still stored and refers to the removed secret.
  - **Objects stored before this build have no labels, and none are added.** No label filter matches them, so `docker stack rm` leaves them, and they still count against the tenant's quotas. Remove them by hand once their stack is gone (`docker secret rm`, `docker config rm`, `docker network rm`). Do that before deploying the stack again: a leftover config or secret that the stack file defines is expected to make `docker stack deploy` fail (#334, not reproduced), and a leftover network is reused without labels.
- **Services on one network no longer get the same task address (#335).** When two services gained tasks in the same scheduler pass, each picked addresses without seeing the other's, so two tasks could share one and break each other's traffic. A task that finds no free address now gets none, and stays without one on that network until it is replaced. **Upgrade action:** the upgrade changes no stored address, so two tasks that already share one keep it until one is replaced. Find them in `GET /tasks`: both show the same `NetworksAttachments` address. Check that the network has a free address, then change one of the two services, for example by adding an environment variable, and redeploy. Redeploying an unchanged stack keeps the task.
- **A manager added after an in-place 1.2.0 upgrade holds the same state as the upgraded one (#242).** It replayed the 1.2.0 log under 1.3.0's apply refusals, so it could silently lack what the first manager kept, such as a network inside `10.200.0.0/16`. A manager that already has a Raft log now snapshots its state and purges that log in the background after its first start on this build, usually within seconds, and a manager added later installs the snapshot. This also runs once on a store from `v1.3.0-rc.1` or `rc.2`. **Until the leader has purged, adding a manager is refused:** `POST /minga/managers` answers 503 and `minga-ctl manager add` exits 2, both with `cannot add a manager yet`. Run it again once the leader logs `purged the Raft log an older build wrote`. While a purge is pending the manager logs `still purging the Raft log an older build wrote` every 10 seconds; a removed manager, or one the leader cannot reach, may stay that way. It starts and serves as before. **Upgrade action:** start every manager once on this build before adding another. A manager added after an upgrade on an earlier build may already differ: remove it (`minga-ctl manager rm ID`), stop it, delete its `raft_log.redb` and `state.redb`, start it with `--join` and add it again (`minga-ctl manager add ID --raft-addr ADDR`). **Do not roll a manager back to `v1.3.0-rc.2` or earlier once it has purged:** those builds cannot send a snapshot (#234), so adding a manager there, or one falling far behind, can stop the leader.
- **State export and import work on a cluster with more than one tenant (#251).** Once a second tenant existed, `GET` and `POST /v1.41/state` answered 403 to every caller, so `minga state export` failed. They now cover the whole cluster: the export holds every tenant's desired state, and the import creates the tenants that the file holds and the cluster lacks. **Access change:** a cluster operator certificate with the admin role may now call both, as the API token may, and so reads every tenant's service specs, environment values included. Every tenant certificate and every other operator role gets 403. See [who may export and import](docs/backup.md#who-may-export-and-import).
- **A refused tenant delete no longer stops managers from restarting (#291).** Deleting a tenant that still owns resources, or the `default` tenant, answered 409 but left the tenant marked as being deleted on the bus, so the next manager restart exited with `being deleted; refusing to provision it`. A refused delete now releases the tenant. A manager also starts when a delete that never finished holds a tenant: it logs a warning and does not provision that tenant. **Upgrade action** for a cluster already in this state: start the managers on the new build, then send `DELETE /minga/tenants/<id>` again. A tenant that still owns resources is refused with 409 and released; an empty one is deleted. A held `default` tenant is released by the manager itself when it starts; if that fails, the manager exits and the next start tries again. Until then, calls on a restarted manager that read the held tenant's bus data fail, including ones that read every tenant's, such as task listings, and node registration on that manager can wait.
- **A containerd call that never answers no longer hangs the node's supervisor (#275).** No call had a deadline, so one stuck containerd shim could stop every restart on the node while the node kept renewing its lease. Each call now fails after 30 seconds, and an image transfer after 5 minutes; the failure is logged with the call name and, for a call made for one task, the task ID. A stuck call still delays the supervisor pass that makes it, by up to its deadline per call, and an image pull still holds the pass until it ends.
- **A task is never given its network's gateway address (#292).** About 1 task in 254 per network, and any task placed once the subnet was nearly full, got the first address (`10.100.N.1`), which the node's bridge and DNS server already use: that task had no connectivity, and it could break DNS and egress for other tasks on the node. A `/24` now holds 253 tasks, and a `/28` 13. **Upgrade action:** a task that already has the address keeps it until it is replaced. Find it in `GET /tasks`: its address is the first host of the network's subnet, such as `10.100.3.1/24`. Then replace it by changing its service, for example by adding an environment variable, and redeploying. Redeploying an unchanged stack keeps the task.
- **A manager far behind the leader catches up instead of stopping the cluster (#234).** Once the Raft log passed about 5,000 entries and was purged, adding a manager, or restarting one that had fallen more than about 1,000 entries behind, made the leader's Raft core fail with `snapshot not found` on every restart, and the cluster took no more writes. Present since 1.0; a single manager was not affected. The leader now sends such a manager a snapshot of the current state. Each manager start also reads its whole state once to build that snapshot.
- **Adding a manager waits until it has caught up before making it a voter (#241).** `POST /minga/managers` could make the new manager a voter before it had received any of the log: openraft's catch-up check passes any learner within 5,000 entries, even one that has acknowledged nothing, and a retry after a timeout skipped the check entirely. On a one-manager cluster the quorum then needed both, and writes stopped while the newcomer was unreachable or behind. Now the call waits up to 60 seconds for the new manager to replicate; if it has not, the call fails with `still catching up`, the manager stays a learner and the voter set is unchanged, and the same call can be retried. `minga-ctl cluster manager add` waits up to 90 seconds for that answer instead of timing out after 15; if none arrives, it fails and says whether the manager is listed as a voter yet.
- **`docker stack deploy` updates an existing stack for every tenant (#290).** For a tenant other than `default`, the Docker API reported a service's `Spec.Name` with the tenant prefix (`acme.shop_web`), so the Docker CLI did not find `shop_web`, tried to create it again and failed with `service ID already exists`. `Spec.Name` is now the name without the prefix, in `docker service ls` and in the service list of `minga mcp` too. `ID` keeps the prefix, and nothing changes for the `default` tenant.
- **Rolling back to 1.2.0 has exact steps (#237).** The documented rollback restored the data directory only. It now also covers the bundled sidecar's JetStream store, the `nats stream edit` commands that put the 1.2.0 subjects back on an external NATS cluster, and the commands that delete the 1.3.0 firewall rules. See [rolling back to 1.2.0](docs/release-1.3.0.md#rolling-back-to-120). The firewall commands have not been run on a real host, and the whole rollback has not been rehearsed.
- **`docker stack deploy` no longer refuses a service that uses a secret (#340).** The Docker CLI sends its default secret file options (mode `0444`, uid/gid `0`) with every reference, and the API refused any mode other than `0`. The default is now accepted: the node mounts every secret file `0444` — Docker's default — owned by the task's user, instead of `0400` as before, with no new state field, so it applies to every secret mount including the egress token. **Behaviour change:** inside a container any of the task's processes could already read its own secrets; a mounted secret file is now readable by every user in the container, not only its owner. On the host nothing changes: the staged copy sits in a `0700` directory and the stored value is `0600`, so other host users still cannot read it. A secret reference asking for a uid or gid other than `0`, or a mode other than `0` or `0444`, is still refused with a 400 that names the requested values.

### Security
- **Breaking: the Talos setup script pins Kubernetes and needs an image.** `scripts/setup-talos-minga.sh` let `talosctl` choose the Kubernetes version, and talosctl v1.14.7 chooses 1.37.1, which is affected by [CVE-2026-126533](https://github.com/kubernetes/kubernetes/issues/144790). It now passes `--kubernetes-version` (default 1.37.4). `--image` is required and no longer defaults to `:latest`; `talos/preload-images.yaml` takes the same `__MINGA_IMAGE__` reference instead of `:latest`. The machine config, `talosconfig` and API token go to an owner-only `./talos-config-<cluster>` (`--output-dir`) instead of `/tmp`, and the token is written to `api-token` there instead of printed. A failed `talosctl bootstrap` now stops the script. **Upgrade action** on an installed Talos node: `talosctl upgrade-k8s --to 1.37.4`. New: [`talos/firewall.yaml`](talos/firewall.yaml), a default-block ingress firewall for a single node (validated by `talosctl`, not run on a node), and guide sections on the API over mutual TLS and on [Kubernetes on the node](docs/talos-deployment.md#kubernetes-on-the-node).
- **Breaking: a volume mount source that is a path is refused (#288).** A node joined the name of a `volume` mount onto its volume dir, so `/var/lib/minga/secrets` or `../../etc` as the name mounted that host path into a root container. For every tenant, `default` included, the source must now be a name: empty, `.`, `..` and anything with a `/` get 400 on service create and update, change proposals, approvals and state import, and the node refuses them before it creates a directory. Named volumes from a Compose file are unchanged. **Upgrade action**, if a stored service has such a source: a node stops its running container instead of adopting it, and the task fails with the reason. Redeploy it with a volume name or, where the tenant may bind that path, a `bind` mount.
- **A named volume whose directory is a link to outside the volume dir is refused (#288).** The node mounted `<volume dir>/<name>` as written, so a link already under the volume dir, including one left by the old `.` source, could carry the mount to a host path. The node now resolves the volume dir and the source, refuses a source that resolves outside it, and mounts the resolved path. **Upgrade action**: remove any link under the node's volume dir; a service that names one fails to start with the reason.
- **Breaking: a tenant other than `default` has no bind mounts unless the operator allows them (#240).** A deployer of any tenant could bind-mount any host path, including the node's secret store, into a root container. Now such a tenant's bind source must be a direct child, `<DIR>/<tenant-id>/<name>`, of the new `--tenant-bind-root DIR`, set on `minga manager` and on the tenant's `minga worker` nodes. `<DIR>/<tenant-id>` itself and deeper paths are refused: a deeper one could be swapped for a symlink between the check and the mount. The manager answers 400 on service create and update, change proposals, approvals and state import (which only the `default` tenant can reach today, #251); the node resolves symlinks before each start and puts the reason on the task. The `default` tenant is unchanged. See [ADR 0008](docs/adr/0008-multi-tenancy.md#8-bind-mounts). A `volume` mount with a path as its source reached any host path by another route, closed by #288 below.
  - **Upgrade action**, if a tenant other than `default` uses bind mounts. A node stops each running container whose bind is now refused instead of adopting it, and the task fails with the reason. Stored services are not changed. Until the bind is gone or allowed, every update, change proposal (scale and stop too) and approval that carries it gets 400; removing it or deleting the service works.
    - To keep the data mounted: create a directory for this, and `<DIR>/<tenant-id>/` in it on each of the tenant's workers; move the data to `<DIR>/<tenant-id>/<name>`; add `--tenant-bind-root <DIR>` to every manager and those workers; redeploy with the new source.
    - Otherwise redeploy without the bind.
    - If `<DIR>` covers directories a tenant could already write, stop that tenant's task containers before the upgrade: a node checks the stored path, not what an older container mounted.
- **Breaking: `internal: true` on a network is refused (#270).** It used to be accepted and ignored, so the network had the same external egress as any other. `minga validate`, `minga deploy` and `minga-ctl stack deploy` now fail and name the network, and `POST /networks/create` with `Internal: true` answers 400. Remove the key or set it to `false`. A network created earlier with it is still not isolated.
- **Containers have a process limit (#271).** Every new container may have at most 4096 processes and threads; before, minga set no limit. A workload that needs more now fails to start them, and the value cannot yet be set per service. Running containers get the limit when they are replaced. See [resource limits](docs/troubleshooting.md#task-will-not-start).
- **Containers run under a default seccomp profile (#272).** Every container task's OCI spec now carries Moby's default seccomp profile (Apache-2.0) as `linux.seccomp`, enforced by runc on both arm64 and x86_64; before, minga set no syscall filter. There is no opt-out: the API still refuses an active `privileges.seccomp`, and no Compose key disables the profile, so a tenant cannot run a task unfiltered. A workload that needs a syscall the profile denies fails with `EPERM` when it makes it.

## [1.3.0-rc.2] — 2026-11-24

Second release candidate for 1.3.0, cut to rerun the staging checks against
every fix since `v1.3.0-rc.1`. It is a pre-release: `releases/latest` still
points at 1.2.0. Read the [upgrade notes](https://github.com/lithqube/minga/blob/v1.3.0-rc.2/docs/release-1.3.0.md#upgrade-notes)
before upgrading.

### Changes
- **Task networking starts on `iptables-nft` hosts that answer a missing chain with `Incompatible with this kernel` (#204).** On Ubuntu 24.04 (iptables 1.8.10, kernel 6.8) `iptables -S <chain>` for a chain not yet created fails with that message instead of `No chain/target/match by that name`, so the node treated the not-yet-created `MINGA_TASK_SOURCE` as an error and stopped setting up WireGuard and task networking. The node now checks a chain by listing the filter table. Hosts that were switched to `iptables-legacy` to work around it can switch back; see [host requirements](docs/networking.md#host-requirements) for clearing the rules left in the other backend.
- **A manager starts on a NATS store written by 1.2.0 (#204).** 1.2.0's `MINGA_COMMANDS` (`minga.ctl.node.>`) and `MINGA_LOGS` (`minga.log.>`) overlap the tenant-first `MINGA_EVENTS` subjects, so moving `MINGA_EVENTS` failed with `subjects overlap with an existing stream (code 400, error code 10065)` and the operator had to delete the NATS data directory. Both streams now move under `legacy.` first; `MINGA_COMMANDS` keeps its data and is never read.
- **`minga-ctl` is in the release archive, `install.sh` and the container image (#206).** `minga-ctl doctor`, `stack ps`, `service ls`, `service logs` and `service inspect` no longer need a Rust toolchain; `install.sh --uninstall` removes it, and the release workflow fails if an archive lacks it. Archives of earlier releases do not contain it, and `install.sh --version` of one of those still installs `minga` alone.
- **Breaking, upgrade action: a node names its runtime, and a worker refuses manager settings (#202).**
  - `minga manager` and `minga worker` now require `--runtime`. It no longer defaults to `mock`, which reported
    tasks running and healthy while no container existed. Add `--runtime containerd` to any hand-written command
    line, service file or script that omitted it; `--runtime mock` still works for tests. The shipped unit, the
    README and the Talos manifests already passed `containerd`.
  - The two roles are parsed from separate argument groups. A manager-only flag on a worker (`--bind`, `--peer`,
    `--api-*`, `--raft-tls-*`, `--nats-resolver-dir`, `--nats-account-jwt-file`, `--nats-account-seed-file`,
    `--nats-tenant-signer-dir`, `--nats-sys-credentials-file`, …) is now a usage error that names the flag.
    Five of those (the NATS resolver, account and signer flags) were silently ignored before.
  - **Upgrade action for a worker host:** a manager-only variable in a worker's environment (`MINGA_BIND`,
    `MINGA_API_TOKEN`, `MINGA_JOIN_TOKEN_KEY_FILE`, `MINGA_NATS_REPLICAS`, `MINGA_NATS_OPERATOR_JWT`,
    `MINGA_NATS_RESOLVER_DIR`, `MINGA_NATS_ACCOUNT_JWT_FILE`, `MINGA_NATS_ACCOUNT_SEED_FILE`,
    `MINGA_NATS_TENANT_SIGNER_DIR`, `MINGA_NATS_SYS_CREDENTIALS_FILE`) makes the worker exit at start and name the
    variable. Remove those lines from a worker's `/etc/minga/minga.env`; a worker env file copied from a manager
    is the usual cause. Empty assignments are ignored. A manager with `MINGA_NODE_JOIN_TOKEN_FILE` set was
    already refused.
  - `scripts/minga.service` no longer passes `--bind`; a manager reads `MINGA_BIND` from its env file, as before.
    `MINGA_ROLE=worker` now starts a worker with the shipped unit. An older copy of the unit that passes
    `--bind ${MINGA_BIND}` still works for a manager.
- **Fix.** Two managers can no longer delete each other's tenants' bus resources (#203). A tenant record carries a generation, and a create, delete or provisioning step for an old generation is refused with 409, so a paused or retried delete cannot remove the streams of a tenant recreated under the same ID. A manager also sets a tenant's status bucket up again when another manager deleted it.
  - **Upgrade action:** the tenant record gains `generation`, so the state and wire format is now v13. A v12 store migrates in place on open; its tenants keep generation 0. Every node must change together; a v12 node refuses v13 Raft messages. A v13 store cannot be opened by the previous binary: take the backup first.
- **Fix.** A manager restarted after its NATS account JWT was rotated now accepts users from the new signers (#198). In operator/JWT mode the built-in sidecar copied the account JWT into the resolver directory only when the file was missing, so a rotated JWT was ignored and the new users got a NATS authorization violation. The sidecar now replaces the resolver claim when the provisioned JWT is at least as new, and keeps a newer claim written by a revocation push. To rotate, replace the account JWT file and restart the manager.
- **Fix.** Adopting a container whose log FIFOs are only partly present no longer logs a false `log fifo open failed` error for the stream that never existed (#220). A reader is started for each FIFO that is actually on disk and its output published; the absent stream is reported at debug level. If the FIFOs vanish between the check and the open, no empty log ring is registered and no misleading "log readers started" line is logged.
- **Compose `ports` host IPs work again (#162).** A port with `host_ip` (`127.0.0.1:8080:80`, `host_ip:` in the long syntax) is accepted by `minga validate` and published on that node address only. A port without one stays published on every node address.
  - A `host_ip` that is not an IP address is refused when the file loads.
  - `0.0.0.0` and `::` mean every address. An IPv6 address is carried and stored, but the node publishes through IPv4 rules only, so it logs a warning and does not publish that port (it is never widened to every address).
  - One published port and protocol still belongs to one service in the cluster, whatever its `host_ip`.
  - **Upgrade action:** this adds a field to the persisted port record, so the state and wire format is now v12. A v11 store (including 1.3.0-rc.1) migrates in place on open, a port without `host_ip` keeps meaning every address, and a v11 snapshot still imports. Every node must change together; a v11 node refuses v12 Raft messages and assignments, so none can publish a port wider than its `host_ip`. A v12 store cannot be opened by the previous binary: take the backup first.
- **Fix.** Containers resolve a sibling service by its bare Compose name again (#193):
  - v1.3.0-rc.1 broke this. After `minga deploy`, `minga-ctl stack deploy` or any other deploy through the API,
    `db`, `tasks.db` and `db.<stack>.minga.local` did not resolve; only `<stack>.db` did, so connections between
    the services of a stack failed. 1.2.0 resolved the bare name.
  - The manager now sends nodes the bare Compose service name, for every tenant, and nodes register `db`,
    `tasks.db` and `db.<stack>.minga.local` from it.
  - `<stack>.<service>` keeps resolving, so a stack edited to that form on rc.1 needs no second edit.
  - A cluster that ran rc.1: bare names come back on every worker once the manager is upgraded. A worker still on
    rc.1 then stops answering `<stack>.<service>` until it is upgraded too, so upgrade the workers in the same
    window. A 1.2.0 cluster is not affected.
  - As in 1.2.0, two stacks on one node that both have a service `db` share the bare name `db`; rc.1 hid this
    because it answered only to the stack-qualified name (#200).
- **No upgrade action.** The Raft apply rules are versioned (#157, [ADR 0009](https://github.com/lithqube/minga/blob/main/docs/adr/0009-raft-apply-rule-versions.md)):
  - A replicated apply-rule level (1 today, every refusal through 1.3.0-rc.1) decides which refusals the apply
    makes, so a manager rebuilt from the log, or on a newer build, gets the result the cluster committed.
  - Nothing is gated yet and the level stays 1, so there is no step now. The first release that adds an apply
    refusal will say: upgrade every manager, check that none is old, then raise the level once. There is no
    command to raise it yet (#188); a manager that implements a lower level stops at the raise instead of
    diverging.
  - Stores and snapshots written before this keep their meaning: an absent level is 1.
- **Security, no upgrade action.** `minga-ctl change approve` shows what it will apply before it asks (#134):
  - It prints the redacted before and after value of every changed field to stderr, then asks for confirmation.
    Scripts must pass `--yes`.
  - Table and JSON output escape non-ASCII characters, and a proposal image must be printable ASCII.
  - The manager's change-request list accepts an ID filter, applied to the caller's tenant before paging, so a
    proposal outside the newest page can still be fetched for approval.

### Security
- **`minga deploy` and `minga-ctl stack deploy` no longer print env values (#195), no upgrade action.** The deploy plan printed to stdout before each API call now lists env key names only. Values stay available in the Compose file and through the API; none appear in terminal scrollback, CI logs, or shell history.

## [1.3.0-rc.1] — 2026-11-23

Release candidate for 1.3.0, cut for the staging and tenant-isolation runs
that gate the release (see [the release notes](https://github.com/lithqube/minga/blob/v1.3.0-rc.1/docs/release-1.3.0.md)).
It is a pre-release: `releases/latest` still points at 1.2.0. 1.3.0 is tagged
from the same code once those runs pass, and this section becomes `[1.3.0]`.

1.3.0 moves Raft to the managers alone, adds the WireGuard overlay and routing
mesh, bundles nats-server 2.15.3, isolates tenants end to end, adds the
agent egress and usage plane, and adds operator tooling for agents. Read the
[upgrade notes](https://github.com/lithqube/minga/blob/v1.3.0-rc.1/docs/release-1.3.0.md#upgrade-notes)
before upgrading a 1.2.0 cluster: it is one coordinated window, and several
changes refuse to start on settings that used to log a warning.

### Upgrading
- State from 1.2.0 migrates in place to format v11. Upgrade every node in one
  window; nodes of different formats refuse each other. Back up first, and note
  that an older binary refuses a newer store.
- Managers first, then workers (workers stop voting and join as NATS clients).
  The conversion is a Raft write, and 1.2.0 cannot report its voters, so
  export the state and import it into a fresh cluster. A single host may
  convert in place only if the upgraded manager becomes leader on its own and
  accepts a write. The way back is a cold copy of each data directory, which
  has not been rehearsed (see the release notes). Reissue
  manager and NATS route certificates before upgrading; see below.
- A manager refuses to start on a non-loopback API without a token or client
  TLS, on an empty token, and on plaintext Raft off loopback.
- Entries below marked "upgrade action needed" also describe changes between
  unreleased builds of `main`, such as the per-tenant assignment buckets and
  the NATS operator/JWT mode. They apply only to a cluster that ran one of
  those builds; a 1.2.0 cluster gets the end state in one step.

### Changes
- **Security, no upgrade action.** Object names are unique per tenant, not cluster-wide (#129):
  - Services, networks, secrets and configs were keyed by their bare name across the whole cluster. Another
    tenant's name answered 409 "name is already in use" on create, so a tenant could learn that a name was
    taken and claim one another tenant's stack needed. Two tenants could not both have a `web` or a
    `db_password`.
  - A tenant other than `default` now gets the ID `<tenant>.<name>` for what it creates (`acme.web`); the
    `default` tenant keeps bare names. The API accepts a name or an ID and resolves it to the caller's own
    object, so clients and Compose files change nothing. IDs a client reads back are the qualified ones.
  - Another tenant's name is now the same as no name: reading it is 404, creating it succeeds, and a
    service that refers to a network or secret only another tenant has gets the same "not declared" answer
    as for one nobody has. (A secret of another tenant used to be a 404 there; that difference showed that
    it existed.)
  - Nothing existing is rewritten. Objects created before this keep their bare ID, stay owned by their
    tenant and are still found by name, so there is no state migration and the format version stays 11.
    A rolling upgrade is safe: an older manager reads qualified IDs as opaque IDs.
  - Names of a tenant other than `default` must start with a letter or digit and use only letters, digits,
    `.`, `_` and `-`, and the qualified ID may be at most 64 characters, so task IDs stay valid
    container IDs. The `default` tenant is not checked.
  - Node-local secret values of a non-default tenant are provisioned under the qualified ID, the
    `SecretID` the API shows (`acme.db_password`), not under the bare name.
  - Collision corner: a legacy bare ID, or a `default` name with a dot, can equal another tenant's
    qualified ID; the later creation is refused with 409 "name is already in use".
  - `minga-ctl stack rm --with` and `stack deploy --prune` now match a tenant's resources by name as well
    as ID. Before, `--prune` would have taken every service of a non-default tenant's stack for stale.

- **Security.** Deleting a tenant now deletes everything it had on the bus (#132):
  - Before, only the Raft record went. Its audit, log, usage, status and budget streams and buckets, its
    events, its leases and its node-join records stayed, and a tenant created later under the same ID
    reattached them: the new owner read the old owner's audit trail, logs and status.
  - `DELETE /minga/tenants/<id>` now removes, after the tenant leaves Raft, its streams and buckets
    (`MINGA_LOGS_`, `MINGA_AUDIT_`, `MINGA_USAGE_`, `KV_MINGA_STATUS_`, `KV_MINGA_USAGE_`,
    `KV_MINGA_BUDGET_`, `KV_MINGA_ASSIGN_` plus the tenant), its subjects in `MINGA_EVENTS`, its leases, and
    the node-join records naming it in the shared status bucket.
  - If the bus cleanup fails, the call returns 503 and the tenant is already gone. Repeat the `DELETE`: it
    finishes the cleanup (404 only when nothing is left).
  - Creating a tenant is refused (409) while bus resources of that ID exist, so a delete that never ran or
    failed cannot leak into a new tenant. A create that fails after making the resources removes them again.
  - Tenants deleted by an earlier version left their resources behind. Creating one of those IDs is now
    refused until you `DELETE` it, which removes them.
  - The delete request's own audit record is written to the tenant's audit stream and goes with it.

- **Security, upgrade check.** Two networks can no longer hold overlapping subnets, and a network with
  running tasks can no longer be removed (#125):
  - `UpsertNetwork` is refused in the Raft apply, not only in the API, when its subnet overlaps another
    network's, in any tenant. The answer is the same for every tenant and never names the other network.
    A network that already stores its subnet can still be rewritten, so a pair that overlapped before this
    change keeps working.
  - Deleting a network is refused (409) while a running task still holds an IP on it, not only while a
    service names it.
  - The leader no longer gives a network without a subnet the /24 its old tasks use when another network
    already stores it, or when an earlier network in the same pass just took it. It assigns a free /24 and
    logs the network; redeploy its services to move them. Of two old networks whose tasks share a /24, the
    first keeps it. Both were already breaking each other's bridges. Check before upgrading for networks
    that share a subnet; the scheduler logs each pair.
  - `minga state import` refuses a snapshot whose networks overlap, before writing anything.
  - These are apply refusals that older managers do not have, so mixed-version managers can hold
    different state for the same entry (#157). During a rolling upgrade, do not create or delete
    networks until every manager runs this version, and know that the leader also writes subnets by
    itself for any network that has none (networks created before subnets were stored), so finish the
    upgrade promptly.
  - A service on a network that still has no subnet gets no task until the leader stores one, so a task
    never persists without an IP.
  - Removing a stack's services leaves their tasks for the leader's next pass to reap, and a network they
    hold an address on cannot be removed until then. `minga-ctl stack rm --with <network>` now waits up to
    15 seconds for that, instead of reporting the network in use; `DELETE /networks/<id>` still answers 409
    in the meantime.

- **Security.** A task under a required egress policy can no longer reach an upstream resolver through
  the bridge DNS (#136):
  - The bridge DNS answered every name for any task, forwarding names it did not know to the node's
    upstream resolver, so a required-egress task could send data out in DNS queries around the egress
    proxy. It now answers such a task only for local names (services, tasks, `minga.local`); any other
    name gets REFUSED and reaches no upstream, over UDP and TCP.
  - Tasks without a required policy keep recursive DNS. Required-egress tasks lose it: reach outside
    names through the egress proxy, which resolves them on the host.
  - A node restart keeps the confinement: it is rebuilt from the task's egress state file.

- **Security, upgrade action needed: flag day.** Each tenant now has its own assignment bucket (#131):
  - A worker could create consumers of any name, durable ones included, on the one shared
    `KV_MINGA_ASSIGN` stream, and its ACL cannot count them. Filling the stream-wide limit stopped other
    tenants' nodes reading their assignments. Assignments now live in `KV_MINGA_ASSIGN_<tenant>`
    (`$KV.MINGA_ASSIGN_<tenant>.<tenant>.node.<n>.>`), capped at 5,000 consumers, so a tenant's workers
    can fill only that tenant's bucket. Keys are unchanged. Managers create the bucket with the tenant,
    at the cluster's replica count.
  - Workers cannot read assignments across this change. A worker of this version needs a manager of this
    version to have created its tenant's bucket; a worker of the previous version loses its grants when
    its manager's sidecar restarts. Running containers keep running, but no assignment reaches a node,
    so nothing is placed, moved or stopped on it until it is upgraded.
  - Order: stop nothing, upgrade every manager, then every worker. After the managers, a node shows no new
    assignments until it runs this version.
  - Operator/JWT mode, as for the entries below: set every tenant signer's template to the list in
    `worker_permission_template`, copy the `revocations` of the current resolver claim into the account
    claim, then re-sign the account JWT, and push it to every manager's resolver before starting the
    managers. A manager refuses to start with the old template.
  - The old shared `KV_MINGA_ASSIGN` stream is no longer written or granted. It keeps every tenant's old
    assignments, so delete it once every node runs this version (`nats stream rm KV_MINGA_ASSIGN`). Until
    then, and only while no worker runs this version, rolling the managers back works. A worker already
    upgraded reads `KV_MINGA_ASSIGN_<tenant>`, which an older manager never writes, so after a manager
    rollback it gets no assignments until the managers are upgraded again.
  - The 5,000 limit is the most one tenant's workers can fill; a tenant with more than 2,500 nodes
    needs it raised on its bucket.


- **Fix, upgrade action needed.** mTLS and operator/JWT workers get the same NATS grants, and a test keeps
  them in step:
  - Widened grant: mTLS workers can publish task logs. Their ACL now allows any subject under their own
    node's log prefix, `minga.<tenant>.log.node.<n>.>`, instead of one token. The old grant refused every
    task ID, which is `<service>.<slot>.<revision>`. Other nodes' and tenants' log subjects stay refused.
  - JWT workers can publish usage events: the signer template lacked `minga.<tenant>.usage.>`. In both
    modes a node can publish usage for any service of its own tenant, and can reuse a `Nats-Msg-Id`, so
    JetStream may drop a later record with that ID as a duplicate. Other tenants' usage stays refused.
  - A connected worker keeps the grants it authenticated with until it reconnects. Restarting the
    managers restarts their sidecars, which reconnects every worker; on an external NATS server,
    reconnect the workers yourself after updating its ACL or account claim.
  - Both lists drop grants no worker uses: `$JS.ACK.KV_MINGA_ASSIGN.>`, `$JS.ACK.KV_MINGA_LEASES.>` and
    `$JS.API.STREAM.INFO.MINGA_LOGS_<tenant>` in mTLS mode, and the direct `$KV.*` subscriptions in JWT
    mode. Watches deliver to the worker's own inbox.
  - JWT `DIRECT.GET` on `KV_MINGA_ASSIGN` is limited to the worker's task, ingress, net and wg keys
    instead of every key under its node.
  - Operator/JWT mode, once for this change and #130 below:
    1. Stop every manager. While they are down, no node removal or credential reissue can add a
       revocation.
    2. Set every tenant signer's template to the list in `worker_permission_template`.
    3. Copy the `revocations` of the current resolver claim, `<MINGA_NATS_RESOLVER_DIR>/<account public
       key>.jwt`, into the new account claim. Then re-sign the account JWT in
       `MINGA_NATS_ACCOUNT_JWT_FILE`. A claim without them lets removed workers connect until the leader
       republishes. A manager refuses to start with the old template.
    4. Copy that file over the resolver claim on every manager. The sidecar preloads the resolver claim
       only when it is missing, so an existing resolver keeps serving the old template. On an external
       NATS server, push the claim to its resolver instead.
    5. Start the managers. The leader also republishes the revocations stored in Raft onto the claim.

- **Security, upgrade action needed.** A worker can no longer list other tenants' assignment and lease
  keys (#130):
  - On nats-server 2.15.3, `STREAM.INFO` with a `subjects_filter` returns every matching key. The worker
    ACL granted it on the shared `KV_MINGA_ASSIGN` and `KV_MINGA_LEASES` buckets, so a worker could list
    every tenant's nodes, tasks, networks and ingress ports. Workers no longer get that grant, and open
    those buckets without it.
  - `CONSUMER.INFO` on `KV_MINGA_ASSIGN` returned any consumer's config, whose filter subject names
    another tenant's node. Workers no longer get it; their assignment watches recover with
    `CONSUMER.CREATE` alone.
  - Upgrade workers before managers: an older worker still asks for that stream info and cannot connect
    once its manager's sidecar drops the grant.
  - Operator/JWT mode: remove `$JS.API.STREAM.INFO.KV_MINGA_ASSIGN`,
    `$JS.API.STREAM.INFO.KV_MINGA_LEASES` and `$JS.API.CONSUMER.INFO.KV_MINGA_ASSIGN.*` from every tenant
    signer's permission template, re-sign the account JWT and update the resolver claim, as in the
    worker grants entry above. A manager refuses to start with the old template.

- **Security, upgrade check.** One tenant node can no longer stop managers applying the mesh (#127):
  - A manager refuses to register a node whose WireGuard key another node already holds, logs it, and
    proposes nothing to Raft. Raft refuses the same for any new or changed key. The refusal never names
    the holder.
  - Two nodes stored before upgrading with one key can still be updated and drained, but every node skips
    both of them as peers. Before upgrading, check that no two nodes share a WireGuard key, and remove the
    node that copied it.
  - A node applying a WireGuard peer set skips, and logs, only the peers it must not install: an invalid
    key or AllowedIP, or a key or AllowedIP listed under two peers. It applies the rest. Until now one such
    peer rejected the whole set.
  - A peer that `wg` cannot add, for example one whose endpoint does not resolve, is skipped and retried
    with the next assignment instead of aborting every peer after it.

- **Security, upgrade action needed.** Network subnets are confined to the overlay (#124):
  - Creating a network refuses a subnet outside `--overlay-supernet`, inside the node mesh
    `10.200.0.0/16`, or longer than `/28`, with a 400. Snapshot import refuses the same, before it writes
    anything.
  - WireGuard peer sets carry a task address only inside its own network's subnet, from a node and
    network of the task's tenant, and under one peer. A node skips every peer that lists a duplicate
    AllowedIP.
  - A network stored earlier with a subnet outside the supernet stops routing between nodes, and the
    manager logs it once. Before upgrading, widen `--overlay-supernet` on every node to cover any Compose
    `ipam` subnet you use, or recreate those networks inside it.

- **Security, upgrade action needed.** These close audit leads on the shared node CA and on fail-open
  defaults:
  - **Raft accepts only manager certificates.** The Raft server accepts a peer only if its certificate has
    a SAN `minga-manager-<id>`, and the client pins the exact `minga-manager-<id>` of the manager it dials,
    including when it forwards a write. A tenant worker's node certificate comes from the same CA with the
    shared `minga-node` SAN, and until now it was accepted for `ClientWrite`. Reissue any manager
    certificate that lacks `minga-manager-<id>` with `minga tls issue-node --role manager` before
    upgrading.
  - **A manager refuses to start** in three cases that used to log a warning:
    - The Docker API is on a non-loopback bind (the default is `0.0.0.0:2375`) with no `--api-token` and
      no API client TLS. This is ADR 0005 §4.
    - `--api-token` / `MINGA_API_TOKEN` is set but empty. The API also no longer accepts an empty
      configured token, which `Authorization: Basic Og==` used to satisfy.
    - Raft is plaintext on a non-loopback `--bind`.
  - **The NATS route CA must be its own.** A manager refuses a `--nats-cluster-ca` that shares a
    certificate with `--nats-client-ca` or directly issued it (or the reverse). Worker certificates
    chain to the client CA, and a route peer bypasses per-tenant JWT permissions.
  - **NATS routes need a route certificate.** Sidecar routes now accept an inbound peer only if its
    certificate carries the SAN `minga-nats-route`, so a certificate that merely chains to the route
    CA is refused. **Breaking:** reissue every `--nats-cluster-cert` with `minga tls issue-node
    --role manager` from the route CA, which now adds that SAN; a manager refuses to start with a
    route certificate that lacks it.
  - **The templates are updated.** `scripts/minga.env.example` documents `MINGA_API_TOKEN`.
    `talos/single-node.yaml` now runs the API from the manager with the token and drops the retired
    `minga api` container and its phantom Raft peer.
- `minga-ctl info` reports the client build separately from the server version,
  build revision and persisted Raft membership. `minga-ctl doctor` adds
  read-only readiness, bus, inventory and task findings; its optional support
  bundle is a new local mode-0600 JSON file and omits credentials, sensitive
  paths, resource identifiers and raw task errors.
- The cluster diagnostics endpoint reports the persisted state format. `minga-ctl
  upgrade preflight --to v1.3.0` compares known release metadata with the
  running server and emits a read-only Raft membership/quorum, API-context
  security, backup, NATS, tenant, coordinated upgrade and rollback plan.
  Unknown formats or releases fail closed, and so does any blocking check that
  could not run (for example unreadable Raft diagnostics): it exits non-zero.
  It does not stop, restart, migrate or wipe cluster state.
- `minga mcp serve` exposes fixed tenant-scoped reads over HTTPS/mTLS and an
  agent-only `request_change` proposal tool for deploy-image, scale, rollback
  and stop. `minga-ctl change list|approve|reject` uses tenant-scoped mTLS;
  listing requires a viewer role and decisions require a distinct deployer/admin
  role presented as a certificate; a token cannot decide. Approval runs the
  same placement and secret admission as a service update, then atomically
  applies the reviewed state in Raft. Each request carries the exact diff of
  every spec field it changes, with environment values shown as `<hidden>`
  and their changed keys listed. Scale and stop refuse global services. Requests
  expire after 15 minutes. A tenant holds at most 32 open and 256 total
  requests; the oldest decided or expired ones are dropped first, and removing
  a tenant removes its requests. State/wire format is now v11.
- Removing a network that a service, or a rollback revision it keeps, still
  uses now returns 409, as Docker refuses a network in use. Remove the service
  first. A service write that adds a network or secret another tenant owns is
  refused in the Raft write itself.
- `minga validate` and `minga deploy` reject Compose `deploy.labels` before API
  writes instead of silently dropping those labels.
- `minga-ctl` gains `manager`, `node`, `network`, `config`, `task`, `info` and
  `version` commands over the existing API, including Raft manager
  add/remove and node drain and labels.
- The API now reports a draining node as `Spec.Availability: "drain"` instead
  of always `"active"`, and `minga-ctl node update` stops if the node changed
  between its read and its write.

- Tenant egress routes no longer follow redirects or system proxies and
  refuse loopback, link-local, private, shared (`100.64.0.0/10`),
  `0.0.0.0/8`, unspecified and multicast destinations, including through
  NAT64 (literal or resolved), unless `--egress-allow-cidr` allows
  them.
- Egress budget admission reserves an upper bound and settles it to the
  provider's counts, so concurrent requests are not admitted against the
  same balance: the request body's byte length bounds the input, plus the
  `max_tokens` cap, and a request without one holds the rest of a limited
  budget until it settles. Admission is the guarantee: an uncapped response
  can still overrun the balance, so a hard limit needs an output cap. A
  reservation settles only against the budget registration that issued it,
  so re-registering a workload mid-stream leaves the replacement's balance
  untouched, and holds are kept exact so releasing one never frees another.
  A routed-egress container left from a previous worker process is never
  adopted with its lost token; a failed stop is retried by container ID on
  every pass, even after its assignment is removed, and the task restarts
  only once the old container is gone. A failed container inventory no
  longer looks empty: routed containers do not start in that pass. Upstream error
  bodies are buffered (64 KiB) and redacted whole instead of streamed;
  non-streamed bodies are capped at 32 MiB; a failed body read is charged
  like a transport error; streams have an idle timeout and keep draining
  after a client disconnects; a client that stops reading for the idle
  timeout is cut off (its body ends in an error, never a clean end) while
  the upstream is drained and the reservation settles. Usage is read from the top-level JSON field
  (streamed keys are matched after JSON unescaping, like buffered ones, and a
  provider-reported model over 256 bytes is replaced by the requested one),
  cache keys carry a route revision (with a per-process keyed fingerprint of
  the route credentials, so a rotated credential never serves the old
  account's entries) and the forwarded `accept`, `anthropic-version` and
  `anthropic-beta` values, the key is a SHA-256 digest that also covers the
  `x-minga-customer` value and the request body (a 64-bit FNV body hash let
  one end customer craft a prompt that collides with another's), the cache
  is bounded by bytes, usage publication is bounded and retried (an event
  dropped after its retries counts in
  `minga_agent_usage_events_dropped_total`), and customer, model and route
  names are capped at 256 bytes. `EgressProxy::with_event_bus` now returns a
  `Result` and works after `router()` was called.
- The worker egress proxy is opt-in: `--egress-bind` has no default, so a
  worker without it no longer takes port 8080. Port 0 is refused; tasks use
  the bind's port on their bridge gateway. On Linux an nft table closes the
  port to everything but loopback and task bridges; it is installed after the
  socket binds and before it serves, and removed on shutdown, on a failed
  start, and at start-up without a proxy. Only workers with a wildcard bind
  (`0.0.0.0` or `[::]`) carry the reserved `com.minga.egress.proxy=true`
  label, which placement requires for services with egress routes; a
  loopback bind serves host-local agents only.
- Required-egress nft rules now match what the inet hooks see under
  `br_netfilter` (the bridge plus the task's guarded source address), so they
  block routed and same-bridge traffic; a real-kernel test covers it. A
  bridge-family rule on the task's own bridge ports drops every frame other
  than IPv4 and ARP, so a container with `CAP_NET_RAW` cannot send IPv6 to
  the host, its peers or past the forward hook. The old rules are replaced in
  the same nft transaction. A failed removal of a table that still exists is
  returned and keeps the task's network state, and the node retries that
  teardown on every supervisor tick until it succeeds; a task without egress
  tables never fails to start on an nft that lacks a family it does not use. The task
  network state file is replaced through a temporary file, so a failed write
  never truncates the records rollback needs to remove its port mappings.
  A container start that fails after its network was set up (image load,
  snapshot, log FIFOs, OCI spec) now tears that network and its egress
  rules down instead of leaving them for a retry that may never come.
- Routed containers and `http` agents register a budget in the proxy's
  tracker before they start, so their first request is no longer refused with
  429. Egress policies carry no token budget yet, so routed containers are not
  token-limited; agents use `token_budget` per run.
- WASM agent egress tokens carry the assignment's tenant and service instead
  of the default tenant and the task ID.
- After a worker restart, routed-egress containers are restarted with a fresh
  token instead of adopted. A stopped task's token is revoked once its task
  is deleted, even if container cleanup then fails.
- A required egress policy with no routes is refused at start instead of
  falling back to the node's legacy upstream.
- An `x-minga-agent` service that declares `x-minga-egress` is refused at
  admission (Compose, Docker API create and update, state import): agent
  egress tokens carry no route policy, so the agent would otherwise run
  without the declared routes and model allow-list.
- NATS usage queries read the tenant's retained usage records and filter
  them by event time; the JetStream start-time cutoff used storage time, so a
  worker clock ahead of the server hid qualifying events.
- `minga state import` validates each service's egress policy, rollback
  targets included, with the same rules as Compose `x-minga-egress` and the
  `minga.egress` label, so an import can no longer store a policy that
  deploy refuses.
- The Docker API carries a service's egress policy in the `minga.egress`
  label (JSON, validated like Compose `x-minga-egress`), so `minga deploy`
  keeps `x-minga-egress`. An update without the label keeps the stored
  policy. Every secret ID in an egress route must belong to the caller's
  tenant on create, update and state import; another tenant's is a 404.
- Egress route names are capped at 256 bytes.
- Service and task egress policies are persisted in state format v10. Format
  v10 migrates v2 through v9 state and Raft logs and accepts v9 snapshots;
  records written before v10 have no egress policy. Worker assignments carry
  the format byte, so a v9 worker refuses a v10 task instead of running a
  required-egress workload without its policy: upgrade every node together.
  Importing a v9 snapshot discounts each service write by its re-encoding
  growth, as for v8.
- The built-in NATS sidecar's JetStream file store cap rose from 1GB to 8GB
  (not preallocated). It shares the data volume with Raft and containerd, so
  size that volume for it. Startup validation of a tenant signer's permission
  template now also rejects duplicated entries that stand in for a missing one.
- WASM agents share one node runtime and a bounded SHA-256 module cache. Epoch
  interruption stops guest execution at its configured timeout; linear memory
  is capped by the configured limit (64 MiB by default), with one memory, one
  table of at most 100,000 elements and one instance per run. Modules over
  16 MiB are refused and compile off the async runtime; concurrent runs are
  bounded by CPU count. Input is no longer truncated to `output_limit`.
  Wasmtime 50 raises the workspace MSRV to Rust 1.97.
- Nodes refuse WASM sandboxes whose `timeout` exceeds 300 s, `memory_limit`
  512 MiB or output limit 1 MiB, instead of running them. Output longer than
  the limit, a negative output length or one past guest memory now fails the
  run rather than being truncated. Time spent waiting for a run slot counts
  toward the timeout, and a run abandoned by its caller still stops at its
  deadline. A node holds at most 256 live sandboxes, compiles at most one
  module per CPU at a time, and sandbox ids are random.
- Agent Compose specs can declare explicit environment, clock, random, stdio
  and HTTP grants plus read-only directory grants. Nodes validate these against
  `--agent-dir-root` and egress configuration. State format v9 migrates v8
  state and Raft logs and accepts v8 snapshots; cluster wire upgrades must be
  coordinated. WASI access remains in later sandbox steps, so grants are
  validated but not yet enforced in the sandbox. Agents stored before v9 with
  an `env` map receive the `env` grant. The egress proxy token is now issued
  only with the `http` grant. Importing a v8 snapshot discounts each service
  write by how much the tenant's imported services grew on re-encoding, so a
  tenant at its `desired_state_bytes` quota can still import its own data;
  the quota itself is never changed.
- Agent grant review fixes. A pre-v9 snapshot whose agents (including
  `previous`) carry capabilities other than the v8 migration's `env` grant is
  refused, so a caller-chosen `format_version` can no longer store bytes
  outside the tenant quota. `minga state import` runs the deploy-time agent
  checks, and in v9 snapshots an omitted or null `capabilities` means no
  grants, as in the `minga.agent` label. Unknown keys in agent specs,
  capabilities and directory grants are refused. Agents may declare at most
  64 directory grants with paths up to 4096 bytes. `--agent-dir-root` now
  grants only `<DIR>/<tenant-id>/` to the node's tenant, so existing grants
  directly under a root must move into the tenant's subdirectory.
  `MINGA_EGRESS_URL` reaches the sandbox only with the `http` grant.
- The bundled NATS server moves from v2.10.22 to v2.15.3. External NATS is
  tested on v2.14.10 and v2.15.3; managers warn when JetStream `api.level` is
  below 4. A 2.10.22 store was verified through a direct upgrade to 2.15.3
  and back to 2.10.22, preserving the tested assignment, status, lease and
  log data. A three-server rolling upgrade also kept KV reads and log tails
  working after each replacement.
- The 50,000-consumer KV limit is applied only on API level 4 or newer.
  During mixed-version NATS rollouts, rejected updates are logged and retried
  when managers reconnect after the server upgrade.
- TLS NATS clients may authenticate with an owner-only user JWT `.creds` file
  selected by `MINGA_NATS_CREDENTIALS_FILE`. Credential files require TLS,
  cannot be combined with token auth, and their contents are never included
  in errors. The built-in sidecar can use operator/JWT authentication with
  `MINGA_NATS_OPERATOR_JWT` and `MINGA_NATS_RESOLVER_DIR`; mTLS remains required.

- Desired-state resources now record `tenant_id`; legacy resources belong to
  `default`. Tenant definitions, quotas and cluster-operator CRUD are persisted
  through Raft. Format v5 migrates v2/v3/v4 state and Raft logs, imports
  v2/v3/v4 portable snapshots, and requires a coordinated cluster upgrade.
- API clients identify their tenant in the client certificate: `minga tls
  issue-client` sets the caller (`CN`), the role (`OU`) and the tenant (`O`),
  and managers can require API mTLS with a dedicated client CA. Workload
  routes and their nested responses are filtered by tenant, so a foreign
  service, network, secret or config returns 404 rather than 403. Tenant
  CRUD, node inventory, cluster info and cluster health or metrics routes need
  a cluster operator (`O=*`, or the configured API token), and an `O=*`
  certificate gets no tenant workload access. A certificate without `O` maps
  to `default` only while `default` is the sole tenant.
- Tenant nodes carry `tenant_id` in their identity and use tenant-first NATS
  subjects, lease and assignment keys. Worker credentials are scoped to one
  tenant and node; workers cannot publish shared lifecycle events or audit
  records. Per-tenant status, logs and audit streams are isolated from
  manager-only shared assignments and events.
- NATS operator/JWT mode uses tenant-scoped signing keys. Removed worker users
  are revoked in the account claim, and revoked public keys persist in Raft
  tenant state (format v8 migration).
- Upgrading to tenant-first bus names resets task status and restart counts:
  managers purge the old untenanted `node.<id>.…` status and assignment keys
  on start, and desired state is rebuilt from Raft. An existing
  `MINGA_EVENTS` stream moves to the new subjects automatically.
- Tenant JetStream byte and age quotas apply to each tenant's logs, audit,
  status, usage and budget resources. Tenant audit is available at
  `/v{version}/audit`; cluster operators can read active tenants at
  `/minga/audit`.


- Existing Compose stacks with short-syntax ports now publish on every node
  by default. Managers project live backends through node-scoped bus
  assignments, and workers balance traffic with iptables DNAT/SNAT.
  `mode: host` retains node-local publishing; conflicting ingress ports return
  HTTP 409.

- Supervisor lifecycle, restart counts and failure details now live in
  `MINGA_STATUS`, not Raft. Scheduler rollouts and Docker API task views merge
  bus actual state with Raft desired state.
- Leaders project task and network assignments into replicated `MINGA_ASSIGN`
  KV. Workers consume those assignments and no longer open a Raft state store;
  node status and lease writes are scoped to each worker identity.
- Managers can join and leave Raft at runtime through admin-token-protected
  membership endpoints. Manager sidecars can form a route-TLS NATS cluster;
  `minga migrate-v1` previews the voter set before applying the conversion.
- Phase 12 is live: only managers vote in Raft; workers receive assignments,
  leases and task status over identity-scoped JetStream mTLS. Managers can join
  and leave through the authenticated API, which now runs in `minga manager`.
- T1–T3 live proofs covered manager restart, worker partition/rejoin, zero
  workers, runtime worker join, manager failover and membership changes. A
  real v1.2.0 cluster migrated with its service and running container intact;
  the upgraded worker adopted the same task after joining as a bus client.
  See [supported topologies](docs/topologies.md) for evidence and limits.
- Cross-node task networking uses leader-projected WireGuard peer sets, per-task
  `/32` routes and network isolation. OrbStack Ubuntu 24.04 T2/T3 live proofs
  exercised NAT worker relays, manager relay failover, cross-network isolation,
  anti-spoofing, Traefik Swarm-provider routing and ingress publishing.
  Bidirectional task HTTP passed after relay handshakes re-established.
  Relays decrypt and re-encrypt traffic and can inspect container payloads.
  Manager rejoin after test credential updates failed with an NATS
  authorization violation and needs release validation; T4 scale is untested
  and `MINGA_LOGS` remains single-replica. See
  [supported topologies](docs/topologies.md) and
  [benchmark](docs/benchmark.md#wireguard-multi-node-live-proof-2026-11-18).
- Network subnets are allocated by the Raft leader from the configurable
  `--overlay-supernet`; overlapping explicit IPAM ranges and unsupported
  network `driver_opts` fail loudly (`encrypted` remains a no-op).
- Node registration now advertises a node-local WireGuard public key and
  optional reachable endpoint. Each node persists its private key at
  `<data_dir>/wg.key` with mode `0600`; `--wg-listen`, `--wg-endpoint` and
  `--wg-mtu` provide per-node interface settings. The interface helper leaves
  `minga-wg0` absent when the peer set is empty; `minga net` no longer accepts
  or prints per-network WireGuard ports.
- NAT-isolated workers without a direct path relay overlay traffic through the
  lowest-ID healthy manager. Multi-node managers require a reachable
  `--wg-endpoint`; relays decrypt and re-encrypt traffic and can inspect
  container payloads.

## [1.2.0] — 2026-11-13

Security fixes from a source audit of 1.1.1: the twelve P1 leads (eleven fixed
in code, and a startup warning for plaintext Raft), plus the lower-priority
leads that share their root causes. Several change behaviour
that worked before; read the [upgrade notes](https://github.com/lithqube/minga/blob/v1.2.0/docs/release-1.2.0.md#upgrade-notes)
before upgrading. 1.1.1 was prepared but not tagged, so its fix ships here.
It was published first as the release candidate `v1.2.0-rc.1` (2026-11-12),
from the `release/1.2.0` branch.

### Upgrading
- State from 1.1.0 is kept as is: the persisted format is unchanged (format 2),
  so no wipe or migration is needed. Upgrade every node together.
- A Raft TLS key readable by group or others is refused at start; `chmod 600`
  it. `minga tls` now writes keys 0600 in 0700 directories.
- A task whose published port is reserved by the node (53, the Raft, metrics
  and egress ports, the NATS sidecar's 4222 and 8222) or already has a host
  listener fails to start with `port N is in use on this node`.
- With no API token, a request carrying an `Origin` header, or a `Host`
  that is a DNS name other than `localhost` or `*.localhost`, gets 403. Set
  `MINGA_API_TOKEN` on any API that is reachable off loopback.
- `minga-ctl stack deploy` through an ssh context needs a token.

### Security
- Owner-only files: `--data-dir` is tightened to 0700 and the redb files to
  0600 at start; the NATS sidecar directory is 0700 and its `server.conf`
  0600; `install.sh` creates `/etc/minga` 0700 and `minga.env` 0600.
- The API token never leaves through a proxy or a redirect: `minga deploy`
  and `minga state` ignore proxy variables and do not follow redirects, and
  `minga-ctl` removes proxy variables from the `minga deploy` it runs.
- Task networking: a task cannot reach services the node binds on
  `127.0.0.1`, and traffic between two stacks' bridges is dropped, while
  published ports stay reachable through the node address.
- Containers get Docker's default masked paths (`/proc/kcore`,
  `/proc/keys`, `/sys/firmware` and others) and read-only paths
  (`/proc/sys`, `/proc/sysrq-trigger` and others), and the deny-all device
  rule is set even without CPU or memory limits.
- A bus Assign only starts a task that Raft assigns to the node, always from
  the Raft spec. On start the supervisor adopts running containers Raft
  still assigns to it, and removes the Minga containers (those labelled with a
  task ID) that Raft no longer assigns to it, running or exited, with their
  network, DNAT rules, snapshot and staged secrets. An assigned container that
  has exited is left for reconcile to restart or replace.
- The API, metrics and egress listeners close a connection that sends no
  request head within 10s and cap concurrent connections at 1024. The Raft
  RPC server times out the TLS handshake (10s) and each read (60s), and caps
  connections at 512.
- A Raft bind off loopback without `--raft-tls-*`, and an API bind off
  loopback without a token, log a warning at start.
- Release workflow: every action is pinned to a commit SHA, jobs get the
  least permissions they need, checkouts do not keep credentials, and
  rustup is a pinned, checksum-verified download.

### Known limits
- Raft without TLS off loopback still starts, with a warning. Use
  `--raft-tls-*` on every multi-node cluster.
- There is no seccomp profile yet.

## [1.1.1] — 2026-11-12

A fix for relative bind mounts, found on a staging node running 1.1.0. The
[1.1.0 upgrade notes](docs/release-1.1.0.md#upgrade-notes) apply when
coming from 1.0.2; from 1.1.0 no wipe is needed.

### Fixed
- `minga deploy -c compose.yaml`, the default, left relative bind-mount
  sources such as `./config/app.yaml` unresolved, because the file name has
  no directory part. The node then resolved them against its own working
  directory: a manager started from the project directory found the file,
  one started by systemd failed with `failed to fulfil mount request: ...
  no such file or directory`. They now resolve against the current
  directory. The code was the same in 1.0.2, so this is not a 1.1.0
  regression.

### Changed
- The API refuses a bind mount whose source is not an absolute path,
  whatever the client, instead of storing a path the node would resolve
  against its working directory. Services stored with a relative source by
  an earlier version fail to start as before; redeploy them.

## [1.1.0] — 2026-11-12

Single-node production fixes from the
[production-readiness plan](docs/production-readiness-plan.md): state that
survives later upgrades, backup and restore, image pulls through containerd's
own API with credential helpers, published ports that behave, and task
failures that explain themselves. See
[docs/release-1.1.0.md](docs/release-1.1.0.md) for verification status and
upgrade notes.

### Upgrading
- **One last wipe.** State written by 1.0.2 or older is refused at start
  with `written by minga 1.0.2 or older ... remove raft_log.redb and state.redb`.
  Remove `raft_log.redb` and `state.redb` from each role's `--data-dir` on
  every node (not the whole directory: with default paths it also holds
  secret values, named volumes and agent modules), upgrade every node
  together, and redeploy. Later upgrades keep state when they only add
  fields.
- Credentialed image pulls need containerd 1.7 or newer.

### Added
- Backup and restore of desired state: `minga state export [-o FILE]
  [--force]` and `minga state import FILE [--overwrite]`, over
  `GET`/`POST /v1.41/state`. The export holds services, networks, volumes and
  secret and config references; not nodes, tasks or secret values. Files are
  written 0600 and an existing file is not replaced without `--force`.
  [docs/backup.md](docs/backup.md) covers what else to copy.
- A failed task records why: `last_error` (one line, credentials scrubbed)
  and `last_exit_code`, kept while the task restarts. The Docker API returns
  them in `Status.Err`, `Status.Message` and `ContainerStatus.ExitCode`.
  `minga-ctl service ps` and `stack ps` gain an `ERROR` column and a hint
  when tasks are down; new `minga-ctl service inspect`.
- Docker credential helpers: `credHelpers[host]`, then `credsStore`, then
  inline `auths`. A configured helper that is missing or fails is an error
  that names it.
- `minga image pull --containerd-socket`.
- Supplementary groups: a named user gets the groups that list it in the
  image's `/etc/group`.
- The Docker API maps `ContainerSpec.Hosts` to `extra_hosts` and back.
- `minga-ctl`: `remote_token_file` may be an env file with a
  `MINGA_API_TOKEN=` line; `stack deploy --help` says that `minga` runs on
  the workstation, with the macOS install command.

### Changed
- Persisted state, Raft log entries and Raft messages are versioned JSON
  (format 2) instead of bincode. Each redb file stores a `format_version`
  marker; data without one, or from a newer format, is refused with a
  message that says why. Rules for changing a persisted type are in
  `crates/minga-state/src/codec.rs`.
- Image pulls go through containerd's Transfer API on the configured socket.
  The credential is never on a command line; the daemon pulls, so its
  network and CA trust apply. On containerd older than 1.7, anonymous pulls
  fall back to `ctr --address <socket>` and credentialed pulls fail with a
  message naming 1.7.
- A bare numeric `user:` listed in the image's `/etc/passwd` runs with that
  user's primary group instead of gid 0, as Docker does.
- A task with `extra_hosts` but no network attachment fails to start
  instead of silently skipping them.
- A Docker `config.json` that exists but is not valid JSON is an error
  instead of being ignored.

### Fixed
- Published ports redirected any traffic to the published port number,
  so a task calling a remote host on a port published on the node (for
  example outbound HTTPS while 443 is published) reached the local task.
  The DNAT rule now matches node addresses only.
- Host-local access to published ports (`127.0.0.1:<port>`, the node's own
  address) and a task reaching a published port through the node's address
  (hairpin) now work.
- A failed image pull or user lookup left the task's network namespace
  behind; teardown also removes the task's `/etc/hosts` file.
- `minga-ctl stack deploy` without a `minga` binary replaced the saved
  rollback target before failing.
- `minga-ctl --debug` printed the harmless macOS ssh notice
  `setsockopt TCP_NODELAY` for every connection.

### Known limits
- A Transfer pull on containerd 1.7 cannot reach a plain-HTTP registry;
  serve TLS with a CA the node trusts.
- Identity tokens are sent as basic credentials; token refresh is not
  implemented. Only stub credential helpers were tested, not real ones.
- The runtime reports exit codes only, so a signal is inferred from
  128+N and an OOM kill reads as `killed by signal 9`. Agent tasks record a
  reason only for a failed start. Credential scrubbing works by shape.
- `minga state import` skips placement checks and updates existing
  networks, volumes and references even without `--overwrite`.
- Some start failures after network setup (image load, snapshot prepare,
  log FIFOs) can still leave a network namespace behind.
- Nodes of one cluster must run the same version.
- API roles, server-side audit and server-side revisions are designed in
  [ADR 0005](docs/adr/0005-api-identity-and-roles.md) (Proposed), not
  built. `minga-ctl` is not in the release archive.

## [1.0.2] — 2026-11-12

Compose and staging fixes from the first real-world deploy, private-registry
pulls, and the `minga-ctl` companion CLI. See
[docs/release-1.0.2.md](docs/release-1.0.2.md) for verification status and
upgrade notes.

### Added
- `minga-ctl`, a companion CLI (new crate `crates/minga-ctl`, binary
  `minga-ctl`): named contexts, `stack`, `service` (scale, update, rollback
  from a local revision, logs), `secret`, `image`, `health`, `metrics` and
  `registry login/logout/list`. Remote contexts go over the system `ssh`
  client only; the API token is read from the node and never stored on the
  workstation; secrets travel on stdin; changes append to a local audit log.
  It is not in the release archive: `cargo install --path crates/minga-ctl`.
  Design and trust model: [docs/minga-ctl-plan.md](docs/minga-ctl-plan.md).
- Compose `env_file` (string or `{path, required}` entries), merged under
  `environment`, which wins on conflicts.
- Compose `extra_hosts`, written to a per-task `/etc/hosts`. `host-gateway`
  is the host's address on the task's bridge, resolved on the node.
- Named users: `user:` (and an image's `USER`) may be `name[:group]`,
  resolved from the image's own `/etc/passwd` and `/etc/group` at task
  start. A name with no group takes the user's primary group.
- Private registries: image pulls (automatic and `minga image pull`) read
  inline `auth` entries from `$DOCKER_CONFIG/config.json`, else
  `~/.docker/config.json`. Docker Hub's `https://index.docker.io/v1/` key
  matches `docker.io` images.
- The API accepts its token as the HTTP Basic-auth password (any username)
  as well as `Authorization: Bearer`, so Traefik's Swarm provider can
  authenticate.
- Relative bind-mount sources are joined to the compose file's directory.

### Fixed
- A string `command` or `entrypoint` (plain or folded `>`) ran as a single
  argv entry. It is now split with shell quoting, as Compose does; an
  unterminated quote fails the deploy.
- Image pull no longer runs `ctr images unpack`, which containerd 2.2
  removed. `minga image pull` failed outright on Ubuntu 24.04.
- Stopped or orphaned containerd tasks are purged when the supervisor
  starts, so a restart no longer needs a manual `ctr tasks delete`.
- `extra_hosts: host-gateway` resolved to the host's default route, which on
  most VMs is the upstream router rather than the host.

### Changed
- The persisted service and task layout gained `extra_hosts`. State written
  by 1.0.1 does not decode: clear `--data-dir` and redeploy, upgrading every
  node together.

### Known limits
- Registry credential helpers (`credsStore`, `credHelpers`) are not read.
  `ctr` receives credentials on its command line, visible in `ps`.
- Supplementary groups from the image's `/etc/group` are not applied.
- `extra_hosts` takes effect only for tasks with node networking.
- `minga-ctl` has been tested against stubs and test API servers, not
  against a real node over SSH. Its rollback covers only changes made by
  `minga-ctl` on the same workstation.

## [1.0.1] — 2026-11-11

Release contents prepared for `1.0.1`. Includes the `0.1.0` entry below
plus the changes here. `0.1.0` was never tagged; this release is numbered
`1.0.1` by maintainer decision. Publishing requires the `v1.0.1` tag. See
[docs/release-1.0.1.md](docs/release-1.0.1.md) for verification status and
installation details.

### Added
- Rolling updates. A changed service spec now replaces its running tasks,
  honoring `update_config` (`order`, `parallelism`, `delay`, `monitor`,
  `failure_action`). Task IDs carry a spec revision
  (`{service}.{slot}.{revision}`). A service with a published port is always
  `stop-first`. `failure_action: rollback` restores the previous spec when a
  replacement restarts or fails before the monitor window ends, using the
  restored spec's own `update_config`, or its `rollback_config` when the
  service sets one (parsed from Compose `deploy.rollback_config` and the Docker
  API, and kept across a rollback).
- Healthcheck enforcement. A task with a healthcheck stays `Starting`, out of
  DNS, until its first probe passes, and is killed after `retries` straight
  failures so the restart policy takes over.
- Image pull. A task whose image is missing from the `minga` containerd
  namespace pulls and unpacks it with `ctr` (300s pull and 120s unpack
  timeouts) instead of failing. `minga image pull <ref>` does the same by
  hand.
- `update_config` and `rollback_config` reject unknown values the same way on
  the Compose and Docker API paths.
- `node.role` placement constraints.
- Compose `user` (numeric `uid[:gid]`) reaches the container.
- `minga secret put` provisions the node-local store from stdin;
  `talos/provision-secret.yaml` runs it on Talos.

### Fixed
- `minga secret put` removes a stale temp file, cleans up after a failed
  write and leaves the mode of an existing store directory alone. A
  non-numeric Compose `user` is rejected when the service is translated
  instead of failing every start after a stop-first update removed the old
  task. `iptables` calls on the task setup path wait for the xtables lock.
- Containers could not reach anything off their bridge: there was no SNAT.
  Each network now gets a `MASQUERADE` rule and `FORWARD` accepts.
- A service whose own tasks filled a node was evicted by its own placement.
- The restart policy was bypassed: any task not tracked as running was
  restarted on the next pass, ignoring backoff, `max_attempts` and
  `condition: none`. A crashed task also stayed `Running`. Tasks now end
  `Failed` or `Stopped`, and show `Starting` while being retried.

### Known limits
- Image pull runs `ctr` as a subprocess: anonymous registry access only, and
  it ignores `--containerd-socket` (it uses `ctr`'s default socket). Preload
  images from private registries. Not exercised against a real registry or
  on Talos for this candidate.
- A named image `USER` (anything but numeric `uid[:gid]`) is still refused.

### Upgrading
- The cluster state and Raft log are bincode-encoded and their record layouts
  changed, so state from an earlier build does not decode. Clear `--data-dir`
  and redeploy. No tagged release has shipped the old layout.

## [0.1.0] — 2026-11-03

First published production-shaped release: a single binary an operator can
install on real hardware and run a Compose stack on, with secrets, logs and
TLS handled honestly. The seven initial release gates were verified by
execution on macOS and OrbStack Ubuntu (containerd 2.2.1), per
`.planning/STATE.md`. This entry also includes subsequent fixes merged before
the first tag; no earlier build was tagged or published.

### Security
- The LLM egress proxy no longer trusts the self-asserted `X-Minga-Workload`
  header. Each agent run gets a per-sandbox token (`MINGA_EGRESS_TOKEN`,
  sent as `X-Minga-Sandbox-Token`) that the node mints and revokes when the
  run ends. Requests without a live token get 401, and a workload header
  that contradicts the token gets 403. `minga egress` prints the token it
  mints for `default` at startup. Breaking for direct proxy clients.
- Agents hold no provider credentials. `--egress-credential <secret-id>`
  (`--credential` on `minga egress`) loads the key from the node secret
  store, and the proxy injects it as `Authorization: Bearer` or `x-api-key`
  (`--egress-credential-header`). Credential headers the client sends are
  dropped; only `accept`, `anthropic-version` and `anthropic-beta` pass
  through. The key is redacted from proxy errors and upstream error bodies.

### Fixed
- `minga deploy` kept neither `deploy.restart_policy` nor `x-minga-agent`:
  the Docker-API round trip reset the restart policy to its default (and
  always reported `any`), and rejected agent services for having no image.
  Both now reach state; the agent spec travels as the `minga.agent` label.
  A service created without a restart policy now restarts on any exit, as
  in Docker; sub-second restart delays round up to one second.
- `/readyz` always answered 503. It now reflects a known Raft leader (and,
  on nodes, a reachable bus).
- Metrics were registered but never updated. Task starts/stops/restarts,
  running tasks, scheduler reconcile duration and placements, Raft
  leadership and bus publish latency now move.
- A lease renewal could undo an operator's drain that landed between its
  read and its write. Renewal is now one atomic Raft command, and it never
  recreates a node record that was removed.
- A bus message that could never be handled redelivered forever, and ack
  failures were silently dropped. Every explicit-ack JetStream consumer now
  stops after 5 deliveries (backoff 30s, 1m, 2m, 5m); a payload that does
  not decode is terminated with its decode error as the reason, and failed
  acks are logged. JetStream has no dead-letter queue, so its
  `MAX_DELIVERIES` and `MSG_TERMINATED` advisories are kept in a new
  `MINGA_DEAD_LETTERS` stream (7 days, 64 MiB). The advisory holds the
  stream sequence, not the body; the body survives only while the source
  stream retains it. `minga_bus_dead_letters_total{topic,reason}` counts
  messages this node dead-lettered.
- Short image references (`nginx:1.27`, the form Compose files habitually
  use) never started: containerd keys images by fully-qualified reference
  (`docker.io/library/nginx:1.27`), and Minga looked up and created with
  the raw string. References are now normalized to the Docker fully
  qualified form before the presence check and container creation; the
  original string is kept on the `minga/image` container label.

### Added
- High-availability NATS: `--nats-url` takes a comma-separated seed list
  (`MINGA_NATS_TLS_SERVER_NAME` a matching list of names), and
  `--nats-replicas` (`MINGA_NATS_REPLICAS`, 1–5) keeps that many copies of
  the command, event and dead-letter streams and the status and lease
  buckets. Replicas only go up: a node left at the default of 1 never
  lowers them, and the KV buckets are no longer reset on every connect.
  Logs stay at one copy. The client talks only to the servers it was
  given, not ones a server advertises. The built-in sidecar is still a
  single server, so replicas above 1 need `--nats-url`.
- `--metrics-bind` (`MINGA_METRICS_BIND`) on `minga manager`/`minga worker`
  serves `/metrics`, `/healthz` and `/readyz`.
- JSON logs on stderr for `manager`, `worker` and `api`; level from
  `MINGA_LOG_LEVEL`, then `RUST_LOG`, default `info`.
- Release archives bundle `nats-server` (verified against pinned upstream
  checksums) with its Apache-2.0 license, and the release publishes
  `SHA256SUMS`; `install.sh` verifies the checksum, installs both binaries,
  creates a missing `MINGA_PREFIX`, and installs the licenses under
  `share/minga`.
- The release workflow pushes a multi-arch image (`linux/amd64`,
  `linux/arm64`) to `ghcr.io/lithqube/minga`, built from the same binaries
  as the archives and tagged `vX.Y.Z`, `X.Y` and `latest`. A manual
  workflow run validates the pipeline by pushing only the `:edge` tag.
- `install.sh` is now a small CLI: `--version`/`--prefix` (env equivalents
  kept), `--with-systemd` (installs the unit and an `/etc/minga/minga.env`
  template; the archive now carries both files), `--uninstall` (keeps
  `/etc/minga` and `/var/lib/minga`), and `MINGA_BASE_URL` for mirrors and
  air-gapped sites.
- The release workflow refuses a tag that doesn't match the workspace
  version in `Cargo.toml`.
- Talos install path. On Talos v1.14+ Minga runs as `ContainerConfig`
  containers pulled from the registry — no system extension or custom boot
  asset. `talos/single-node.yaml` holds the documents (plus
  `talos/preload-images.yaml`, a Kubernetes Job that preloads workload
  images into the `minga` namespace with the bundled `ctr`), and
  `scripts/setup-talos-minga.sh` is functional: gen config, append
  documents, validate, apply, bootstrap, verify `/readyz`. Validated on
  docker-provisioned Talos v1.14.5: containers running, `/readyz` OK, API
  with token auth, image preload via the Job, nginx task placed, started
  and listening with correct netns wiring (published-port delivery in the
  nested environment showed a one-directional anomaly; bare-metal
  validation pending).
- The image and the release archive now bundle a checksum-pinned `ctr`
  (containerd v2.1.4). `install.sh` installs it only when the host has no
  `ctr` on PATH (never shadowing a distro one) and records a marker so
  `--uninstall` removes only what it installed.
- The image bundles `iproute2`, `iptables` and `procps`: the supervisor
  shells out to `ip`, `iptables` and `sysctl`. Container deployments
  (including the Talos `ContainerConfig` path) also need `/run/netns`
  mounted with shared propagation so runc on the host sees the handles.
- Release binaries are built on Debian bullseye (glibc 2.31 floor): they
  run on Debian 11+, Ubuntu 20.04+, Fedora 32+ — previously the
  ubuntu-24.04 build required glibc 2.39, excluding Debian 12 and
  Ubuntu 22.04.

### Documentation
- README rewritten against the current CLI. It now has Mermaid diagrams (process architecture, deploy sequence, node networking, topologies), a verified single-host quick start, and an honest multi-node section (external TLS NATS, static Raft membership).
- New `docs/architecture.md`: where state lives, the deploy round trip, known structural limits and the target design.
- ADRs gained *Implementation status* sections; ADR 0001 is now Accepted (plan 1).
- `scripts/minga.service` fixed: the old unit called `minga node` and `--log-level`, which don't exist, used `Type=notify`, and silently ran the mock runtime. It now runs either role from `scripts/minga.env.example`, with SIGINT for graceful shutdown.
- CONTRIBUTING: correct crate table, plus the `nats-server` and containerd test prerequisites.

### Cluster lifecycle
- Nodes self-register with a membership lease (10s renewal, 30s TTL);
  placement excludes dead nodes, and a deploy matching zero eligible nodes
  fails with HTTP 409 instead of succeeding silently.
- `POST /nodes` and `POST /nodes/{id}/update` (labels, active/drain; role
  changes, renames and pause are refused loudly).
- Raft writes forward to the leader from any node; frames are capped at
  64 MiB; a node with no elected leader waits (loudly) instead of dying.

### Deploy
- `minga deploy` is a real deploy: networks, secrets, configs and services
  go through the shared Docker-API write path, with idempotent redeploy and
  per-service placement reporting.
- Compose fidelity: `command`/`entrypoint` override image Entrypoint/Cmd
  with Docker semantics, labels, healthcheck (carried), named volumes and
  bind mounts, and placement constraints all reach the container.
- Task lifecycle states (`running`/`stopped`) are visible in the Docker API;
  Traefik v3's swarm provider discovers and routes to Minga services.

### Networking
- Deterministic per-task IPs from IPAM; one bridge per overlay network, a
  netns + veth pair per task, iptables DNAT for published ports.
- Embedded DNS on bridge gateways: bare service names, `tasks.<svc>`,
  `<svc>.<stack>.minga.local` and task FQDNs; non-cluster names forward
  upstream.

### Security
- Raft mTLS (`--raft-tls-ca/-cert/-key`): uncredentialed and foreign-CA
  peers fail the handshake before they can vote.
- Docker API bearer token (`--api-token`): unauthenticated requests get 401.
- NATS token auth (`--nats-token`) on top of the existing mTLS.
- `minga tls` CA and node-certificate issuance (rcgen).
- Secrets are staged per-task, content-addressed by SHA-256: a rotated
  secret is visible to a new task and never changes under a running one.

### Operations
- Real container logs: `minga logs [-f] <task>` with separated
  stdout/stderr and a JetStream-retained backlog that survives restarts.

### Known limits (stated, not hidden)
- **No image pull**: preload and unpack images in the `minga` containerd
  namespace (`ctr -n minga images pull …`).
- Multi-node WireGuard mesh, host-local published-port hairpin, healthcheck
  enforcement, spec-update reprovisioning, and automatic rollback are not
  in this release.
- Talos/hcloud staging and compliance certifications (FIPS, SOC 2, VS-NfD,
  NATO) are **not assessed** — which is not the same as not applicable.
