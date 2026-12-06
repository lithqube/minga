# Backup and restore

Minga keeps two kinds of state. **Desired state** (tenants, services, networks, volumes, secret and config names) lives in Raft and can be exported to one JSON file with `minga state export`. **Everything else** (secret values, volume data, TLS files, the event bus) is on disk and you copy it yourself. A full restore needs both.

> **The export file is sensitive.** It holds every tenant's service specs, which carry environment values, and people put passwords and API keys there. `minga state export -o FILE` writes the file with mode 0600. Keep it that way, store it encrypted, and do not paste it into tickets or chat. Without `-o` it goes to stdout, so redirecting it yourself (`> file`) gives the file your umask, not 0600.

## What the export holds

`minga state export` calls `GET /v1.41/state` on the manager's API and writes:

| Field | Content |
|---|---|
| `format_version` | Persisted-format version of the build that exported it (`minga_state::codec::FORMAT_VERSION`, 14 today) |
| `exported_at_unix` | Export time |
| `tenants` | Every tenant's record: id, name, quotas, generation and revoked NATS user keys |
| `services` | Full service specs: image, replicas, env, ports, mounts, networks, restart and update policy, secret references, labels, healthcheck |
| `networks` | Overlay networks (name, driver, subnet) |
| `volumes` | Named volume records (name, driver), **not their data** |
| `secrets`, `configs` | Names and ids only |

The file covers the whole cluster: it holds every tenant's resources, each with its `tenant_id`.

Nodes and tasks are left out on purpose. Nodes register themselves when they start, and the scheduler places tasks for the restored services.

Pending and completed agent change requests are also persisted in Raft, but
are deliberately absent from the portable resource export. Preserve the full
Raft data directory for their approval history; NATS audit records are a
separate operational log.

## What the export does not hold

| Not in the export | Where it is | How to copy it |
|---|---|---|
| Secret **values** | `--secret-store` on each node (default `/var/lib/minga/secrets`) | Copy the directory with permissions kept, e.g. `sudo tar -C /var/lib/minga -cpf secrets.tar secrets`. Same sensitivity as the export file, more so. |
| Named volume **data** | `<data-dir>/volumes` on the node that runs the container (default `/var/lib/minga/volumes`) | Stop the workload or snapshot the filesystem, then `tar` the directory. Databases need their own dump or a quiesced copy. |
| TLS material | Files you passed to `--raft-tls-ca/-cert/-key`, and `MINGA_NATS_TLS_*` | Copy the files. The CA key from `minga tls init-ca` is the one to keep offline. |
| NATS/JetStream data | `<data-dir>/nats` on the manager (or your external NATS cluster) | Not needed to restore desired state into a new cluster. Heartbeats and task status rebuild themselves; command and event history and queued commands are lost if you skip it. It **is** part of the [rollback copy](#cold-copy-the-alternative) taken before an upgrade. |
| Task logs | `<data-dir>/logs` | Copy if you need the history. |
| The API token, `/etc/minga/minga.env`, systemd units | Your host config | Back up with the rest of your host configuration. |
| Pending and completed agent change requests | Raft state (`raft_log.redb`, `state.redb`) | Cold-copy the full data directory. Portable export/import does not preserve proposals or their decision history. |

The export refers to secrets by id. Restore the values into `--secret-store` on the nodes that run those services.

## Who may export and import

`GET` and `POST /v1.41/state` read and write every tenant's desired state, so only a cluster operator may call them. Two identities qualify: the configured API token, and a cluster operator client certificate with the admin role (organization `*`, organizational unit `admin`).

| Caller | Export and import |
|---|---|
| The configured API token | Allowed |
| A cluster operator certificate with the admin role | Allowed |
| A cluster operator certificate with any other role | 403 |
| A tenant certificate of any role, `admin` and the `default` tenant included | 403 |
| No certificate and no valid token, on an API with a token configured | 401 |
| No identity, on an API with neither a token nor mutual TLS | 403 |

An API that requires mutual TLS also refuses any connection without a client certificate, token or not. The `minga state` commands send the token but cannot present a client certificate, so against such an API use an HTTPS client that can, signed in as the cluster operator admin.

## Export

```bash
export MINGA_API_TOKEN=...   # if the API requires a token
minga state export -o minga-state.json --api-url http://127.0.0.1:2375
```

It refuses to replace an existing file unless you pass `--force`. Run it from a cron job or timer and ship the file off the host.

## Import

```bash
minga state import minga-state.json --api-url http://127.0.0.1:2375
```

Import writes through Raft in dependency order: tenants, networks, secrets, configs, volumes, then services.

- A tenant in the file that the cluster lacks is created as `POST /minga/tenants` creates one, with its bus resources. It keeps the file's record (name, quotas, revoked NATS user keys) but gets a new generation. If the bus still holds resources under that ID, for example on an external NATS that outlived the old cluster, the import answers **409**. `DELETE /minga/tenants/ID` removes them, that tenant's audit trail, logs and usage included; then import again.
- A resource of a tenant that is neither in the file nor in the cluster, or a service that names a secret or network its own tenant does not have, answers **404**.
- Each tenant that receives resources gets a `state.import.requested` record in its audit trail. Tenant quotas apply to the imported resources.

- If any service in the file already exists, nothing is written and the API answers **409**. Pass `--overwrite` to replace those services with the file's version. Networks, volumes, secrets and configs are always upserted. Existing tenant records are not changed, except `default`: every cluster already has it, so the file's name and quotas for `default` replace the cluster's, and its revoked NATS user keys are added to the cluster's (a restore never lifts a revocation). The `default` quotas are applied after the file's resources are written, so a backup of a cluster whose quota was lowered below its usage still restores; new writes are then limited by the quota. A tenant other than `default` is created with the file's quotas before its resources are written, and a file that holds more of something than that quota allows stops with a quota error. Importing needs the Raft leader when the file carries revoked NATS keys for `default` (a follower answers **503** before it writes anything), and the restored keys are published to NATS when the import finishes. The `default` quota is applied to the tenant's bus streams then too.
- A write refused after those checks, such as a tenant quota, stops the import and answers **409** naming every object already written. Fix the cause (for a tenant other than `default`, raise its quota on the cluster) and import the same file again with `--overwrite` to finish. To undo it instead, remove the objects it created, but only when it replaced nothing: the list does not say which objects were created and which replaced. Restore a replaced object, and the `default` tenant's name and quotas, from a backup taken before the import. Revoked NATS user keys the import added stay revoked either way: removing objects does not lift them, and importing an earlier file never does. If the import wrote everything but the publication to NATS failed, the answer is **503** and says so: do not undo it. The leader retries publishing every second; importing the same file again with `--overwrite` publishes again.
- A file with a higher `format_version` than the running build is refused (use the newer binary). The current version 14 imports directly; versions 2 through 13 are migrated on import. Version 11 added the durable agent change-request table, version 12 the port host address, version 13 the tenant generation and version 14 the labels of networks, secrets and configs; portable exports still contain desired resources only. Each service's egress policy, rollback targets included, is checked with the same rules as Compose `x-minga-egress`.
- Tasks are not imported. The scheduler places tasks for the restored specs. Not verified: how running tasks of a service replaced with `--overwrite` are rolled over; test that on a spare cluster first.

## Restore on a fresh node

1. Install the same `minga` version (or newer, if the file's `format_version` matches). Check with `minga --version` and the `format_version` field of the file.
2. Restore host files: TLS files, `/etc/minga/minga.env`, and the secret store (`/var/lib/minga/secrets`) with its permissions.
3. Restore volume data into `<data-dir>/volumes` if you backed it up.
4. Start the manager with an empty `--data-dir` and wait until its API is serving (`/readyz` returns 200) and a node has registered. On a single host, this is one `minga manager` process (see the [quick start](../README.md#quick-start-one-linux-host)).
5. Import:
   ```bash
   minga state import minga-state.json --api-url http://127.0.0.1:2375
   ```
6. Check that tasks get placed: `curl -H "Authorization: Bearer $MINGA_API_TOKEN" http://127.0.0.1:2375/v1.41/tasks`.

With more than one tenant, managers run no workloads, so each tenant needs its own worker nodes. Add the nodes of a tenant other than `default` after the import, once the tenant exists: pre-register each one and give it a new join token. Tasks stay pending until their tenant has a node. The API token cannot list tasks on such a cluster, so run step 6 with each tenant's own identity.

A node that was in the old cluster and comes back with a stale `--data-dir` keeps its old Raft state. Restore into a fresh cluster, or clear the data directories on every voter first.

## Cold copy: the alternative

The manager's `--data-dir` holds Raft state (`raft_log.redb` and `state.redb`), along with node-local data. A single-host cluster has one Raft data directory.

1. Stop the manager cleanly (`SIGINT`, or `systemctl stop` for the shipped unit).
2. Copy its data directory with permissions kept (`sudo tar -cpf ...`). Include `secrets`, `volumes` and `nats` if they live under it.
3. To restore, put the directory back on a host with the same node ID and bind address, then start the manager.

A cold copy restores nodes, tasks, Raft membership and agent change-request history exactly, but only for a `minga` build that reads its data format: a newer format is refused, and formats v2 through v13 are migrated to v14 on open. Do not copy the files of a running process: redb files copied mid-write may be unusable. Use `minga state export` for a desired-state backup without downtime, and the cold copy when you need an exact image or are moving a whole cluster.

**Before an upgrade, this copy is your rollback copy, and the JetStream store is part of it.** Take it from every node with all of them stopped, and check that it holds `<data-dir>/nats` on each manager that runs the bundled sidecar:

```bash
sudo tar -cpf /root/minga-1.2.0-data.tar /var/lib/minga
```

A newer build changes the streams in that store, and an older one does not change them back. An external NATS cluster is not in the data directory; for 1.3.0 to 1.2.0, [rolling back](release-1.3.0.md#rolling-back-to-120) gives the commands that restore its streams.
