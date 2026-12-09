# Deploying Minga on Talos Linux

**Status:** **Installable; validated through workload start.** On docker-provisioned Talos v1.14.5: the config assembled and validated (`talosctl validate`), both Minga containers pulled from a registry mirror and ran, the manager booted healthy (NATS sidecar, containerd, scheduler/supervisor loops), `/readyz` answered, the API served with token auth, the preload Job pulled an image into the `minga` namespace with the bundled `ctr`, and an nginx stack was placed, started and listened in its netns (veth, IP, routes, DNAT verified; task→host ICMP worked). **Not yet reproduced:** host→task packet delivery in that nested environment (packets never left the node stack; bare-metal validation pending — the same Minga networking is verified on plain Linux hosts). Bare-metal and hcloud multi-node are not hardware-validated.
**Version:** Talos v1.14+ (older versions lack `ContainerConfig`)

> **How Minga runs on Talos.** Talos v1.14 runs arbitrary OCI images directly via
> [`ContainerConfig`](https://docs.siderolabs.com/talos/v1.14/reference/configuration/container/containerconfig)
> machine-config documents — no system extension, no custom boot asset, no imager.
> Talos pulls `ghcr.io/lithqube/minga` (multi-arch; bundles `nats-server` and `ctr`)
> with CRI and starts the containers privileged with host networking. State lives on
> `UserVolumeConfig` volumes under `/var/mnt`.

---

## Verifying the release (signatures, digest, SBOM)

Every release asset is signed keylessly with [cosign](https://docs.sigstore.dev/cosign/) and ships a published `.bundle`, so verification works offline with cosign alone — no Rekor or Fulcio network access needed. The GitHub release body publishes the image digest (pin by that) and the exact commands.

```bash
# Archives + SHA256SUMS (offline, bundle only):
cosign verify-blob --bundle SHA256SUMS.bundle \
  --certificate-identity-regexp '^https://github.com/lithqube/minga/.github/workflows/release.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS

# Image — pin by digest from the release body, then:
cosign verify \
  --certificate-identity-regexp '^https://github.com/lithqube/minga/.github/workflows/release.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ghcr.io/lithqube/minga@sha256:<digest-from-release-body>

# Build provenance attestation:
gh attestation verify minga-x86_64-unknown-linux-gnu.tar.gz --repo lithqube/minga
```

Each release also attaches `minga-sbom.spdx.json` (SPDX SBOM of the image, from syft). `install.sh` verifies the `SHA256SUMS` signature automatically when cosign is installed and says so when it is not.

---

## Why Talos for Minga?

| Property | Benefit for Minga |
|----------|-------------------|
| **Immutable OS** | No config drift; Minga arrives as one `UserVolumeConfig` and one `ContainerConfig` document in the machine config |
| **Atomic upgrades** | `talosctl upgrade` → reboot; rollback is one command. The Minga image tag survives upgrades |
| **No SSH / no shell** | Reduced attack surface; all ops via `talosctl` API |
| **Containerd built-in** | `/run/containerd/containerd.sock` exposed by default — Minga connects directly |
| **Kubernetes included** | Used only for the image-preload and secret-provisioning Jobs below. Minga workloads don't touch kubelet. It is still a full control plane on the node: see [Kubernetes on the node](#kubernetes-on-the-node) |
| **Edge/air-gap ready** | ISO/PXE install; the image can come from any registry mirror (`machine.registries`) |

---

## Single-Node Quick Start

The scripted path (`scripts/setup-talos-minga.sh`) does all of this; the manual
steps are documented below it.

### Prerequisites
- `talosctl` ≥ 1.14, `curl`, `openssl`
- One x86_64 or arm64 machine booted into Talos **maintenance mode** (fresh ISO/PXE boot)
- Network access from the node to `ghcr.io` (or to your registry mirror)

### Scripted

```bash
./scripts/setup-talos-minga.sh --node <node-ip> \
  --image ghcr.io/lithqube/minga@sha256:<digest-from-release-body>
```

`--image` is required: pin the digest the release body publishes (see
[Verifying the release](#verifying-the-release-signatures-digest-sbom)). A tag
works, with a warning, but can change under you.

The script:
1. `talosctl gen config` for a single-node cluster named `minga-cluster`, with
   Kubernetes pinned (`--kubernetes-version`, default 1.37.4), into
   `./talos-config-minga-cluster` (`--output-dir`), created owner-only.
2. Appends the Minga documents from [`talos/single-node.yaml`](../talos/single-node.yaml)
   (one `UserVolumeConfig` + one `ContainerConfig`) to `controlplane.yaml`,
   substituting the image reference and a generated API token (`--api-token`).
3. Validates the assembled config (`talosctl validate --mode metal`).
4. `apply-config --insecure`, waits for the API, bootstraps etcd. A failed
   bootstrap stops the script; a node that is already bootstrapped does not.
5. Waits for `http://<node-ip>:9100/readyz` from your host.
6. Fetches the kubeconfig and prints the preload step and the deploy command.
   The API token is not printed: it is in `<output-dir>/api-token`.

Keep the output directory. Re-applying its `controlplane.yaml` (with any edits)
is how you change Minga's config later, and it holds the cluster CA keys and
the API token: store it encrypted, off shared disks.

### Manual equivalent

```bash
talosctl gen config minga-cluster https://<node-ip>:6443 --output-dir ./talos-config \
  --kubernetes-version 1.37.4
# Substitute __MINGA_IMAGE__ and __MINGA_API_TOKEN__ in talos/single-node.yaml,
# append the result to talos-config/controlplane.yaml as extra YAML documents, then:
talosctl validate --mode metal --config ./talos-config/controlplane.yaml
talosctl apply-config --insecure --nodes <node-ip> --file ./talos-config/controlplane.yaml
talosctl bootstrap --nodes <node-ip>
talosctl get containerinstancestatus   # minga-manager → running
curl -s http://<node-ip>:9100/readyz   # OK
```

What runs where:

| Container | Role | Why privileged / host network | State |
|-----------|------|-------------------------------|-------|
| `minga-manager` | `manager` (scheduler + supervisor + NATS sidecar + Docker Engine API on `:2375`, token from `MINGA_API_TOKEN`) | Creates netns, bridges, veth pairs, iptables DNAT in the host netns | `minga-state` volume → `/var/mnt/minga-state` |

Two path rules follow from running Minga in a container while runc runs on
the host. First, `--data-dir` must be the **same path** in the container and
on the host (hence the `/var/mnt/…` destinations above): the OCI specs Minga
writes — per-task `resolv.conf`, staged secrets, named-volume binds — are
resolved by runc against the host filesystem. Second, Compose **bind** mounts
name host paths: they only work if you mount that host path into the manager
container at the identical destination. Named volumes (under the data dir)
need nothing extra.

The API bearer token lives in the machine config — which already contains the
cluster CA keys, so treat it as sensitive regardless.

### Kubernetes version

Pin it. `talosctl gen config` otherwise takes its own default, and talosctl
v1.14.7 defaults to 1.37.1, which is affected by
[CVE-2026-126533](https://github.com/kubernetes/kubernetes/issues/144790): a
user who may create objects can obtain a controller-manager token that reads
and deletes everything in the cluster. The fix is in 1.37.4, 1.36.8 and
1.35.12. On a cluster that is already installed:

```bash
talosctl --nodes <node-ip> upgrade-k8s --to 1.37.4
```

### Restrict the node's ports

The quick start opens the API (`2375`) and the unauthenticated metrics
listener (`9100`) on every address, next to the Talos and Kubernetes APIs.
[`talos/firewall.yaml`](../talos/firewall.yaml) blocks ingress by default and
opens those four to one management network, plus DNS from Minga's task
networks and the Kubernetes API from the cluster's pods. Talos filters before
destination NAT, so every port a stack publishes needs a rule too: fill in the
file's published-ports document, or delete it if you publish none, and update
it when a stack publishes a new port. Replace `__MGMT_CIDR__`, append the
documents to your `controlplane.yaml` and apply with
`talosctl apply-config --mode=try`, which rolls back by itself. **Not run on
a node yet:** the documents validate and the rules follow the Talos source,
but the rule set is untested. Before the try timeout, check that `talosctl`
answers, a task resolves a service name, a published port answers from
outside and CoreDNS restarts cleanly; then apply for good. Multi-node also
needs the Raft ports (`7001`/`7002`) and the rest listed in the file's header.

### API over mutual TLS

The quick start serves the API as plain HTTP with one bearer token that has
full control of the cluster, so anyone on the path to the node can read it.
That is for a lab. For production, serve HTTPS with client certificates: add
`--api-tls-cert`, `--api-tls-key` and `--api-client-ca` to the `minga-manager`
document (all three together), remove `MINGA_API_TOKEN`, and re-apply the full
machine config. Every client then needs a certificate from that CA.

- Client certificates: `minga tls issue-client --ca-dir DIR --out-dir DIR --cn NAME --role ROLE --tenant TENANT`
  (`'*'` as the tenant for a cluster operator), from a CA made with `minga tls init-ca --dir DIR`.
- Server certificate: it must carry the name clients use for the node. One
  from `minga tls issue-node --role manager` carries only `localhost` and
  `minga-manager-<id>`, so either reach the node under that name or bring a
  certificate for its address from your own CA.
- Delivery: a `ContainerConfig` cannot carry file contents. Put the three
  files on the `minga-state` volume (for example `/var/mnt/minga-state/tls/`)
  with a Job shaped like [`talos/provision-secret.yaml`](../talos/provision-secret.yaml),
  then delete the Job and its Kubernetes Secret.

**Not run on Talos.**

### Preload workload images

A task pulls a missing image itself with the bundled `ctr` (anonymous access,
default containerd socket; this path is not validated on Talos). Preloading is
still the route for private registries and air-gapped nodes. Talos has no `ctr`
on the host, so preload via the
Kubernetes every Talos cluster already has — the Job uses the `ctr` bundled in
the Minga image:

```bash
talosctl kubeconfig   # the script already did this
# set __MINGA_IMAGE__ and the image list in talos/preload-images.yaml, then:
kubectl apply -f talos/preload-images.yaml
kubectl -n kube-system logs job/minga-preload-images
```

Air-gapped: put image tarballs on a `UserVolume` and switch the Job's args to
`["-n", "minga", "images", "import", "/images/<name>.tar"]` with the volume mounted.

### Provision secrets

Minga takes no secret values over its API: a `secrets:` entry with
`external: true` reads a file from the node's store, and a task whose secret
is missing fails to start. Talos has no shell, so
[`talos/provision-secret.yaml`](../talos/provision-secret.yaml) writes the file
with `minga secret put`. The secret ID is `<stack>_<compose secret key>`; the
file's header has the commands. **Not yet run on Talos.**

Inside a task the secret appears at `/run/secrets/<name>` as a read-only file
with mode `0444` (Docker's default, which the Docker CLI sends with every
secret reference) owned by the task's user. A `uid`, `gid` or `mode` other
than that is refused at service create with a 400, not mounted with different
permissions. On the host, the provisioned value stays `0600` inside the
`0700` secret store, so other host users cannot read it.

### Deploy

```bash
MINGA_API_TOKEN=<token> minga deploy -c compose.yaml shop --api-url http://<node-ip>:2375
docker -H tcp://<node-ip>:2375 service ls   # same API (token via HttpHeaders in config.json)
```

---

## Multi-Node

Everything from single-node applies, plus the three standing multi-node rules
(from the [README](../README.md#deployment-topologies)): fixed Raft membership at
first start (`--peer` every node, start together), no cross-node container mesh
yet, and **one external TLS NATS server or cluster for every manager and
worker** — a manager left without `--nats-url` spawns a private loopback sidecar
and splits the bus, and over TLS the connection is certificate-only
(`--nats-token` ignored). For a 3-server NATS cluster, list all three in
`--nats-url` (`tls://nats-1:4222,tls://nats-2:4222,tls://nats-3:4222`), name
all three in `MINGA_NATS_TLS_SERVER_NAME` (`nats-1,nats-2,nats-3`), and add
`--nats-replicas=3` on the managers so losing one NATS server loses no bus state.

Per node, append a `ContainerConfig` (image, `args`, `environment` adjusted) and
a `UserVolumeConfig` to that node's machine config:

```yaml
---
apiVersion: v1alpha1
kind: UserVolumeConfig
name: minga-state
volumeType: directory
---
apiVersion: v1alpha1
kind: ContainerConfig
name: minga-manager   # or minga-worker with the worker role in args
image: ghcr.io/lithqube/minga@sha256:<digest>   # pin by digest — the exact digest is published in the release body (see "Verifying the release")
args:
  - manager
  - --node-id=<n>
  - --bind=<node-ip>:7001
  - --peer=1=<ip1>:7001
  - --peer=2=<ip2>:7001            # … every node, ids unique
  # Required off loopback: a manager refuses plaintext Raft on <node-ip>.
  - --raft-tls-ca=/var/mnt/minga-state/tls/ca.pem
  - --raft-tls-cert=/var/mnt/minga-state/tls/node.pem
  - --raft-tls-key=/var/mnt/minga-state/tls/node-key.pem
  - --nats-url=tls://<nats-host>:4222
  # Must be identical in the container and on the host: runc resolves the
  # OCI bind sources minga writes (resolv.conf, secrets, volume binds).
  - --data-dir=/var/mnt/minga-state
  - --runtime=containerd
  - --containerd-socket=/run/containerd/containerd.sock
  - --metrics-bind=<node-ip>:9100
environment:
  - MINGA_NATS_TLS_CA=/etc/minga/nats-ca.pem
  - MINGA_NATS_TLS_CERT=/etc/minga/nats-client.pem
  - MINGA_NATS_TLS_KEY=/etc/minga/nats-client-key.pem
  - MINGA_NATS_TLS_SERVER_NAME=<nats-host>
  # Required: a manager refuses a tokenless API on 0.0.0.0:2375. Use a
  # generated token per cluster (e.g. `openssl rand -hex 32`), or set
  # --api-tls-* client certificates, or bind --api-bind to loopback.
  - MINGA_API_TOKEN=<api-token>
network:
  mode: host
security:
  profile: privileged
mounts:
  - userVolume:
      name: minga-state
      destination: /var/mnt/minga-state
  - hostPath:
      source: /run/containerd/containerd.sock
      destination: /run/containerd/containerd.sock
  # Netns handles must be visible to runc on the host (shared propagation).
  - hostPath:
      source: /run/netns
      destination: /var/run/netns
      options:
        - rbind
        - rshared
  # The NATS CA/client certificates referenced above. Bake them into an
  # ExtensionServiceConfig-mounted configFile, or place them on the volume.
dependsOn:
  networks:
    - addresses
```

Issue Raft (`--raft-tls-*`) and NATS certificates with `minga tls init-ca` and
`minga tls issue-node`. Raft TLS is required here: without it, anyone who can
reach a node's Raft port could rewrite cluster state, so a manager refuses to
start in plaintext on a non-loopback `--bind`. Raft accepts only manager
certificates (SAN `minga-manager-<id>`), so worker certificates from the same CA
cannot join it. Sidecar route TLS (`--nats-cluster-*`) needs its own CA: a
manager refuses a `--nats-cluster-ca` that shares a certificate with, or
directly issued, `--nats-client-ca` (or the reverse), because worker
certificates chain to that CA. Routes also accept only a peer certificate with
the SAN `minga-nats-route` (`minga tls issue-node --role manager` from the route
CA adds it), so a certificate that merely chains to the route CA cannot join. Preload workload images on **every** node: convert the
preload Job to a DaemonSet.

### Metrics access

The `--metrics-bind` listener is unauthenticated. Firewall its port (default in
these examples: TCP `9100`) so only trusted operator monitoring systems can
reach it; other tenants' nodes must not be able to connect, even on the private
network. It excludes tenant-labelled metric families. Scrape the authenticated,
operator-only API `/metrics` for per-tenant agent usage and cost counters.

### Changing Minga's configuration later

Re-`apply-config` the full `controlplane.yaml` (with the documents) after edits.
Do **not** `talosctl patch machineconfig` a `ContainerConfig`: strategic merge
concatenates list fields (mounts, args) instead of replacing them. A config
change restarts the affected container; image pulls retry with backoff.

---

## Hetzner Cloud (hcloud) Deployment

**Not hardware-validated.** The Talos/hcloud steps are standard; the Minga part
is the single/multi-node config above, with one hcloud-specific note: cloud-init
user data has a 32 KiB limit — generate configs with `--with-docs=false --with-examples=false`
so the appended Minga documents fit.

### Why hcloud for Minga?

| Feature | Benefit |
|---------|---------|
| **Talos Public ISO** | Pre-built ISO with qemu-guest-agent (schematic `ce4c980550dd2ab1b17bbf2b08801c7eb59418eafe8f279833297925d67c7515`) |
| **Native Load Balancer** | Stable VIP for the control plane API — no keepalived needed |
| **Private Networks** | Raft (`7001`/`7002`), NATS (`4222`), metrics (`9100`) and the API (`2375`) go here only |
| **Terraform Modules** | `hcloud-talos/talos/hcloud` for reproducible clusters |
| **Cost-effective** | CPX22 (2 vCPU, 4 GB) ≈ €4.50/mo per node |

### Quick Start: 3-Node Cluster on hcloud

#### Prerequisites
- `hcloud` CLI ≥ 1.45, `talosctl` ≥ 1.14, `HCLOUD_TOKEN`

#### 1. Control-plane Load Balancer (VIP)
```bash
hcloud load-balancer create --name minga-cp --network-zone eu-central --type lb11 --label 'type=controlplane'
hcloud load-balancer add-service minga-cp --listen-port 6443 --destination-port 6443 --protocol tcp
LB_IP=$(hcloud load-balancer describe minga-cp -o json | jq -r '.public_net.ipv4.ip')
```

#### 2. Generate Talos config (LB IP as endpoint)
```bash
talosctl gen config minga-cluster https://${LB_IP}:6443 \
  --output-dir ./talos-config --with-docs=false --with-examples=false \
  --kubernetes-version 1.37.4
# Append the per-node Minga documents (multi-node section above) to
# controlplane.yaml / worker.yaml here, then talosctl validate --mode metal.
```

#### 3. Talos Public ISO image id
```bash
TALOS_ISO_ID=$(hcloud image list --type iso --selector 'os_flavor=talos' -o json | jq -r '.[0].id')
```

#### 4. Control-plane nodes (3 for HA)
```bash
for i in 1 2 3; do
  hcloud server create --name "minga-cp${i}" --type cpx22 --image "${TALOS_ISO_ID}" \
    --user-data-from-file ./talos-config/controlplane.yaml \
    --label type=controlplane --location nbg1
done
hcloud load-balancer add-target minga-cp --label-selector 'type=controlplane'
```

#### 5. Workers (optional)
```bash
for i in 1 2; do
  hcloud server create --name "minga-worker${i}" --type cpx22 --image "${TALOS_ISO_ID}" \
    --user-data-from-file ./talos-config/worker.yaml --label type=worker --location nbg1
done
```

#### 6. Bootstrap etcd (first control-plane node)
```bash
CP1_IP=$(hcloud server ip minga-cp1)
talosctl bootstrap --nodes "${CP1_IP}" --endpoints "${CP1_IP}"
```

#### 7. Preload images and verify
```bash
talosctl kubeconfig
kubectl apply -f talos/preload-images.yaml   # DaemonSet form for multi-node
for NODE in minga-cp1 minga-cp2 minga-cp3; do
  IP=$(hcloud server ip "${NODE}")
  echo "=== ${NODE} (${IP}) ==="
  curl -sf "http://${IP}:9100/readyz" && echo " readyz: OK"
done
MINGA_API_TOKEN=… minga deploy -c docker-compose.yml minga-test --api-url http://<api-ip>:2375
```

### Single-node on hcloud (dev/test)

Same flow with one server and the single-node documents; an LB is still useful
for a stable endpoint. Use `talos/single-node.yaml` via the setup script's
manual equivalent.

---

## Operations on Talos

| Task | Command |
|------|---------|
| Container status | `talosctl get containerinstancestatus` (resources in the `containers` namespace) |
| Image pull status | `talosctl get containerimagestatus` |
| Volumes | `talosctl get volumestatus` (`u-minga-state`) |
| Logs | `talosctl logs --namespace taloscontainers minga-manager` |
| Config change | edit + re-`apply-config` the full machine config (not `patch machineconfig`) |
| Minga upgrade | bump the image tag/digest in the documents, re-`apply-config`; every node before relying on mixed versions |

Notes:

- `ContainerConfig` containers are **not** Talos services: `talosctl service`
  doesn't apply. Talos restarts them automatically 5s after exit.
- A stop/restart reaches Minga as SIGTERM/SIGKILL, not the SIGINT its graceful
  node-leave path expects, so a restarted node can linger in `active` until its
  lease expires (~30s) — drain first if you need a clean handoff.
- Talos upgrades (`talosctl upgrade`) keep the machine config: the Minga
  containers come back with the same image reference. This is why digest
  pinning is recommended for production — take the digest from the release
  body, not the tag.

## Kubernetes on the node

Every Talos control-plane node runs a full Kubernetes control plane, and Minga
uses it only for the preload and secret-provisioning Jobs. Treat it as a
second administrative path to the node:

- Whoever holds the kubeconfig can run a privileged pod, reach the containerd
  socket and with it every tenant's containers. Keep it as private as the
  machine config, and give no one a narrower Kubernetes account on this
  cluster: CVE-2026-126533 turned such an account into full control.
- Keep Kubernetes patched (`talosctl upgrade-k8s`), even though no workload
  runs on it.
- A task can open connections to whatever listens on its node's addresses.
  For traffic from a task bridge, Minga's own rules only stop spoofed source
  addresses and connections to `127.0.0.0/8`. That reaches the Minga API, the
  metrics listener, the Kubernetes API, the kubelet and the Talos API; all
  but metrics ask for credentials. This is read from the code
  (`crates/minga-node/src/netns.rs`), not tested on Talos.
  [`talos/firewall.yaml`](../talos/firewall.yaml) is meant to close it.

## Known limits (unchanged by this guide)

- No cross-node container mesh (WireGuard) yet; published ports are host-local.
- Image pull is a `ctr` subprocess: anonymous registry access only, and it ignores `--containerd-socket`. Preload images from private registries.
- Placement pauses if a worker wins the Raft election.
- Talos compliance certifications (FIPS, SOC 2, VS-NfD, NATO) are **not assessed** — which is not the same as not applicable.

## Troubleshooting

| Symptom | Cause → Fix |
|---------|-------------|
| `failed to start container: network setup: ip … No such file or directory` | The image lacks `iproute2`/`iptables`/`procps` — the release image bundles them; a custom-built image must too |
| `failed to fulfil mount request: open /var/… no such file or directory` | Path identity broken: `--data-dir` (or a Compose bind source) differs between container and host. Use the `/var/mnt/<volume>` layout from the examples |
| `namespace path: lstat /var/run/netns/…: no such file or directory` | `/run/netns` not mounted into the manager container with `rshared` — runc on the host can't see the handle |
| `ctr pull <ref> failed` | The auto-pull could not reach the registry or needs credentials. Preload it (`talos/preload-images.yaml`). Minga normalizes short refs to `docker.io/library/…`; the preload stores exactly that |
| Container stuck `pulling` in `containerimagestatus` | Node can't reach the registry. For a private/mirror registry configure `machine.registries.mirrors` (and `tls.insecureSkipVerify` only if you must) |
| `cannot connect to containerd` | Pass a filesystem path to `--containerd-socket`, not a `unix://` URL; the mount in the document must match |
| `/readyz` returns 503 | The body says why: `raft not ready` (no leader; check that every `--peer` is up) or `bus not connected` (check `--nats-url`, TLS env) |
| Deploy succeeds, no tasks placed | No eligible node. Check `/v1.41/nodes` for `Ready`/`active`, constraints, and capacity. Unplaceable services get HTTP 409 |
| Containers on different nodes can't talk | Expected for now: there's no cross-node mesh yet |

---

## References

- [Talos `ContainerConfig`](https://docs.siderolabs.com/talos/v1.14/reference/configuration/container/containerconfig), [`UserVolumeConfig`](https://docs.siderolabs.com/talos/v1.14/reference/configuration/block/uservolumeconfig), [registry mirrors](https://docs.siderolabs.com/talos/v1.14/configure-your-talos-cluster/images-container-runtime/pull-through-cache)
- [Hetzner Talos](https://docs.siderolabs.com/talos/v1.14/talos-guides/install/cloud-platforms/hetzner)
- [Architecture notes](architecture.md)
