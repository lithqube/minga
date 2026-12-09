#!/usr/bin/env bash
# setup-talos-minga.sh — install Minga (manager + API) on a single Talos node.
#
# The node must be booted into Talos maintenance mode (fresh ISO/PXE boot).
# Minga runs as one Talos ContainerConfig container pulled from a registry;
# no system extension or custom boot asset is involved. Requires Talos v1.14+.
#
# Usage:
#   ./setup-talos-minga.sh --node 10.0.0.5 \
#       --image ghcr.io/lithqube/minga@sha256:<digest-from-release-body>
#
# Flags:
#   --node IP               node address (required; maintenance mode)
#   --image REF             minga image (required). Pin the digest the release
#                           body publishes; a tag can change under you.
#   --kubernetes-version V  Kubernetes for the node (default: 1.37.4, the first
#                           1.37 patch with the fix for CVE-2026-126533)
#   --output-dir DIR        where the machine config, talosconfig and API token
#                           are written (default: ./talos-config-<cluster-name>)
#   --api-token TOK         Docker-API bearer token (default: generated)
#   --cluster-name N        Talos cluster name (default: minga-cluster)
#   --talos-version V       talosctl gen config version (default: talosctl's own)
#   --skip-kubeconfig       do not fetch the kubeconfig at the end
#
# The output directory holds the cluster CA keys and the API token. Keep it:
# re-applying its controlplane.yaml is how Minga's config is changed later.
# Store it encrypted and off shared disks.
#
# Multi-node is out of scope here: every manager and worker must share one
# external TLS NATS server and a fixed peer list — see docs/talos-deployment.md.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

NODE_IP=""
IMAGE=""
KUBERNETES_VERSION="1.37.4"
OUTPUT_DIR=""
API_TOKEN=""
CLUSTER_NAME="minga-cluster"
TALOS_VERSION=""
FETCH_KUBECONFIG=1

usage() { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; }

err() { echo "error: $*" >&2; exit 1; }

while [[ $# -gt 0 ]]; do
    case "$1" in
        --node) NODE_IP="${2:?--node needs an IP}"; shift 2 ;;
        --image) IMAGE="${2:?--image needs a reference}"; shift 2 ;;
        --kubernetes-version) KUBERNETES_VERSION="${2:?--kubernetes-version needs a value}"; shift 2 ;;
        --output-dir) OUTPUT_DIR="${2:?--output-dir needs a path}"; shift 2 ;;
        --api-token) API_TOKEN="${2:?--api-token needs a value}"; shift 2 ;;
        --cluster-name) CLUSTER_NAME="${2:?--cluster-name needs a value}"; shift 2 ;;
        --talos-version) TALOS_VERSION="${2:?--talos-version needs a value}"; shift 2 ;;
        --skip-kubeconfig) FETCH_KUBECONFIG=0; shift ;;
        -h | --help) usage; exit 0 ;;
        *) err "unknown argument: $1 (try --help)" ;;
    esac
done

[[ -n "$NODE_IP" ]] || err "--node is required"
[[ -n "$IMAGE" ]] || err "--image is required (pin the digest from the release body)"
command -v talosctl >/dev/null 2>&1 || err "talosctl not found (>= v1.14 required)"
command -v curl >/dev/null 2>&1 || err "curl not found"
if [[ -z "$API_TOKEN" ]]; then
    command -v openssl >/dev/null 2>&1 || err "openssl not found (or pass --api-token)"
    API_TOKEN="$(openssl rand -hex 32)"
fi
if [[ "$IMAGE" != *@sha256:* ]]; then
    echo "warning: $IMAGE is not pinned by digest; the running image may change on restart" >&2
fi

# The directory holds the cluster CA keys and the API token: owner only.
umask 077
OUTPUT_DIR="${OUTPUT_DIR:-./talos-config-${CLUSTER_NAME}}"
[[ ! -e "$OUTPUT_DIR/controlplane.yaml" ]] \
    || err "$OUTPUT_DIR already holds a cluster config; pass another --output-dir"
mkdir -p "$OUTPUT_DIR"
chmod 700 "$OUTPUT_DIR"
OUTPUT_DIR="$(cd "$OUTPUT_DIR" && pwd)"
echo "output dir: $OUTPUT_DIR"
# The default directory is inside whatever checkout the script runs from:
# keep `git add .` from staging the keys.
printf '*\n' > "$OUTPUT_DIR/.gitignore"
printf '%s\n' "$API_TOKEN" > "$OUTPUT_DIR/api-token"
# For the commands printed at the end: the path may hold spaces.
OUTPUT_DIR_Q="$(printf '%q' "$OUTPUT_DIR")"

# 1. Base cluster config. The preload Job tolerates the control-plane
#    NoSchedule taint itself, so no patches are needed.
gen_args=(gen config "$CLUSTER_NAME" "https://$NODE_IP:6443"
    --output-dir "$OUTPUT_DIR"
    --kubernetes-version "$KUBERNETES_VERSION")
if [[ -n "$TALOS_VERSION" ]]; then
    gen_args+=(--talos-version "$TALOS_VERSION")
fi
talosctl "${gen_args[@]}" >/dev/null

# 2. Append the Minga documents (UserVolume + ContainerConfig).
sed -e "s|__MINGA_IMAGE__|${IMAGE}|g" \
    -e "s|__MINGA_API_TOKEN__|${API_TOKEN}|g" \
    "${REPO_ROOT}/talos/single-node.yaml" > "$OUTPUT_DIR/minga-docs.yaml"
{
    echo "---"
    cat "$OUTPUT_DIR/minga-docs.yaml"
} >> "$OUTPUT_DIR/controlplane.yaml"

# 3. Validate the assembled config before touching the node.
talosctl validate --mode metal --config "$OUTPUT_DIR/controlplane.yaml"

# 4. Apply (maintenance mode is unauthenticated: --insecure), then use the
#    generated talosconfig for everything after.
talosctl apply-config --insecure --nodes "$NODE_IP" --file "$OUTPUT_DIR/controlplane.yaml"
export TALOSCONFIG="$OUTPUT_DIR/talosconfig"
talosctl config endpoint "$NODE_IP" >/dev/null
talosctl config node "$NODE_IP" >/dev/null

echo "waiting for the Talos API (node reboots into the applied config)..."
for _ in $(seq 1 60); do
    if talosctl version --short >/dev/null 2>&1; then
        break
    fi
    sleep 5
done
talosctl version --short >/dev/null 2>&1 || err "Talos API never came up"

# 5. Bootstrap Kubernetes (also what the preload Job needs). The node can
#    refuse for a moment after its API comes up, so retry; a node that is
#    already bootstrapped answers AlreadyExists, which is fine on a re-run.
bootstrapped=0
bootstrap_out=""
for _ in $(seq 1 12); do
    if bootstrap_out="$(talosctl bootstrap --nodes "$NODE_IP" 2>&1)" \
        || grep -qi 'AlreadyExists' <<<"$bootstrap_out"; then
        bootstrapped=1
        break
    fi
    sleep 5
done
[[ "$bootstrapped" = "1" ]] || err "talosctl bootstrap failed: $bootstrap_out"

# 6. Wait for the manager from the host: its /readyz is on the metrics port.
#    The first image pull can take a few minutes.
echo "waiting for minga-manager /readyz (first pull can take a few minutes)..."
ready=0
for _ in $(seq 1 90); do
    if curl -fsS "http://$NODE_IP:9100/readyz" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 5
done
[[ "$ready" = "1" ]] \
    || err "manager /readyz did not come up; check: talosctl logs --namespace taloscontainers minga-manager"

if [[ "$FETCH_KUBECONFIG" = "1" ]]; then
    talosctl kubeconfig --nodes "$NODE_IP" --force
fi

cat <<EOF

Minga is installed on $NODE_IP (Kubernetes $KUBERNETES_VERSION).
  manager:    readyz http://$NODE_IP:9100/readyz  (metrics on :9100)
  Docker API: http://$NODE_IP:2375  token in $OUTPUT_DIR/api-token
  config:     $OUTPUT_DIR (cluster CA keys inside: keep it, keep it private)

Next:
  1. Restrict the node's ports: see talos/firewall.yaml.
  2. Preload workload images: set the image and list in
     talos/preload-images.yaml, then kubectl apply -f talos/preload-images.yaml
  3. Deploy:  MINGA_API_TOKEN=\$(cat $OUTPUT_DIR_Q/api-token) minga deploy -c compose.yaml <stack> --api-url http://$NODE_IP:2375
  4. Logs:    talosctl --talosconfig $OUTPUT_DIR_Q/talosconfig logs --namespace taloscontainers minga-manager
EOF
