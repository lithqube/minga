// Neutral comparison. Every cell needs a source: a repo path for Minga, upstream docs for the others.
// Non-Minga cells were written from public documentation; corrections are welcome via the issue link.
export type Mark = 'yes' | 'partial' | 'no' | 'na';
export interface Cell {
  mark: Mark;
  text: string;
  source: string;
}
export interface Row {
  capability: string;
  cells: [Cell, Cell, Cell, Cell, Cell];
}

export const asOf = '2026-12';
export const columns = ['Minga v1.3 candidate', 'Docker Swarm mode', 'k3s', 'Nomad', 'OpenShift'] as const;

const swarmDocs = 'https://docs.docker.com/engine/swarm/';
const k3sDocs = 'https://docs.k3s.io/';
const nomadDocs = 'https://developer.hashicorp.com/nomad/docs';
const openshiftDocs = 'https://docs.redhat.com/en/documentation/openshift_container_platform/4.22/html';

export const rows: Row[] = [
  {
    capability: 'Packaging',
    cells: [
      { mark: 'yes', text: 'One minga binary plus the nats-server it supervises', source: 'README.md' },
      { mark: 'yes', text: 'Built into Docker Engine (dockerd + containerd)', source: swarmDocs },
      { mark: 'yes', text: 'Single binary bundling Kubernetes components, containerd and CNI', source: k3sDocs },
      {
        mark: 'yes',
        text: 'One nomad binary; containers need a task driver such as Docker',
        source: `${nomadDocs}/deploy/task-driver`,
      },
      {
        mark: 'partial',
        text: 'A full platform: Kubernetes, its own host OS and operators',
        source: `${openshiftDocs}/architecture/architecture`,
      },
    ],
  },
  {
    capability: 'Workload format',
    cells: [
      { mark: 'partial', text: 'Compose subset; most unsupported keys are refused', source: 'README.md' },
      {
        mark: 'yes',
        text: 'Compose via docker stack deploy; unsupported keys are skipped with a warning',
        source: 'https://docs.docker.com/engine/swarm/stack-deploy/',
      },
      { mark: 'partial', text: 'Kubernetes manifests and Helm; Compose needs conversion', source: k3sDocs },
      { mark: 'partial', text: 'HCL job files; Compose needs rewriting', source: `${nomadDocs}/job-specification` },
      {
        mark: 'partial',
        text: 'Kubernetes manifests, Helm and Operators; Compose needs conversion',
        source: `${openshiftDocs}/building_applications/index`,
      },
    ],
  },
  {
    capability: 'API',
    cells: [
      { mark: 'partial', text: 'Docker Engine API v1.41 subset', source: 'README.md' },
      { mark: 'yes', text: 'Full Docker Engine API', source: 'https://docs.docker.com/reference/api/engine/' },
      { mark: 'yes', text: 'Kubernetes API', source: k3sDocs },
      { mark: 'yes', text: 'Nomad HTTP API', source: 'https://developer.hashicorp.com/nomad/api-docs' },
      { mark: 'yes', text: 'Kubernetes API plus OpenShift APIs', source: `${openshiftDocs}/architecture/architecture` },
    ],
  },
  {
    capability: 'Desired-state store',
    cells: [
      {
        mark: 'yes',
        text: 'Embedded Raft (openraft + redb) among managers',
        source: 'docs/architecture.md',
      },
      { mark: 'yes', text: 'Embedded Raft among managers', source: 'https://docs.docker.com/engine/swarm/raft/' },
      {
        mark: 'yes',
        text: 'SQLite on a single server, embedded etcd or an external datastore',
        source: 'https://docs.k3s.io/datastore',
      },
      { mark: 'yes', text: 'Embedded Raft among servers', source: `${nomadDocs}/architecture/cluster/consensus` },
      { mark: 'yes', text: 'etcd', source: `${openshiftDocs}/etcd/index` },
    ],
  },
  {
    capability: 'Image pull from a registry',
    cells: [
      {
        mark: 'yes',
        text: 'Through containerd’s Transfer API, with Docker credential helpers; credentialed pulls need containerd 1.7+, and no plain-HTTP registries on 1.7',
        source: 'CHANGELOG.md',
      },
      { mark: 'yes', text: 'Yes', source: swarmDocs },
      { mark: 'yes', text: 'Yes', source: k3sDocs },
      { mark: 'yes', text: 'Yes, through the task driver', source: `${nomadDocs}/deploy/task-driver/docker` },
      { mark: 'yes', text: 'Yes', source: `${openshiftDocs}/images/index` },
    ],
  },
  {
    capability: 'Container networking across nodes',
    cells: [
      {
        mark: 'yes',
        text: 'WireGuard, always encrypted; workers behind NAT relay through a manager',
        source: 'docs/topologies.md',
      },
      {
        mark: 'yes',
        text: 'VXLAN overlay networks; encryption optional',
        source: 'https://docs.docker.com/engine/network/drivers/overlay/',
      },
      {
        mark: 'yes',
        text: 'Flannel VXLAN by default; WireGuard optional',
        source: 'https://docs.k3s.io/networking/basic-network-options',
      },
      { mark: 'partial', text: 'Host ports; CNI or Consul for more', source: `${nomadDocs}/networking` },
      { mark: 'yes', text: 'OVN-Kubernetes', source: `${openshiftDocs}/ovn-kubernetes_network_plugin/index` },
    ],
  },
  {
    capability: 'Add nodes to a running cluster',
    cells: [
      { mark: 'yes', text: 'Managers and workers join a running cluster', source: 'docs/topologies.md' },
      { mark: 'yes', text: 'Join tokens', source: 'https://docs.docker.com/engine/swarm/join-nodes/' },
      { mark: 'yes', text: 'Node token', source: 'https://docs.k3s.io/quick-start' },
      { mark: 'yes', text: 'Yes', source: `${nomadDocs}/deploy/clusters/connect-nodes` },
      { mark: 'yes', text: 'Yes', source: `${openshiftDocs}/machine_management/index` },
    ],
  },
  {
    capability: 'Healthchecks, rolling update, rollback',
    cells: [
      {
        mark: 'partial',
        text: 'Healthchecks and rolling updates; rollback through minga-ctl, not docker service rollback yet',
        source: 'docs/runbook.md',
      },
      { mark: 'yes', text: 'Yes', source: 'https://docs.docker.com/engine/swarm/swarm-tutorial/rolling-update/' },
      { mark: 'yes', text: 'Probes, rollouts and rollback', source: k3sDocs },
      {
        mark: 'yes',
        text: 'Checks, rolling updates and automatic revert',
        source: `${nomadDocs}/job-specification/update`,
      },
      { mark: 'yes', text: 'Probes, rollouts and rollback', source: `${openshiftDocs}/building_applications/index` },
    ],
  },
  {
    capability: 'Backup and restore of cluster state',
    cells: [
      {
        mark: 'yes',
        text: 'minga state export and import of desired state over the API; secret values and volume data copied separately',
        source: 'docs/backup.md',
      },
      {
        mark: 'partial',
        text: 'Copy the swarm state directory from a manager with Docker stopped',
        source: 'https://docs.docker.com/engine/swarm/admin_guide/',
      },
      { mark: 'yes', text: 'etcd snapshots with embedded etcd', source: 'https://docs.k3s.io/cli/etcd-snapshot' },
      {
        mark: 'yes',
        text: 'Snapshots by command; automated backups are Enterprise',
        source: 'https://developer.hashicorp.com/nomad/commands/operator/snapshot/save',
      },
      { mark: 'yes', text: 'etcd backup and restore', source: `${openshiftDocs}/backup_and_restore/index` },
    ],
  },
  {
    capability: 'Transport security',
    cells: [
      {
        mark: 'partial',
        text: 'Raft mTLS required on any non-loopback bind, API bearer token or mTLS client certificates, NATS TLS',
        source: 'docs/cli.md',
      },
      {
        mark: 'yes',
        text: 'Mutual TLS between nodes by default; overlay encryption opt-in',
        source: 'https://docs.docker.com/engine/swarm/how-swarm-mode-works/pki/',
      },
      { mark: 'yes', text: 'TLS between components by default', source: k3sDocs },
      { mark: 'partial', text: 'mTLS, set up by the operator', source: `${nomadDocs}/secure/traffic/tls` },
      {
        mark: 'yes',
        text: 'TLS between components by default',
        source: `${openshiftDocs}/security_and_compliance/index`,
      },
    ],
  },
  {
    capability: 'Air-gapped install',
    cells: [
      {
        mark: 'partial',
        text: 'Published release archives with checksum-pinned nats-server and SHA256SUMS; images can be preloaded as tarballs',
        source: 'README.md',
      },
      { mark: 'partial', text: 'Offline packages plus docker load', source: swarmDocs },
      {
        mark: 'yes',
        text: 'Documented air-gap install with image tarballs',
        source: 'https://docs.k3s.io/installation/airgap',
      },
      {
        mark: 'partial',
        text: 'One binary to copy; you supply the task driver and images',
        source: `${nomadDocs}/deploy/task-driver`,
      },
      {
        mark: 'yes',
        text: 'Documented disconnected install with mirrored images',
        source: `${openshiftDocs}/disconnected_environments/index`,
      },
    ],
  },
  {
    capability: 'WASM agents and LLM egress proxy',
    cells: [
      {
        mark: 'partial',
        text: 'LLM egress proxy for containers; WASM agents run without host I/O for now',
        source: 'docs/agent-usage.md',
      },
      { mark: 'no', text: 'Not built in', source: swarmDocs },
      { mark: 'no', text: 'Not built in', source: k3sDocs },
      { mark: 'no', text: 'Not built in', source: `${nomadDocs}/deploy/task-driver` },
      { mark: 'no', text: 'Not built in', source: `${openshiftDocs}/architecture/architecture` },
    ],
  },
  {
    capability: 'Published server sizing',
    cells: [
      { mark: 'na', text: 'None published yet', source: 'docs/topologies.md' },
      { mark: 'na', text: 'None published', source: 'https://docs.docker.com/engine/swarm/' },
      { mark: 'na', text: '2 cores, 2 GB minimum', source: 'https://docs.k3s.io/installation/requirements' },
      { mark: 'na', text: '4-8+ cores, 16-32+ GB recommended', source: `${nomadDocs}/deploy/production/requirements` },
      {
        mark: 'na',
        text: '4 vCPU, 16 GB minimum on a single node',
        source: `${openshiftDocs}/installing_on_a_single_node/preparing-to-install-sno`,
      },
    ],
  },
  {
    capability: 'Tenancy',
    cells: [
      {
        mark: 'partial',
        text: 'Tenants own nodes and objects, with roles, quotas and audit; proof on real machines pending',
        source: 'docs/release-1.3.0.md',
      },
      { mark: 'no', text: 'Not built in', source: 'https://docs.docker.com/engine/swarm/' },
      {
        mark: 'yes',
        text: 'Namespaces, RBAC and quotas',
        source: 'https://kubernetes.io/docs/concepts/security/multi-tenancy/',
      },
      {
        mark: 'partial',
        text: 'Namespaces and ACLs; quotas and audit are Enterprise',
        source: `${nomadDocs}/enterprise`,
      },
      {
        mark: 'yes',
        text: 'Projects, RBAC and quotas',
        source: `${openshiftDocs}/authentication_and_authorization/index`,
      },
    ],
  },
  {
    capability: 'Storage that follows a task',
    cells: [
      { mark: 'no', text: 'No; named volumes stay on one node', source: 'docs/topologies.md' },
      { mark: 'partial', text: 'Only with a volume driver', source: 'https://docs.docker.com/engine/storage/volumes/' },
      { mark: 'yes', text: 'Through CSI drivers; local storage bundled', source: 'https://docs.k3s.io/storage' },
      { mark: 'yes', text: 'Through CSI plugins; host volumes built in', source: `${nomadDocs}/architecture/storage` },
      { mark: 'yes', text: 'Through CSI drivers', source: `${openshiftDocs}/storage/index` },
    ],
  },
  {
    capability: 'Upgrades without stopping the cluster',
    cells: [
      { mark: 'no', text: 'No; upgrade all nodes together', source: 'docs/topologies.md' },
      { mark: 'yes', text: 'Node by node', source: 'https://docs.docker.com/engine/swarm/' },
      { mark: 'yes', text: 'Servers one at a time, then agents', source: 'https://docs.k3s.io/upgrades/manual' },
      { mark: 'yes', text: 'Servers first, then clients', source: `${nomadDocs}/upgrade` },
      { mark: 'yes', text: 'Rolling, run by operators', source: `${openshiftDocs}/updating_clusters/index` },
    ],
  },
  {
    capability: 'Maturity',
    cells: [
      { mark: 'partial', text: 'Pre-release; first release 2026-11, latest stable v1.2.0', source: 'CHANGELOG.md' },
      { mark: 'yes', text: 'In Docker Engine since 2016', source: swarmDocs },
      { mark: 'yes', text: 'CNCF project, certified Kubernetes distribution', source: k3sDocs },
      { mark: 'yes', text: 'First released in 2015', source: 'https://github.com/hashicorp/nomad' },
      {
        mark: 'yes',
        text: 'First released in 2011; commercial support',
        source: 'https://www.redhat.com/en/technologies/cloud-computing/openshift',
      },
    ],
  },
  {
    capability: 'License',
    cells: [
      { mark: 'na', text: 'MIT (nats-server: Apache 2.0)', source: 'LICENSE' },
      { mark: 'na', text: 'Apache 2.0 (Moby)', source: 'https://github.com/moby/moby' },
      { mark: 'na', text: 'Apache 2.0', source: 'https://github.com/k3s-io/k3s' },
      { mark: 'na', text: 'BUSL 1.1', source: 'https://github.com/hashicorp/nomad/blob/main/LICENSE' },
      { mark: 'na', text: 'Paid subscription; OKD is the free community version', source: 'https://okd.io' },
    ],
  },
];
