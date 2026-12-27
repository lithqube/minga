// The README's "Strong points", for the landing page. These describe the v1.3.0 release candidates, not v1.2.0.
// `source` is a repo path; the page links to it.
export interface Strength {
  title: string;
  body: string;
  source: string;
}

export const strengths: Strength[] = [
  {
    title: 'Small enough for edge hardware.',
    body: 'The v1.3.0-rc.2 archive is under 40 MB, and Minga idled at 59 MB of memory in the v1.0.1 benchmark.',
    source: 'docs/benchmark.md',
  },
  {
    title: 'Compose, without Kubernetes.',
    body: 'You keep writing compose.yaml. Minga supports a subset of the spec, and minga validate catches most unsupported service keys before you deploy.',
    source: 'docs/cli.md',
  },
  {
    title: 'Built for links that drop.',
    body: 'A worker that loses its managers keeps its tasks running, and with three managers and a message bus set to three copies, deploys survive losing any one manager.',
    source: 'docs/topologies.md',
  },
  {
    title: 'Encrypted networking between nodes.',
    body: 'Containers on different nodes talk over WireGuard, with service DNS included. Workers behind NAT need no open port.',
    source: 'docs/networking.md',
  },
  {
    title: 'Air-gapped installs.',
    body: 'Copy one archive and your image tarballs to the site. No step needs a network connection.',
    source: 'docs/topologies.md',
  },
  {
    title: 'Several customers on one cluster.',
    body: 'Each tenant owns its nodes, stacks and secrets, with roles, quotas and an audit trail. The proof on real machines is still pending.',
    source: 'docs/adr/0008-multi-tenancy.md',
  },
  {
    title: 'Control over LLM traffic.',
    body: 'Containers call models through a proxy that keeps provider keys out of the container, restricts routes and models, and records tokens, plus cost for routes that set input and output prices.',
    source: 'docs/agent-usage.md',
  },
  {
    title: 'MIT licensed, with no paid edition.',
    body: 'Roles, quotas and audit are in the same binary.',
    source: 'LICENSE',
  },
];
