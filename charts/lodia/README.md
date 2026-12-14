# Lodia

Hosted Kubernetes control planes, as pods on a management cluster: one `ControlPlane` object per tenant cluster.

This chart installs the Lodia operator, its CRDs and [etcd-druid](https://gardener.github.io/etcd-druid/), which runs the etcds.

- [Install Lodia](https://docs.lodia.io/install/) says what the management cluster needs and gives the command.
- [Get started](https://docs.lodia.io/getting-started/) runs a first cluster on kind.
- [Configuration](https://docs.lodia.io/reference/configuration/) explains every value.
- [Verify a release](https://docs.lodia.io/install/verify/) checks the chart and its images before you install them.

Lodia is alpha: every release so far is a pre-release, so `helm` needs `--version`.
