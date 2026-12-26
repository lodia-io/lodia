# CoreDNS forwards zones inside the block that answers for the cluster

Decided 2026-12-26.

## Decision

- **`spec.addons.coreDNS.forwardZones` names zones and the DNS servers that know them.**
  Lodia writes a `forward` for each into the one block of the Corefile, before the one that takes the rest to the node's resolvers.
- **The cluster answers for its own names first**, and for the addresses of its Services and the pods behind them, also under a zone such as `local` or `10.in-addr.arpa`.
- **A longer zone stands before a shorter one**, so the order of the list means nothing.
- **Each zone holds at most 1,000 queries at a time**, as the default upstream does.
- **The schema refuses what CoreDNS does not load**, and what sends a zone back to the cluster's own DNS.

## Why

- `kubernetes` runs before `forward` in every version that Lodia installs ([v1.13.1](https://github.com/coredns/coredns/blob/v1.13.1/plugin.cfg#L63-L69), [v1.15.0](https://github.com/coredns/coredns/blob/v1.15.0/plugin.cfg#L71-L77)).
  It answers for the cluster's domain and the addresses of [its Services and endpoints](https://github.com/coredns/coredns/blob/v1.15.0/plugin/kubernetes/reverse.go#L30-L55), and passes on the rest.
- Several `forward` in one block are [tried in the order written](https://github.com/coredns/coredns/blob/v1.15.0/plugin/forward/README.md#examples).
- A DNS server that hangs would otherwise fill the memory of CoreDNS, and take DNS from the whole cluster.
  A query takes [about 2 KB](https://github.com/coredns/coredns/blob/v1.15.0/plugin/forward/README.md#syntax), so 32 full zones hold about 64 MB of the 170 MiB.
- Only the schema can tell the owner of a mistake.
  With a Corefile that it cannot load, a running CoreDNS [logs an error and keeps the old one](https://github.com/coredns/coredns/blob/v1.15.0/plugin/reload/reload.go#L131-L137), and a new one [exits](https://github.com/coredns/coredns/blob/v1.15.0/coremain/run.go#L84-L88).
- CoreDNS 1.13 [does not load](https://github.com/coredns/coredns/blob/v1.13.1/plugin/pkg/parse/host.go#L45-L57) an IPv6 address in brackets without a port, so the schema takes none.

## Rejected

- **A block for each zone**, as OpenShift ([template](https://github.com/openshift/cluster-dns-operator/blob/09e58b646c01e9ab8a3615dfeefcde6d291b621e/pkg/operator/controller/controller_dns_configmap.go#L45-L78)) and kubespray ([template](https://github.com/kubernetes-sigs/kubespray/blob/0483b8a10c56d6b09c08c03a76d43246f28d1b0d/roles/kubernetes-apps/ansible/templates/coredns-config.yml.j2#L11-L37)) write them.
  CoreDNS picks the block with [the longest zone that holds a name](https://github.com/coredns/coredns/blob/v1.15.0/core/dnsserver/server.go#L366-L416), and the cluster's block has only the root.
  So a block `corp.example` would take every name of a cluster whose domain is `k8s.corp.example`, and a block `10.in-addr.arpa` the addresses of its Services.
- **The plugin `loop` for each zone:** it [ends CoreDNS](https://github.com/coredns/coredns/blob/v1.15.0/plugin/loop/loop.go#L52) when it finds a loop, so one wrong address would take DNS from the whole cluster.
  The bound on queries holds the same mistake to its zone.
- **Text of the owner's for the Corefile:** the schema could not check it.

## Consequences

- The schema knows the cluster's own DNS by its Service address alone.
  An address that leads there another way, such as a load balancer's, is taken.
- An IPv6 address with a port and no brackets can read as another address, such as `fd00::53:5353`, and is then taken as that one.
- `coredns_dns_requests_total` counts the zones together, [by the block](https://github.com/coredns/coredns/blob/v1.15.0/plugin/metrics/handler.go#L22).
  `coredns_proxy_request_duration_seconds` [tells the servers apart](https://github.com/coredns/coredns/blob/v1.15.0/plugin/forward/README.md#metrics).

## Code

- `api/v1alpha1/controlplane_types.go` — `ForwardZone`, `DNSUpstream` and their rules.
- `internal/controller/tenant/manifests/coredns.yaml` — the block, and `internal/controller/tenant/render.go`, the order of its zones.
- `test/e2e/forwardzones_test.go` — the CoreDNS of each minor on a real node.
