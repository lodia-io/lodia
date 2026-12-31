# The internal CAs are replaced together, and etcd's certificates as generations

Decided 2026-12-30.

## Decision

The CAs of etcd, of the front proxy and, behind a Gateway, of the tunnel are the internal ones: nobody trusts them but what Lodia runs, and extension API servers.
One [`CredentialRotation`](rotations-run-from-secrets.md) with `credential: InternalCAs` replaces them all, [by the rule of every CA](a-new-ca-signs-at-once.md) and without a grace.

Each keeps a record of its own, and none waits for another.
The object is `Completed` once all are over, and the next one starts after that.

| CA | The old one leaves once | The rotation is over once |
|---|---|---|
| front proxy | the new certificate is written | every API server has restarted since, and [the tenant's copy](trust-ends-with-a-restart.md) follows |
| etcd | every member and the API servers show certificates of the new one, and etcd may restart | every member runs without the old one, and every API server has restarted since |
| tunnel | the nodes have had a certificate of the new one for five minutes | every API server has restarted since |

**Without the old key** there is no link, so a new CA has to be known before it signs:

- **front proxy:** once the tenant's copy has it;
- **etcd:** once every member and every API server has started with both;
- **tunnel:** once its bundle has held it for five minutes.

One that is lost is replaced together with the others, for [an object that says `ifLost: Replace`](rotations-run-from-secrets.md).

**etcd's certificates are a generation:** what the members trust and what they show, in immutable Secrets of a new name.
A rotation takes two, one that trusts both CAs and one that trusts the new CA alone, and three where the key is lost.

Another generation comes, also for a routine renewal, once every member is ready on the newest one.
A single member's bucket has to take snapshots, too.
It waits for nobody in place of a generation that no member could start with, or whose certificates have ended.

Until every member runs the newest generation, none is deleted.

## Why

- A client of the API server that has the front proxy's certificate names its own user and groups ([requestheader.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/authentication/request/headerrequest/requestheader.go#L121-L141)).
  So that CA waits for no roll of etcd.
- etcd reads whom it trusts only when it starts ([listener.go](https://github.com/etcd-io/etcd/blob/v3.5.27/client/pkg/transport/listener.go#L545-L568)).
  A member that has restarted and one that has not must accept each other, and hence a roll to add a CA and one to take the other out.
- A roll that begins beside a member that is away can take the quorum or never end, and a single member starts only while its bucket answers ([etcd-druid's assumptions](etcd-druid-assumptions.md)).
- Certificates that have ended are refused by everybody, so nothing is left to wait for.
  [`LodiaCertificateExpiring`](../operate/alerts.md#lodiacertificateexpiring) fires 14 days before that.
- Without Tenant's report of what it has brought to the nodes, the pods of every node could lose the API.

## Rejected

- **A credential for each CA:** after a break-in the owner would have to find out which certificates lay there.
- **One restart of the API servers for all three:** the front proxy's old CA would stay trusted until etcd has rolled.
- **New CAs with each renewal:** whoever gave an extension API server the front proxy's CA in a file would have to follow each time.
- **Both CAs trusted, then new certificates, then the old CA gone**, as [Gardener](https://github.com/gardener/gardener/blob/v1.156.1/pkg/component/etcd/etcd/etcd.go#L1009-L1083) does with several members: with a link the first two are one roll.

## Consequences

- The API servers restart twice, three times behind a Gateway, and once more without the front proxy's or etcd's old key.
- With each generation a single etcd restarts and takes the API along.
- An extension API server with a CA file of its own trusts the old front-proxy CA until its owner changes the file.
- Members refuse each other if the key is lost with certificates of etcd, or if these end before all took the next ones.
  A person [deletes them all at once](../operate/troubleshooting.md#etcds-members-refuse-each-other): no condition asks for it, since a member that is away looks the same.

## Code

- `internal/controller/pki/internalcas.go` — the three CAs, and what the object waits for.
- `internal/controller/pki/etcdca.go` — the generations, and `etcdwalk_test.go`, which takes them through losses in any order.
- `internal/contract/etcdmembers.go` — what PKI asks of the engine.
