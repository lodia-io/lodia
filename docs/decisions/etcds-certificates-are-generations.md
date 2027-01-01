# etcd's certificates are generations, and each is a roll of its own

Decided 2026-12-30.

## Decision

What etcd's members trust and what they show is one generation: immutable Secrets of a new name.
Another one comes, for a routine renewal or for a step of a rotation, once every member is ready on the newest.
A single member's bucket has to take snapshots, too.
It waits for nobody in place of a generation that no member could start with, or whose certificates have ended.

Until every member runs the newest generation, none is deleted.

One [`CredentialRotation`](rotations-run-from-secrets.md) with `credential: EtcdCA` replaces the CA, [by the rule of every CA](a-new-ca-signs-at-once.md) and without a grace.
It takes two generations: one that trusts both CAs and shows certificates of the new one, and one that trusts the new CA alone.
The old CA leaves once every member and the API servers show certificates of the new one, and etcd may restart.

**Without the old key** there is no link, so every member and every API server has to start with both CAs before the new one signs.
That is one generation more.

The rotation is over once every member runs without the old CA, and every API server has restarted since.

## Why

- etcd reads a certificate at each handshake, but whom it trusts only when it starts ([v3.5.27](https://github.com/etcd-io/etcd/blob/v3.5.27/client/pkg/transport/listener.go#L545-L568), [v3.7.5](https://github.com/etcd-io/etcd/blob/v3.7.5/client/pkg/transport/listener.go#L554-L577)).
  A member that has restarted and one that has not must accept each other, and hence a roll to add a CA and one to take the other out.
- A roll that begins beside a member that is away can take the quorum or never end, and a single member starts only while its bucket answers ([etcd-druid's assumptions](etcd-druid-assumptions.md)).
- Certificates that have ended are refused by everybody, so nothing is left to wait for.
  [`LodiaCertificateExpiring`](../operate/alerts.md#lodiacertificateexpiring) fires 14 days before that.

## Rejected

- **A new CA with each renewal:** it would take two rolls, and the API servers a restart each time.
- **Both CAs trusted, then new certificates, then the old CA gone**, as [Gardener](https://github.com/gardener/gardener/blob/v1.156.1/pkg/component/etcd/etcd/etcd.go#L1009-L1083) does with several members: with a link the first two are one roll.

## Consequences

- With each generation a single etcd restarts and takes the API along.
- The API servers restart once in a rotation, and twice without the old key.
- Members refuse each other if the key is lost with certificates of etcd, or if these end before all took the next ones.
  A person [deletes them all at once](../operate/troubleshooting.md#etcds-members-refuse-each-other): no condition asks for it, since a member that is away looks the same.

## Code

- `internal/controller/pki/etcdca.go` — the generations, and `etcdwalk_test.go`, which takes them through losses in any order.
- `internal/contract/etcdmembers.go` — what PKI asks of the engine, and no more.
