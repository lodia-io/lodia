---
paths:
  - "internal/**"
---

# Object stores

- Only `internal/objectstore` builds a client of an object store, and depguard, in `.golangci.yml`, refuses an AWS SDK or smithy-go import anywhere else, tests included; a reconciler, or a part of the builder, reaches the store through its `Store` field, which its suite fills with a Go fake ([decision](../../docs/decisions/one-client-for-a-store.md)).
- A client is built from the store's credentials Secret alone, never from an SDK's default chain: `github.com/aws/aws-sdk-go-v2/config` is never imported, and credentials that need a file the operator lacks are refused.
- `Delete` takes only an object's own prefix, one ending in `<namespace UID>/controlplanes/<UID>` or `<namespace UID>/backups/<UID>` that `path.Clean` leaves as it is and that begins with neither `/`, which a store may drop from a key while it lists a prefix as given, nor a `..` segment, which a store may refuse in a key, and that holds no control character, U+FFFE or U+FFFF (`[\p{Cc}\x{FFFE}\x{FFFF}]`, the class's rule's set), which a store may refuse in a key or fail a listing under, and deletes under `<prefix>/` alone, refusing the call on a listed key outside it; its caller keeps a prefix in another spelling and compares both UIDs with those it reads live before it calls.
- A prefix is empty only when the listing asked says so, versions, delete markers and uploads included, or the store answers `NoSuchBucket`, never by a count of deletes; an empty page that says that more follow is refused, and so is a 2xx answer unless it is the listing asked by its XML root, `Error` aside, which the SDK takes for a 500, and a body that fails to read or an XML declaration the decoder refuses stays the SDK's failure.
- `internal/objectstore`'s tests, and every run of them, keep away from the machine's identities: its `TestMain` moves `HOME`, points `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` at files that do not exist, unsets every other `AWS_` variable and fails on a request to the instance metadata endpoint; run them from a shell with `HOME` at an empty directory and no `AWS_` variable, keeping `GOPATH`, `GOMODCACHE`, `GOCACHE` and `GOENV` at their `go env` values.
