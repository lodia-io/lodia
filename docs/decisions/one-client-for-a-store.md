# Only `internal/objectstore` deletes in a bucket, and only under an object's own prefix

Decided 2026-12-01.

## Decision

- **One package builds every client of an object store.**
  The builder and the backup reconciler call its `Delete`, and their tests give them a fake.
- **A client takes its credentials from the store's Secret alone,** the class's or its copy in the tenant's namespace, read as etcd-backup-restore reads it.
  An SDK's default chain is never used: no environment, no file, no identity of the machine.
- **`Delete` takes only a prefix that ends in an object's own UIDs.**
  It refuses the call as soon as the store lists a key outside it.
- **A prefix is empty only when a listing says so,** with old versions and unfinished uploads in it.
  The answer has to be the listing that was asked for, to its end.
  A bucket that the store calls gone counts as empty, too: either nothing is left, or the endpoint is another store's and the snapshots stay.
- **At most three calls run at once in the operator, each for 30 seconds at most.**
- **S3, with what speaks its API, and Google Cloud Storage keep the same promises.**
- **The operator deletes on S3 and compatible stores only.**
  On others the snapshots stay ([Delete a cluster](../guides/delete.md#what-happens-to-the-data)).

| Promise | S3 | Google Cloud Storage |
|---|---|---|
| An object is whole or not there | an [upload in parts](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html) | a [resumable upload](https://docs.cloud.google.com/storage/docs/resumable-uploads), or one request below 16 MiB |
| What broke off goes | listed and ended | dropped by Google [after a week](https://docs.cloud.google.com/storage/docs/resumable-uploads) |
| A listing has what was just written | [yes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel) | [yes](https://docs.cloud.google.com/storage/docs/consistency) |
| A 200 is the listing asked | by its XML root | by its [`kind`](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list#response) |
| No version outlives a deletion | deleted by version, markers too | deleted by generation |

## Why

- Nothing else can do it in every deletion.
  Neither etcd-druid nor its sidecar [deletes a prefix](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/garbagecollector.go), and no Job can be created in a namespace that is being deleted ([admission.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/admission/plugin/namespace/lifecycle/admission.go#L174-L183)).
- With an empty key in the Secret, the default chain would fall back to the operator's own identity, which may reach other buckets.
- The prefix comes from a status, which copies what a person can edit.
  Cut back to the class's prefix, it would take the snapshots of every tenant on the class.
- An answer of 200 is not yet a listing.
  The SDK reads an empty body, JSON or a web page as a listing without objects ([handle_200_error.go](https://github.com/aws/aws-sdk-go-v2/blob/service/s3/v1.119.2/service/s3/internal/customizations/handle_200_error.go#L54-L59), [restxml.go](https://github.com/aws/smithy-go/blob/v1.31.2/transport/http/protocol/restxml/restxml.go#L228-L244), [shape_deserializer.go](https://github.com/aws/smithy-go/blob/v1.31.2/transport/http/protocol/internal/xml/shape_deserializer.go#L150-L159)).
  With a wrong endpoint Lodia would forget the snapshots and delete none.
- Twenty workers build every tenant, and a store that hangs must not take them all.

## Rejected

- **etcd-backup-restore's `snapstore` as a library:** it builds its client through the SDK's default chain ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/s3_snapstore.go#L99)).
- **S3's client for Google's S3 interface:** it answers `SignatureDoesNotMatch` where the SDK signs `Accept-Encoding`, as it does ([aws-sdk-go-v2#1816](https://github.com/aws/aws-sdk-go-v2/issues/1816#issuecomment-1232780084)).
- **`cloud.google.com/go/storage`:** it links OpenTelemetry's SDK and an exporter of metrics ([go.mod](https://github.com/googleapis/google-cloud-go/blob/storage/v1.69.0/storage/go.mod)), which nothing here uses.
- **Workload identity:** each kind reads a file, the environment or the machine's metadata.
- **A Job in the operator's namespace:** it would need a copy of every tenant's credentials there.
- **Comparing the bucket that a listing names:** AWS answers for an access point with another name than the one asked ([ListMultipartUploads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html#API_ListMultipartUploads_ResponseElements)).
  So the check reads the root element alone.

## Consequences

- A store that refuses holds the deletion until a person mends it, or keeps the snapshots with `lodia.io/keep-snapshots`.
  It refuses by an object lock, by its permissions, by not knowing a request, or by answers that are no listing or only the start of one.
- `GetBucketVersioning` is taken at its word: a store that keeps old versions without saying so keeps them after a deletion.
- Google's [soft delete](https://docs.cloud.google.com/storage/docs/soft-delete) keeps what was deleted, by default for 7 days.
- No CI job runs against AWS or Google.
  The gates use versitygw, with versions and without, and `nightly-stores` Google's [testbench](https://github.com/googleapis/storage-testbench/tree/v0.67.0).

## Code

- `internal/objectstore` — `CleanPrefix` and `OwnPrefix` say which prefixes it takes, `store.go` is the seam, and `s3.go` and `gcs.go` check the answers.
  `promises_test.go` holds each store to the table.
- `.golangci.yml` — depguard's rule `object-store` refuses an import of the SDK anywhere else, tests included.
  CI lints for Linux and without the tag `race`, so it reads neither the stubs for other systems nor the one test under that tag.
- `test/e2e/snapshots_test.go` — `TestDeletedTenantSnapshots`.
