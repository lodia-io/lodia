# Lodia deletes in an object store through `internal/objectstore` alone, with the store's own credentials and under an object's own prefix

Decided 2026-12-01.
Built; `internal/objectstore` holds it, for S3 and S3-compatible stores.

## Decision

- **One package builds every client of an object store**, `internal/objectstore`, on AWS's SDK for S3 (`github.com/aws/aws-sdk-go-v2/service/s3` and the core module it needs).
  The Datastore controller and the backup reconciler reach it through a field of theirs, an interface with `Delete`, so that their suites run a Go fake and only the package's own tests build an SDK client.
  `internal/objectstore/seam_test.go` fails on any Go file elsewhere, tests included, that imports an AWS SDK or smithy-go.
- **A client is built from the store's credentials Secret alone, never from an SDK's default chain.**
  The keys are read as the backup-restore sidecar of etcd-backup-restore v0.45.3 reads them: the first key ending in `.json`, in name order, when one exists, else each from the key of its name ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L50-L65), [s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L106-L139), [utils.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/utils.go#L221-L235)); `s3ForcePathStyle`, `insecureSkipVerify`, `trustedCaCert`, `requestChecksumCalculation` and `responseChecksumValidation` set the client as they set the sidecar's ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L172-L243)).
  The endpoint is the one the location records, which etcd-druid gives the sidecar as its endpoint override, and the Secret's `endpoint` only without one, as the sidecar takes them ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L86-L97)).
  The client is `s3.New` with the region, the static keys, the endpoint and an HTTP client of its own that follows no redirect; `github.com/aws/aws-sdk-go-v2/config`, which is the default chain, is never imported, so no environment variable, shared file or instance metadata reaches a call.
  Credentials that need a file the sidecar's pod has and the operator has not are refused: S3 without `accessKeyID`, which the sidecar takes as a web identity with a token file ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L206-L210)).
  `internal/objectstore`'s tests run with `HOME` at an empty directory, `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` at files that do not exist, every other `AWS_` variable unset, and the instance metadata endpoint at a server that fails the run on any request.
- **`Delete` takes only an object's own prefix**, one that begins with neither `/` nor a `..` segment, that holds no control character, U+FFFE or U+FFFF and that `path.Clean` leaves as it is, whose last segments are `<namespace UID>/controlplanes/<UID>` or `<namespace UID>/backups/<UID>`, UUIDs each, and deletes only under `<prefix>/`: a listed key outside it refuses the call before anything of its page is deleted or aborted; each caller also compares those UIDs with the ones it reads live, and keeps a prefix in another spelling.
- **A prefix is empty only when a listing finds nothing under it**, never by a count of deletes: the bucket's versioning is read first, as the sidecar reads it ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L598-L604)); a versioned or suspended bucket is listed by `ListObjectVersions`, versions and delete markers both, and deleted by version id; an unversioned one by `ListObjectsV2`; `DeleteObjects` takes up to 1,000 keys and every `<Error>` of its 200 answer is read ([DeleteObjects](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)); the incomplete multipart uploads under the prefix are aborted.
- **One call has a budget of 30 s** within the reconcile's minute and returns what it did, `Progress{Empty, Deleted}`; the caller calls again while the prefix is not empty.
  A call ends one of three ways: done, the prefix empty or the bucket gone, as Gardener's AWS provider takes `NoSuchBucket` ([client.go](https://github.com/gardener/gardener-extension-provider-aws/blob/v1.76.2/pkg/aws/client/client.go#L354-L366)); refused, the credentials rejected, a delete not permitted, an object locked or retained, credentials the client cannot use, a bucket in another region, a listed key outside the prefix, a listing answered with 400 whatever its code, the error naming the store's code, which the caller waits on; failed, anything else, a 5xx included, retried with the controller's backoff.
- **Three calls at once in the process**, one bound the operator builds and gives both reconcilers: a call takes a slot without waiting, and a reconciler that finds none requeues after 10 s, its step unchanged.
- **S3 and S3-compatible stores only.**
  A location whose recorded provider is another is kept, and `Delete` refuses one.

## Why

- **Nothing else can delete a prefix in every deletion.**
  Neither etcd-druid nor its sidecar deletes a prefix, and etcd-druid's tasks have no such operation ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/api/core/v1alpha1/etcdopstask.go#L127-L131)).
  A Job in the tenant's namespace cannot be created while the namespace is being deleted ([admission.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/admission/plugin/namespace/lifecycle/admission.go#L174-L183)), and one in the operator's namespace would need copies of every tenant's credentials there.
  The operator runs in every deletion and already reads the Secrets that hold the credentials.
- **A default chain reaches the operator's own identity.**
  An empty key in a tenant's Secret would fall back to the environment, the shared files or the instance metadata of the operator's pod, whose identity may reach buckets the tenant's credentials do not.
- **A recorded prefix is a copy of what a person can edit.**
  A `ControlPlane`'s and a `Backup`'s `status.snapshots` copy what an `Etcd`'s spec named, and Lodia keeps a hand-edited store while a class is gone or held; a prefix edited up to the class's or the namespace's would otherwise be deleted with keys that reach every tenant on the class.
- **A sibling shares the prefix's start.**
  The sidecar writes under `<prefix>/v2/` ([snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapstore.go#L246-L248)) and lists the parent without a slash ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L591-L595)); a delete under `<prefix>` without the slash would take `<prefix>x`.
- **The sidecar spells its prefix with `path.Join`** ([snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/snapstore.go#L246-L248)), as `path.Clean` spells it: an empty or `.` segment and a trailing `/` dropped, `..` resolved, a leading `/` kept.
  A listing under another spelling finds nothing the sidecar wrote, and the deletion would take the prefix for empty while the snapshots stay.
- **A key's leading `/` is the store's to keep or drop.**
  Every key the sidecar writes begins with its prefix ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L436-L440)), and AWS's SDK puts a key into the request path after a `/` of its own ([serializers.go](https://github.com/aws/aws-sdk-go-v2/blob/service/s3/v1.117.1/service/s3/serializers.go#L962-L963)), so a key that begins with `/` reaches the store as a doubled slash.
  A store may normalise that path, keeping the key without its leading slash while it lists a prefix as given: a listing under a prefix that begins with `/` would then find nothing the sidecar wrote, the sidecar's own listing included, and the deletion would take the prefix for empty while the snapshots stay.
  So the schema refuses a class prefix that begins with `/`, and `Delete` and each caller refuse such a prefix, as an `Etcd` edited by hand may hold, and keep it.
- **A prefix with a `..` segment, a control character, U+FFFE or U+FFFF is the store's or the API server's to refuse.**
  S3 holds a key invalid in which, read from the left, the `..` segments ever outnumber the other segments before them ([object key naming](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html#object-key-guidelines-safe-characters)), advises against any `.` or `..` segment, which a path normalisation may resolve ([period-only path segments](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html#object-key-guidelines-period-only-segments)), and counts the ASCII control characters among those that need special handling ([special handling](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html#object-key-guidelines-special-handling)).
  A store may refuse the sidecar's write under such a prefix and a listing under it alike: nothing is written there, and a deletion whose listing the store refuses for good holds until a person keeps the snapshots, the only way out.
  A store may also answer a listing under a prefix with an ASCII control character with a 5xx, as rustfs answers 500, a failure that would be retried for good without naming that way out.
  S3 answers a listing in XML ([encoding-type](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html#AmazonS3-ListObjectsV2-request-uri-querystring-EncodingType)), which holds neither U+FFFE nor U+FFFF ([XML 1.0](https://www.w3.org/TR/xml/#NT-Char)): rustfs answers a listing under a prefix with one with a body the SDK cannot decode, such a failure too.
  The API server reads an apply's body as YAML ([patch.go](https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/endpoints/handlers/patch.go#L683-L684)), which refuses DEL, the C1 control characters but U+0085, U+FFFE and U+FFFF unescaped ([readerc.go](https://github.com/yaml/go-yaml/blob/v2.4.4/readerc.go#L342-L357)), and Lodia's applies carry them unescaped: an `Etcd` rendered from a class prefix with one is refused, and a status that recorded one would refuse every status write of its object, its deletion's included.
  So the schema refuses a class prefix with a `..` segment or with a character of `[\p{Cc}\x{FFFE}\x{FFFF}]`, the set it refuses in a `KubeconfigRequest`'s user; `status.snapshots` records no prefix with one, as an `Etcd` edited by hand may name, so that a deletion keeps such a prefix without a call; `Delete` and each caller refuse a prefix whose first segment is `..`, the only place a prefix that `path.Clean` leaves as it is can hold one, or that holds a character of that set, and keep it; and a listing answered with 400 is a refusal, whose message names that way out, `lodia.io/keep-snapshots`.
- **A listing's prefix is the store's to honour.**
  A store or a gateway that ignored it would list other objects' keys, and a delete of what it listed would take them.
- **A versioned bucket keeps what a delete without a version id leaves**, a delete marker over every version, which a listing of current objects does not show.
- **Ten workers share the Datastore controller** (`controllers.datastore.concurrentSyncs` in the chart's values): a store that hangs, or a namespace of tenants deleted together, must not take them all.

## Rejected

- **etcd-backup-restore's `snapstore` as a library:** it builds its S3 client through the SDK's default configuration ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/s3_snapstore.go#L99)) and reads its credentials from files that environment variables name.
- **A Job in the tenant's namespace, or in the operator's:** the first is refused during a namespace's deletion, the second spreads the credentials.
- **depguard:** `.golangci.yml` is shared by every Segla repository unchanged, so a test holds the rule, as it holds etcd-druid's ([etcd-druid-behind-a-seam](etcd-druid-behind-a-seam.md)).

## Consequences

- GCS, Azure Blob and Swift are not deleted on: a `ControlPlane`'s or a `Backup`'s prefix there is kept, and the docs say so.
- What a store keeps by itself stays: an S3 Object Lock in Compliance mode, a retention or a legal hold refuses the delete, which holds the deletion until a person keeps the snapshots with `lodia.io/keep-snapshots`.
- No CI job runs against a real S3; the e2e runs versitygw, versioned and not.
