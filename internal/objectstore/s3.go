// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyxml "github.com/aws/smithy-go/encoding/xml"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// s3Credentials are read as etcd-backup-restore v0.46.0 reads them (pkg/snapstore/s3_snapstore.go#L50-L65, #L106-L139, #L273-L366, pkg/snapstore/utils.go#L221-L235).
type s3Credentials struct {
	AccessKeyID                string  `json:"accessKeyID"`
	SecretAccessKey            string  `json:"secretAccessKey"`
	Region                     *string `json:"region"`
	Endpoint                   *string `json:"endpoint,omitempty"`
	S3ForcePathStyle           *bool   `json:"s3ForcePathStyle,omitempty"`
	InsecureSkipVerify         *bool   `json:"insecureSkipVerify,omitempty"`
	TrustedCaCert              *string `json:"trustedCaCert,omitempty"`
	RequestChecksumCalculation *string `json:"requestChecksumCalculation,omitempty"`
	ResponseChecksumValidation *string `json:"responseChecksumValidation,omitempty"`
}

// hostLabel is what a region has to be, since the SDK puts it into a host name.
var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

// readJSON reads the file under key into fields.
// The decoder's own error quotes the file, so this one names only a field whose type is wrong.
// No value can stand there, since the decoder passes over every name that fields lacks.
func readJSON(credentials Credentials, key string, fields any) error {
	err := json.Unmarshal(credentials[key], fields)
	if err == nil {
		return nil
	}
	if wrong, ok := errors.AsType[*json.UnmarshalTypeError](err); ok && wrong.Field != "" {
		return fmt.Errorf("in the key %s, %s has to be a %s", key, wrong.Field, wrong.Type)
	}
	return fmt.Errorf("the key %s cannot be read as a JSON object", key)
}

// parseS3 says in its error which key it cannot read, and nothing of what the key holds.
func parseS3(credentials Credentials) (s3Credentials, error) {
	var parsed s3Credentials
	for _, key := range slices.Sorted(maps.Keys(credentials)) {
		if path.Ext(key) == ".json" {
			if err := readJSON(credentials, key, &parsed); err != nil {
				return s3Credentials{}, err
			}
			return parsed, nil
		}
	}
	text := func(key string) *string {
		if value, ok := credentials[key]; ok {
			return new(string(value))
		}
		return nil
	}
	flag := func(key string) (*bool, error) {
		value := text(key)
		if value == nil {
			return nil, nil
		}
		b, err := strconv.ParseBool(*value)
		if err != nil {
			return nil, fmt.Errorf("the key %s is neither true nor false", key)
		}
		return &b, nil
	}
	var err error
	if parsed.S3ForcePathStyle, err = flag("s3ForcePathStyle"); err != nil {
		return s3Credentials{}, err
	}
	if parsed.InsecureSkipVerify, err = flag("insecureSkipVerify"); err != nil {
		return s3Credentials{}, err
	}
	parsed.AccessKeyID, parsed.SecretAccessKey = string(credentials["accessKeyID"]), string(credentials["secretAccessKey"])
	parsed.Region, parsed.Endpoint, parsed.TrustedCaCert = text("region"), text("endpoint"), text("trustedCaCert")
	parsed.RequestChecksumCalculation, parsed.ResponseChecksumValidation = text("requestChecksumCalculation"), text("responseChecksumValidation")
	return parsed, nil
}

func s3Secrets(credentials Credentials) []string {
	parsed, _ := parseS3(credentials)
	return filled(parsed.SecretAccessKey, parsed.AccessKeyID)
}

// s3Store is a bucket of S3 or of a store that speaks its API.
type s3Store struct {
	client *s3.Client
	bucket string
	// checksum is the algorithm of an upload's parts, and empty unless the credentials ask for one.
	checksum s3types.ChecksumAlgorithm
}

func openS3(location Location, credentials Credentials, watched bool) (backend, error) {
	client, err := s3Client(location, credentials, watched)
	if err != nil {
		return nil, err
	}
	s := &s3Store{client: client, bucket: location.Bucket}
	if client.Options().RequestChecksumCalculation == aws.RequestChecksumCalculationWhenSupported {
		s.checksum = s3types.ChecksumAlgorithmCrc32
	}
	return s, nil
}

// s3Client never takes the SDK's default chain of credentials, which would reach the operator's own identity.
// Without accessKeyID the sidecar takes the credentials as a web identity (s3_snapstore.go#L206-L210).
func s3Client(location Location, credentials Credentials, watched bool) (*s3.Client, error) {
	parsed, err := parseS3(credentials)
	if err != nil {
		return nil, &Refused{Code: "CredentialsUnreadable", Message: err.Error()}
	}
	switch {
	case parsed.AccessKeyID == "":
		return nil, &Refused{Code: "CredentialsUnusable", Message: "the credentials have no accessKeyID: the sidecar takes them as a web identity, whose token file the operator does not have"}
	case parsed.SecretAccessKey == "":
		return nil, &Refused{Code: "CredentialsUnusable", Message: "the credentials have no secretAccessKey"}
	case parsed.Region == nil || !hostLabel.MatchString(*parsed.Region):
		return nil, &Refused{Code: "CredentialsUnusable", Message: "the credentials have no region, or one that is not a host label"}
	}
	options := s3.Options{
		Region: *parsed.Region,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: parsed.AccessKeyID, SecretAccessKey: parsed.SecretAccessKey, Source: "the store's credentials Secret"}, nil
		}),
		UsePathStyle: parsed.S3ForcePathStyle != nil && *parsed.S3ForcePathStyle,
		BaseEndpoint: parsed.Endpoint,
	}
	if location.Endpoint != "" {
		// Over the Secret's, as in the sidecar (s3_snapstore.go#L86-L97).
		options.BaseEndpoint = new(location.Endpoint)
	}
	if options.RequestChecksumCalculation, err = checksum("requestChecksumCalculation", parsed.RequestChecksumCalculation, aws.RequestChecksumCalculationWhenSupported, aws.RequestChecksumCalculationWhenRequired); err != nil {
		return nil, &Refused{Code: "CredentialsUnusable", Message: err.Error()}
	}
	if options.ResponseChecksumValidation, err = checksum("responseChecksumValidation", parsed.ResponseChecksumValidation, aws.ResponseChecksumValidationWhenSupported, aws.ResponseChecksumValidationWhenRequired); err != nil {
		return nil, &Refused{Code: "CredentialsUnusable", Message: err.Error()}
	}
	// A trusted CA counts before insecureSkipVerify, as in the sidecar (s3_snapstore.go#L173-L189).
	transport := http.DefaultTransport.(*http.Transport).Clone()
	switch {
	case parsed.TrustedCaCert != nil:
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM([]byte(*parsed.TrustedCaCert))
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	case parsed.InsecureSkipVerify != nil && *parsed.InsecureSkipVerify:
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // #nosec G402 -- the store's credentials Secret asks for it, as the sidecar takes it.
	}
	client := &http.Client{
		Transport: transport,
		// A redirect would carry a signed request to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	options.HTTPClient = client
	if watched {
		options.HTTPClient = newPatient(client, transport)
	}
	return s3.New(options), nil
}

// checksum reads an absent key as when_required, since the SDK's packages differ over an option that is not set
// (service/s3 v1.119.2 then adds no checksum, feature/s3/transfermanager v0.4.16 a CRC32).
func checksum[T ~int](key string, value *string, whenSupported, whenRequired T) (T, error) {
	if value == nil {
		return whenRequired, nil
	}
	switch strings.ToLower(*value) {
	case "when_supported":
		return whenSupported, nil
	case "when_required":
		return whenRequired, nil
	}
	return 0, fmt.Errorf("the key %s is neither when_supported nor when_required", key)
}

// ending is how long a failed put may take to end its upload, and leaving how long it may go on with that once its context has ended.
var ending, leaving = 30 * time.Second, 5 * time.Second

func (s *s3Store) put(ctx context.Context, key string, r *source) error {
	u := &s3Upload{s3Store: s, r: r, key: key, buffer: make([]byte, partSize)}
	if err := u.fill(); err != nil {
		return err
	}
	if err := r.begun(); err != nil {
		return err
	}
	// Also for a few bytes: only an upload in parts can be listed and ended.
	begun, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &s.bucket, Key: &key, ChecksumAlgorithm: s.checksum})
	if err != nil {
		return refused(err)
	}
	u.id = aws.ToString(begun.UploadId)
	if u.id == "" {
		// The SDK would send a part without an ID as an object of its own.
		return fmt.Errorf("put %s: the store began an upload without an ID", r.key)
	}
	err = u.send(ctx)
	if err == nil {
		err = u.complete(ctx)
	}
	if err == nil {
		return nil
	}
	r.letGo()
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), ending)
	defer cancel()
	soon := leaving
	defer context.AfterFunc(ctx, func() { time.AfterFunc(soon, cancel) })()
	if left := s.abort(bounded, key, &u.id); left != nil {
		return &unended{error: err, upload: u.id, key: r.key, left: left}
	}
	return err
}

// unended is a failed put whose upload stays in the store.
type unended struct {
	error
	upload, key string
	left        error
}

func (u *unended) Error() string {
	return fmt.Sprintf("%s; the upload %s of %s was not ended: %s", u.error, u.upload, u.key, u.left)
}

func (u *unended) Unwrap() error { return u.error }

// s3Upload is a put on its way.
type s3Upload struct {
	*s3Store
	r       *source
	key, id string
	// buffer holds the next part, and filled says how far.
	buffer []byte
	filled int
	parts  []s3types.CompletedPart
}

func (u *s3Upload) fill() error {
	u.filled = 0
	for u.filled < len(u.buffer) && !u.r.ended {
		n, _ := u.r.Read(u.buffer[u.filled:])
		u.filled += n
		if u.r.failed != nil {
			return u.r.failed
		}
	}
	return nil
}

func (u *s3Upload) send(ctx context.Context) error {
	for u.filled > 0 {
		number := new(int32(len(u.parts) + 1))
		sent, err := u.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: &u.bucket, Key: &u.key, UploadId: &u.id, PartNumber: number,
			Body: bytes.NewReader(u.buffer[:u.filled]), ChecksumAlgorithm: u.checksum,
		})
		if err != nil {
			return refused(err)
		}
		u.parts = append(u.parts, s3types.CompletedPart{PartNumber: number, ETag: sent.ETag, ChecksumCRC32: sent.ChecksumCRC32})
		if err := u.fill(); err != nil {
			return err
		}
	}
	return nil
}

// complete leaves no doubt only where every try was answered with a refusal: a store that answers nothing, or a 5xx, may still make the object.
func (u *s3Upload) complete(ctx context.Context) error {
	doubt := false
	done, err := u.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: &u.bucket, Key: &u.key, UploadId: &u.id, MultipartUpload: &s3types.CompletedMultipartUpload{Parts: u.parts},
	}, func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("LeavesDoubt", func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
				out, metadata, err := next.HandleDeserialize(ctx, in)
				response, ok := out.RawResponse.(*smithyhttp.Response)
				doubt = doubt || err != nil || !ok || response.StatusCode < 300 || response.StatusCode >= 500
				return out, metadata, err
			}), middleware.After)
		})
	})
	if err == nil && done.ETag == nil && done.Key == nil {
		// The SDK takes an answer of 200 with any body, or none, for a success.
		err = errors.New("the store answered CompleteMultipartUpload with no object")
	}
	if err != nil && doubt {
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, refused(err))
	}
	return refused(err)
}

func (s *s3Store) get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	object, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, 0, refused(err)
	}
	if object.ContentLength == nil {
		return object.Body, -1, nil
	}
	return object.Body, *object.ContentLength, nil
}

// keepsVersions is true of a bucket with versions, and with them suspended: it keeps what is deleted without its version id.
// The root of this answer is not checked as the listings' are: SeaweedFS 3.59 answers with a listing of objects, and is right when read as a bucket without versions.
func (s *s3Store) keepsVersions(ctx context.Context) (bool, error) {
	versioning, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: &s.bucket})
	if err != nil {
		return false, refused(err)
	}
	return versioning.Status == s3types.BucketVersioningStatusEnabled || versioning.Status == s3types.BucketVersioningStatusSuspended, nil
}

func (s *s3Store) objects(ctx context.Context, prefix string, from marker) ([]Object, position, error) {
	token, _ := from.sent()
	page, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix, ContinuationToken: token}, answersWith("ListBucketResult", prefix))
	if err != nil {
		return nil, position{}, refused(err)
	}
	objects, keys := make([]Object, 0, len(page.Contents)), make([]string, 0, len(page.Contents))
	for _, object := range page.Contents {
		size := int64(-1)
		if object.Size != nil {
			size = *object.Size
		}
		objects, keys = append(objects, Object{Key: aws.ToString(object.Key), Size: size, Modified: aws.ToTime(object.LastModified)}), append(keys, aws.ToString(object.Key))
	}
	at := position{more: aws.ToBool(page.IsTruncated), next: marker{key: aws.ToString(page.NextContinuationToken)}}
	return objects, at, checked(prefix, keys, at)
}

// versions returns delete markers, too.
func (s *s3Store) versions(ctx context.Context, prefix string, from marker) ([]version, position, error) {
	key, id := from.sent()
	page, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: &s.bucket, Prefix: &prefix, KeyMarker: key, VersionIdMarker: id}, answersWith("ListVersionsResult", prefix))
	if err != nil {
		return nil, position{}, refused(err)
	}
	var objects []version
	var keys []string
	for _, v := range page.Versions {
		objects, keys = append(objects, version{key: aws.ToString(v.Key), id: v.VersionId}), append(keys, aws.ToString(v.Key))
	}
	for _, deleted := range page.DeleteMarkers {
		objects, keys = append(objects, version{key: aws.ToString(deleted.Key), id: deleted.VersionId}), append(keys, aws.ToString(deleted.Key))
	}
	at := position{more: aws.ToBool(page.IsTruncated), next: marker{key: aws.ToString(page.NextKeyMarker), id: aws.ToString(page.NextVersionIdMarker)}}
	return objects, at, checked(prefix, keys, at)
}

func (s *s3Store) uploads(ctx context.Context, prefix string, from marker) ([]Upload, position, error) {
	key, id := from.sent()
	page, err := s.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: &s.bucket, Prefix: &prefix, KeyMarker: key, UploadIdMarker: id}, answersWith("ListMultipartUploadsResult", prefix))
	if err != nil {
		return nil, position{}, refused(err)
	}
	uploads, keys := make([]Upload, 0, len(page.Uploads)), make([]string, 0, len(page.Uploads))
	for _, upload := range page.Uploads {
		uploads, keys = append(uploads, Upload{Key: aws.ToString(upload.Key), ID: aws.ToString(upload.UploadId), Started: aws.ToTime(upload.Initiated)}), append(keys, aws.ToString(upload.Key))
	}
	at := position{more: aws.ToBool(page.IsTruncated), next: marker{key: aws.ToString(page.NextKeyMarker), id: aws.ToString(page.NextUploadIdMarker)}}
	return uploads, at, checked(prefix, keys, at)
}

// answersWith has a listing refused whose answer of 2xx is not the listing asked for.
// The SDK ignores the root of an answer, so that an empty body, JSON or a web page reads as a listing without objects.
func answersWith(root, prefix string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(&listingRoot{root: root, prefix: prefix}, middleware.After)
		})
	}
}

// listingRoot stands at the end of the deserialize step, which runs from its end back, so that it reads the answer before the operation's deserializer.
// Left to the SDK are an answer outside 2xx, a root of Error, which it takes for a 500, and a body or XML declaration that it cannot read.
// An answer of 2xx that is not well formed before its root fails there, too, but is refused here, like one with another root or none.
type listingRoot struct {
	root, prefix string
}

func (*listingRoot) ID() string { return "ListingRoot" }

func (m *listingRoot) HandleDeserialize(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
	out, metadata, err := next.HandleDeserialize(ctx, in)
	response, ok := out.RawResponse.(*smithyhttp.Response)
	if err != nil || !ok || response.StatusCode < 200 || response.StatusCode >= 300 {
		return out, metadata, err
	}
	var read bytes.Buffer
	start, err := smithyxml.FetchRootElement(xml.NewDecoder(io.TeeReader(response.Body, &read)))
	_, malformed := errors.AsType[*xml.SyntaxError](err)
	response.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(&read, response.Body), response.Body}
	var found string
	switch {
	case err == nil && (start.Name.Local == m.root || strings.EqualFold(start.Name.Local, "Error")):
		return out, metadata, nil
	case err == nil:
		found = fmt.Sprintf("its root is %q", start.Name.Local)
	case errors.Is(err, io.EOF):
		found = "it holds no XML element"
	case malformed:
		found = "it is not well-formed XML before its root"
	default:
		return out, metadata, nil
	}
	return out, metadata, notListing(fmt.Sprintf("%s under %q was not answered with a %s: %s", middleware.GetOperationName(ctx), m.prefix, m.root, found))
}

type notListing string

func (n notListing) Error() string { return string(n) }

// remove reads the errors of an answer, which is 200 whatever became of each key
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html).
func (s *s3Store) remove(ctx context.Context, objects []version) (int, error) {
	deleted := 0
	for page := range slices.Chunk(objects, 1000) {
		batch := make([]s3types.ObjectIdentifier, 0, len(page))
		for _, v := range page {
			batch = append(batch, s3types.ObjectIdentifier{Key: &v.key, VersionId: v.id})
		}
		out, err := s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &s.bucket, Delete: &s3types.Delete{Objects: batch, Quiet: new(true)}})
		if err != nil {
			return deleted, refused(err)
		}
		deleted += len(batch) - len(out.Errors)
		if len(out.Errors) > 0 {
			return deleted, keyErrors(out.Errors, out.ResultMetadata)
		}
	}
	return deleted, nil
}

// keyErrors leaves the number of keys out of what a condition quotes, since it changes while the cause stays.
// The log has it.
func keyErrors(errs []s3types.Error, answer middleware.Metadata) error {
	requestID, _ := awsmiddleware.GetRequestIDMetadata(answer)
	hostID, _ := s3.GetHostIDMetadata(answer)
	ids := fmt.Sprintf("RequestID: %s, HostID: %s", requestID, hostID)
	describe := func(e s3types.Error) string {
		key := aws.ToString(e.Key)
		if version := aws.ToString(e.VersionId); version != "" {
			key += " version " + version
		}
		return fmt.Sprintf("%s: %s", key, aws.ToString(e.Message))
	}
	// Ceph answers in the order in which it finishes, and the error is to be the same at each try.
	slices.SortFunc(errs, func(a, b s3types.Error) int {
		return cmp.Or(cmp.Compare(aws.ToString(a.Key), aws.ToString(b.Key)), cmp.Compare(aws.ToString(a.VersionId), aws.ToString(b.VersionId)))
	})
	for _, e := range errs {
		if refusal(aws.ToString(e.Code), 0) {
			return &Refused{
				Code:    aws.ToString(e.Code),
				Message: "keys were not deleted, the first refused " + describe(e),
				Err:     fmt.Errorf("%d of the keys were not deleted, the first refused %s (%s)", len(errs), describe(e), ids),
			}
		}
	}
	first := errs[0]
	return &keyFailure{code: aws.ToString(first.Code), message: aws.ToString(first.Message), text: fmt.Sprintf("%d of the keys were not deleted, the first %s: %s (%s)", len(errs), aws.ToString(first.Code), describe(first), ids)}
}

// keyFailure is an error of a single key that Quote reads as it does the SDK's.
type keyFailure struct {
	code, message, text string
}

func (k *keyFailure) Error() string        { return k.text }
func (k *keyFailure) ErrorCode() string    { return k.code }
func (k *keyFailure) ErrorMessage() string { return k.message }

func (s *s3Store) end(ctx context.Context, key, id string) error {
	_, sent := marker{id: id}.sent()
	return refused(s.abort(ctx, key, sent))
}

func (s *s3Store) abort(ctx context.Context, key string, id *string) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &s.bucket, Key: &key, UploadId: id})
	if api, ok := errors.AsType[smithy.APIError](err); ok && api.ErrorCode() == "NoSuchUpload" {
		return nil
	}
	return err
}

const noSuchBucket = "NoSuchBucket"

// refused returns a Refused for a failed request that no retry would help, and else err.
func refused(err error) error {
	if n, ok := errors.AsType[notListing](err); ok {
		return &Refused{Code: "ListingNotAsked", Message: n.Error(), Err: err}
	}
	status := 0
	if response, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		status = response.HTTPStatusCode()
	}
	lasting := refusal("", status)
	if operation, ok := errors.AsType[*smithy.OperationError](err); ok {
		// A store answers a listing with 400 under a prefix in which it would refuse a key.
		lasting = lasting || strings.HasPrefix(operation.Operation(), "List") && status == http.StatusBadRequest
		lasting = lasting || operation.Operation() == "GetObject" && status == http.StatusNotFound
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		if lasting || refusal(api.ErrorCode(), status) || api.ErrorCode() == noSuchBucket {
			return &Refused{Code: api.ErrorCode(), Message: api.ErrorMessage(), Err: err, gone: api.ErrorCode() == noSuchBucket}
		}
	}
	if lasting {
		message := http.StatusText(status)
		if message == "" {
			message = "HTTP status " + strconv.Itoa(status)
		}
		return &Refused{Code: strconv.Itoa(status), Message: message, Err: err}
	}
	return err
}

// refusal takes a redirect as well, by which S3 answers for a bucket in another region.
// InvalidRequest is what MinIO answers for a key under an object lock
// (https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/api-errors.go#L1073-L1077).
func refusal(code string, status int) bool {
	switch code {
	case "AccessDenied", "AllAccessDisabled", "AccountProblem", "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken",
		"InvalidRequest", "PermanentRedirect", "TemporaryRedirect", "AuthorizationHeaderMalformed", "IllegalLocationConstraintException":
		return true
	}
	return status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotImplemented || status >= 300 && status < 400
}
