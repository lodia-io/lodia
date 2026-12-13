// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"bytes"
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

// S3Credentials are an S3 store's credentials as the sidecar of
// etcd-backup-restore v0.45.3 reads them from its Secret: the first key
// ending in .json, in name order, when one exists, else each from the key of
// its name (pkg/snapstore/s3_snapstore.go#L50-L65, #L106-L139, #L273-L366,
// pkg/snapstore/utils.go#L221-L235).
type S3Credentials struct {
	AccessKeyID                string  `json:"accessKeyID"`
	SecretAccessKey            string  `json:"secretAccessKey"`
	Region                     *string `json:"region"`
	Endpoint                   *string `json:"endpoint,omitempty"`
	S3ForcePathStyle           *bool   `json:"s3ForcePathStyle,omitempty"`
	InsecureSkipVerify         *bool   `json:"insecureSkipVerify,omitempty"`
	TrustedCaCert              *string `json:"trustedCaCert,omitempty"`
	RequestChecksumCalculation *string `json:"requestChecksumCalculation,omitempty"`
	ResponseChecksumValidation *string `json:"responseChecksumValidation,omitempty"`
	RoleARN                    string  `json:"roleARN"`
}

// hostLabel is a region the SDK puts into a host name.
var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

// ParseS3 reads credentials as the sidecar does.
func ParseS3(credentials Credentials) (S3Credentials, error) {
	var parsed S3Credentials
	for _, key := range slices.Sorted(maps.Keys(credentials)) {
		if path.Ext(key) == ".json" {
			if err := json.Unmarshal(credentials[key], &parsed); err != nil {
				return S3Credentials{}, fmt.Errorf("read the key %s: %w", key, err)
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
			return nil, fmt.Errorf("read the key %s: %w", key, err)
		}
		return &b, nil
	}
	var err error
	if parsed.S3ForcePathStyle, err = flag("s3ForcePathStyle"); err != nil {
		return S3Credentials{}, err
	}
	if parsed.InsecureSkipVerify, err = flag("insecureSkipVerify"); err != nil {
		return S3Credentials{}, err
	}
	parsed.AccessKeyID, parsed.SecretAccessKey, parsed.RoleARN = string(credentials["accessKeyID"]), string(credentials["secretAccessKey"]), string(credentials["roleARN"])
	parsed.Region, parsed.Endpoint, parsed.TrustedCaCert = text("region"), text("endpoint"), text("trustedCaCert")
	parsed.RequestChecksumCalculation, parsed.ResponseChecksumValidation = text("requestChecksumCalculation"), text("responseChecksumValidation")
	return parsed, nil
}

// s3Client builds the client from the location and the credentials alone:
// the location's endpoint, which etcd-druid gives the sidecar as
// --store-endpoint-override, over the Secret's, as the sidecar takes them
// (s3_snapstore.go#L86-L97). Credentials the sidecar takes as a web identity,
// without accessKeyID, need a token file in its pod, which the operator has
// not (s3_snapstore.go#L206-L210).
func s3Client(location Location, credentials Credentials) (*s3.Client, error) {
	parsed, err := ParseS3(credentials)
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
		options.BaseEndpoint = new(location.Endpoint)
	}
	if options.RequestChecksumCalculation, err = checksum(parsed.RequestChecksumCalculation, aws.RequestChecksumCalculationWhenSupported, aws.RequestChecksumCalculationWhenRequired); err != nil {
		return nil, &Refused{Code: "CredentialsUnusable", Message: "requestChecksumCalculation: " + err.Error()}
	}
	if options.ResponseChecksumValidation, err = checksum(parsed.ResponseChecksumValidation, aws.ResponseChecksumValidationWhenSupported, aws.ResponseChecksumValidationWhenRequired); err != nil {
		return nil, &Refused{Code: "CredentialsUnusable", Message: "responseChecksumValidation: " + err.Error()}
	}
	// A trusted CA replaces the transport whatever insecureSkipVerify says,
	// as in the sidecar (s3_snapstore.go#L173-L189). A redirect is never
	// followed: it would carry a signed request to another host.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	switch {
	case parsed.TrustedCaCert != nil:
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM([]byte(*parsed.TrustedCaCert))
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	case parsed.InsecureSkipVerify != nil && *parsed.InsecureSkipVerify:
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // #nosec G402 -- the store's credentials Secret asks for it, as the sidecar takes it.
	}
	options.HTTPClient = &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return s3.New(options), nil
}

func checksum[T ~int](value *string, whenSupported, whenRequired T) (T, error) {
	if value == nil {
		return 0, nil
	}
	switch strings.ToLower(*value) {
	case "when_supported":
		return whenSupported, nil
	case "when_required":
		return whenRequired, nil
	}
	return 0, fmt.Errorf("%q is neither when_supported nor when_required", *value)
}

// deleteS3 reads the bucket's versioning first, as the sidecar does
// (s3_snapstore.go#L598-L604): a versioned or suspended bucket keeps a
// version or a delete marker of every key deleted without its version id, so
// it is listed by versions and deleted by version id. Each round lists from
// the start, and the prefix is empty once one round finds no object and no
// upload under it.
func deleteS3(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	client, err := s3Client(location, credentials)
	if err != nil {
		return Progress{}, err
	}
	bucket, prefix := location.Bucket, location.Prefix+"/"
	// Its root is not checked as the listings' are: SeaweedFS 3.59 answers with a
	// listing of objects, and is right when read as a bucket without versions.
	versioning, err := client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: &bucket})
	if err != nil {
		return done(ctx, Progress{}, err)
	}
	versioned := versioning.Status == s3types.BucketVersioningStatusEnabled || versioning.Status == s3types.BucketVersioningStatusSuspended
	var progress Progress
	for {
		objects, err := listObjects(ctx, client, bucket, prefix, versioned)
		if err != nil {
			return done(ctx, progress, err)
		}
		deleted, err := deleteObjects(ctx, client, bucket, objects)
		progress.Deleted += deleted
		if err != nil {
			return done(ctx, progress, err)
		}
		aborted, err := abortUploads(ctx, client, bucket, prefix)
		progress.Deleted += aborted
		if err != nil {
			return done(ctx, progress, err)
		}
		if len(objects) == 0 && aborted == 0 {
			progress.Empty = true
			return progress, nil
		}
		select {
		case <-ctx.Done():
			return progress, nil
		default:
		}
	}
}

// listObjects is the first page of what lies under prefix: at most 1,000
// keys, the most one DeleteObjects takes.
func listObjects(ctx context.Context, client *s3.Client, bucket, prefix string, versioned bool) ([]s3types.ObjectIdentifier, error) {
	var objects []s3types.ObjectIdentifier
	if versioned {
		page, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: &bucket, Prefix: &prefix}, answersWith("ListVersionsResult", prefix))
		if err != nil {
			return nil, err
		}
		for _, version := range page.Versions {
			objects = append(objects, s3types.ObjectIdentifier{Key: version.Key, VersionId: version.VersionId})
		}
		for _, marker := range page.DeleteMarkers {
			objects = append(objects, s3types.ObjectIdentifier{Key: marker.Key, VersionId: marker.VersionId})
		}
	} else {
		page, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix}, answersWith("ListBucketResult", prefix))
		if err != nil {
			return nil, err
		}
		for _, object := range page.Contents {
			objects = append(objects, s3types.ObjectIdentifier{Key: object.Key})
		}
	}
	for _, object := range objects {
		if err := under(prefix, object.Key); err != nil {
			return nil, err
		}
	}
	return objects, nil
}

// answersWith adds a middleware to one listing call that refuses a 2xx answer
// that is not well-formed XML before its root, or whose XML root is neither
// root nor Error: the SDK reads an answer by the names of its elements
// whatever its root, Error aside, which it takes for a 500, so an empty body,
// text or JSON without < or &, or XML of another kind, reads as an empty page,
// and it fails one that is not well formed before its root.
func answersWith(root, prefix string) func(*s3.Options) {
	return func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(&listingRoot{root: root, prefix: prefix}, middleware.After)
		})
	}
}

// listingRoot is added at the end of the deserialize step, which runs from its
// end back, so that it reads the answer before the operation's deserializer.
// A 2xx answer whose root is Error is left to the SDK, which takes it for a
// 500, and so is one whose body fails to read or whose XML declaration the
// decoder refuses, an encoding it cannot read or a version other than 1.0;
// one that is not well formed before its root is refused.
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

// notListing is an answer that is neither the listing asked nor an error
// answer; done turns it into a refusal.
type notListing string

func (n notListing) Error() string { return string(n) }

// under refuses a listed key outside prefix, so that a store or a gateway
// that ignores a listing's prefix has nothing of another object deleted.
func under(prefix string, key *string) error {
	if !strings.HasPrefix(aws.ToString(key), prefix) {
		return &Refused{Code: "KeyOutsideThePrefix", Message: fmt.Sprintf("a listing under %q returned the key %q", prefix, aws.ToString(key))}
	}
	return nil
}

// deleteObjects deletes objects, at most 1,000 a request, and reads every
// error of the answer, which is 200 whatever each key's outcome
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html).
func deleteObjects(ctx context.Context, client *s3.Client, bucket string, objects []s3types.ObjectIdentifier) (int, error) {
	deleted := 0
	for batch := range slices.Chunk(objects, 1000) {
		out, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &bucket, Delete: &s3types.Delete{Objects: batch, Quiet: new(true)}})
		if err != nil {
			return deleted, err
		}
		deleted += len(batch) - len(out.Errors)
		if len(out.Errors) > 0 {
			return deleted, keyErrors(out.Errors, out.ResultMetadata)
		}
	}
	return deleted, nil
}

// keyErrors is the first refusal among a DeleteObjects answer's errors, or a
// failure naming the first error. Neither message holds how many keys the
// answer failed, which changes as keys go while the cause stays; Err and Error
// hold it for the log, with the IDs of the answer, which its errors lack.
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

// keyFailure is the first error of a DeleteObjects answer that is no refusal:
// Quote reads its code and message, Error names the count and the key.
type keyFailure struct {
	code, message, text string
}

func (k *keyFailure) Error() string        { return k.text }
func (k *keyFailure) ErrorCode() string    { return k.code }
func (k *keyFailure) ErrorMessage() string { return k.message }

// abortUploads aborts the incomplete multipart uploads under prefix, at
// most a page of 1,000, and says how many.
func abortUploads(ctx context.Context, client *s3.Client, bucket, prefix string) (int, error) {
	page, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: &bucket, Prefix: &prefix}, answersWith("ListMultipartUploadsResult", prefix))
	if err != nil {
		return 0, err
	}
	for _, upload := range page.Uploads {
		if err := under(prefix, upload.Key); err != nil {
			return 0, err
		}
	}
	aborted := 0
	for _, upload := range page.Uploads {
		_, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: upload.Key, UploadId: upload.UploadId})
		var api smithy.APIError
		if err != nil && (!errors.As(err, &api) || api.ErrorCode() != "NoSuchUpload") {
			return aborted, err
		}
		aborted++
	}
	return aborted, nil
}

// done is what a call returns once a request failed: a bucket that is gone
// leaves nothing to delete, as Gardener's providers take it
// (gardener-extension-provider-aws@v1.76.2 pkg/aws/client/client.go#L354-L366);
// a refusal is Refused, and so is a listing answered with 400 whatever its
// code, as a store answers a prefix it would refuse a key under, which no
// retry changes, and so is an answer that is neither the listing asked nor an
// error answer; anything else is the error, which the reconciler retries with
// its backoff. A call that ran out of its budget returns what it did, or
// an error when it did nothing, since a store that never answers would else
// read as a deletion in progress.
func done(ctx context.Context, progress Progress, err error) (Progress, error) {
	select {
	case <-ctx.Done():
		if errors.Is(err, context.DeadlineExceeded) {
			if progress.Deleted == 0 {
				return progress, &stalled{budget: budget, cause: err}
			}
			return progress, nil
		}
	default:
	}
	if n, ok := errors.AsType[notListing](err); ok {
		return progress, &Refused{Code: "ListingNotAsked", Message: n.Error(), Err: err}
	}
	var api smithy.APIError
	status := 0
	if response, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		status = response.HTTPStatusCode()
	}
	operation, ok := errors.AsType[*smithy.OperationError](err)
	badListing := ok && strings.HasPrefix(operation.Operation(), "List") && status == http.StatusBadRequest
	switch {
	case errors.As(err, &api) && api.ErrorCode() == "NoSuchBucket":
		return Progress{Empty: true, Deleted: progress.Deleted}, nil
	case errors.As(err, &api) && (refusal(api.ErrorCode(), status) || badListing):
		return progress, &Refused{Code: api.ErrorCode(), Message: api.ErrorMessage(), Err: err}
	case refusal("", status) || badListing:
		message := http.StatusText(status)
		if message == "" {
			message = "HTTP status " + strconv.Itoa(status)
		}
		return progress, &Refused{Code: strconv.Itoa(status), Message: message, Err: err}
	}
	return progress, err
}

// refusal says whether an error code or an HTTP status is the store's
// refusal: credentials rejected, a delete not permitted, an object locked or
// retained, which S3 answers AccessDenied, or a bucket in another region,
// which it redirects.
func refusal(code string, status int) bool {
	switch code {
	case "AccessDenied", "AllAccessDisabled", "AccountProblem", "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken",
		"ObjectLocked", "PermanentRedirect", "TemporaryRedirect", "AuthorizationHeaderMalformed", "IllegalLocationConstraintException":
		return true
	}
	return status == http.StatusUnauthorized || status == http.StatusForbidden || status >= 300 && status < 400
}
