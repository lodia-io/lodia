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

// S3Credentials are read as etcd-backup-restore v0.46.0 reads them (pkg/snapstore/s3_snapstore.go#L50-L65, #L106-L139, #L273-L366, pkg/snapstore/utils.go#L221-L235).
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
}

// hostLabel is what a region has to be, since the SDK puts it into a host name.
var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

// ReadJSON reads the file under key into fields.
// The decoder's own error quotes the file, so this one names only a field whose type is wrong.
// No value can stand there, since the decoder passes over every name that fields lacks.
func ReadJSON(credentials Credentials, key string, fields any) error {
	err := json.Unmarshal(credentials[key], fields)
	if err == nil {
		return nil
	}
	if wrong, ok := errors.AsType[*json.UnmarshalTypeError](err); ok && wrong.Field != "" {
		return fmt.Errorf("in the key %s, %s has to be a %s", key, wrong.Field, wrong.Type)
	}
	return fmt.Errorf("the key %s cannot be read as a JSON object", key)
}

// ParseS3 says in its error which key it cannot read, and nothing of what the key holds.
func ParseS3(credentials Credentials) (S3Credentials, error) {
	var parsed S3Credentials
	for _, key := range slices.Sorted(maps.Keys(credentials)) {
		if path.Ext(key) == ".json" {
			if err := ReadJSON(credentials, key, &parsed); err != nil {
				return S3Credentials{}, err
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
		return S3Credentials{}, err
	}
	if parsed.InsecureSkipVerify, err = flag("insecureSkipVerify"); err != nil {
		return S3Credentials{}, err
	}
	parsed.AccessKeyID, parsed.SecretAccessKey = string(credentials["accessKeyID"]), string(credentials["secretAccessKey"])
	parsed.Region, parsed.Endpoint, parsed.TrustedCaCert = text("region"), text("endpoint"), text("trustedCaCert")
	parsed.RequestChecksumCalculation, parsed.ResponseChecksumValidation = text("requestChecksumCalculation"), text("responseChecksumValidation")
	return parsed, nil
}

// s3Client never takes the SDK's default chain of credentials, which would reach the operator's own identity.
// Without accessKeyID the sidecar takes the credentials as a web identity (s3_snapstore.go#L206-L210).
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
	options.HTTPClient = &http.Client{
		Transport: transport,
		// A redirect would carry a signed request to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return s3.New(options), nil
}

func checksum[T ~int](key string, value *string, whenSupported, whenRequired T) (T, error) {
	if value == nil {
		return 0, nil
	}
	switch strings.ToLower(*value) {
	case "when_supported":
		return whenSupported, nil
	case "when_required":
		return whenRequired, nil
	}
	return 0, fmt.Errorf("the key %s is neither when_supported nor when_required", key)
}

func deleteS3(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	client, err := s3Client(location, credentials)
	if err != nil {
		return Progress{}, err
	}
	bucket, prefix := location.Bucket, location.Prefix+"/"
	// A bucket with versions, or with them suspended, keeps what is deleted without its version id.
	// The root of this answer is not checked as the listings' are: SeaweedFS 3.59 answers with a listing of objects, and is right when read as a bucket without versions.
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

func listObjects(ctx context.Context, client *s3.Client, bucket, prefix string, versioned bool) ([]s3types.ObjectIdentifier, error) {
	// The first page alone: the next round lists from the start again, so that a call deletes what it has time for.
	var objects []s3types.ObjectIdentifier
	var truncated *bool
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
		truncated = page.IsTruncated
	} else {
		page, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix}, answersWith("ListBucketResult", prefix))
		if err != nil {
			return nil, err
		}
		for _, object := range page.Contents {
			objects = append(objects, s3types.ObjectIdentifier{Key: object.Key})
		}
		truncated = page.IsTruncated
	}
	if err := ended(prefix, len(objects), truncated); err != nil {
		return nil, err
	}
	for _, object := range objects {
		if err := under(prefix, object.Key); err != nil {
			return nil, err
		}
	}
	return objects, nil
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

// under is for a store or a gateway that ignores the prefix of a listing.
func under(prefix string, key *string) error {
	if !strings.HasPrefix(aws.ToString(key), prefix) {
		return &Refused{Code: "KeyOutsideThePrefix", Message: fmt.Sprintf("a listing under %q returned the key %q", prefix, aws.ToString(key))}
	}
	return nil
}

// ended is for a store that answers with an empty page and says that more follow
// (https://github.com/gaul/s3proxy/issues/329).
func ended(prefix string, entries int, truncated *bool) error {
	if entries == 0 && aws.ToBool(truncated) {
		return &Refused{Code: "ListingIncomplete", Message: fmt.Sprintf("a listing under %q was answered with an empty page that says that more follow", prefix)}
	}
	return nil
}

// deleteObjects reads the errors of an answer, which is 200 whatever became of each key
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

func abortUploads(ctx context.Context, client *s3.Client, bucket, prefix string) (int, error) {
	page, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: &bucket, Prefix: &prefix}, answersWith("ListMultipartUploadsResult", prefix))
	if err != nil {
		return 0, err
	}
	if err := ended(prefix, len(page.Uploads), page.IsTruncated); err != nil {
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

// done is what a call returns once a request failed: a Refused where no retry would help.
func done(ctx context.Context, progress Progress, err error) (Progress, error) {
	select {
	case <-ctx.Done():
		if errors.Is(err, context.DeadlineExceeded) {
			// A store that never answers would read as a deletion in progress.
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
	// A store answers a listing with 400 under a prefix in which it would refuse a key.
	operation, ok := errors.AsType[*smithy.OperationError](err)
	badListing := ok && strings.HasPrefix(operation.Operation(), "List") && status == http.StatusBadRequest
	switch {
	// As Gardener's providers take it (gardener-extension-provider-aws@v1.76.2 pkg/aws/client/client.go#L354-L366).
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
