// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/objectstore"
)

var metadataRequests atomic.Int64

func TestMain(m *testing.M) {
	os.Exit(isolated(m))
}

func isolated(m *testing.M) int {
	home, err := os.MkdirTemp("", "objectstore-home-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(home) }()
	for _, env := range os.Environ() {
		if name, _, _ := strings.Cut(env, "="); strings.HasPrefix(name, "AWS_") {
			if err := os.Unsetenv(name); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		}
	}
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		metadataRequests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer metadata.Close()
	for name, value := range map[string]string{
		"HOME":                              home,
		"XDG_CONFIG_HOME":                   home,
		"AWS_CONFIG_FILE":                   filepath.Join(home, "no-config"),
		"AWS_SHARED_CREDENTIALS_FILE":       filepath.Join(home, "no-credentials"),
		"AWS_EC2_METADATA_SERVICE_ENDPOINT": metadata.URL,
	} {
		if err := os.Setenv(name, value); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	code := m.Run()
	if n := metadataRequests.Load(); n > 0 {
		fmt.Fprintf(os.Stderr, "%d requests reached the instance metadata service\n", n)
		return 1
	}
	return code
}

const (
	namespaceUID = "0c4f5d6e-1a2b-4c3d-8e9f-0a1b2c3d4e5f"
	objectUID    = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2918"
	bucket       = "lodia-backups"
)

var ownPrefix = "prod/" + namespaceUID + "/controlplanes/" + objectUID

func secret(endpoint string) objectstore.Credentials {
	c := objectstore.Credentials{
		"accessKeyID":      []byte("the-tenants-key"),
		"secretAccessKey":  []byte("the-tenants-secret"),
		"region":           []byte("eu-central-1"),
		"s3ForcePathStyle": []byte("true"),
	}
	if endpoint != "" {
		c["endpoint"] = []byte(endpoint)
	}
	return c
}

func location(f *fakeS3, prefix string) objectstore.Location {
	return objectstore.Location{Provider: "S3", Endpoint: f.URL, Bucket: bucket, Prefix: prefix}
}

func clean(t *testing.T) {
	t.Helper()
	before := metadataRequests.Load()
	t.Cleanup(func() {
		if n := metadataRequests.Load() - before; n > 0 {
			t.Errorf("%d requests reached the instance metadata service", n)
		}
	})
}

func deleteAll(t *testing.T, f *fakeS3, l objectstore.Location, c objectstore.Credentials) objectstore.Progress {
	t.Helper()
	progress, err := objectstore.Delete(t.Context(), l, c)
	if err != nil {
		t.Fatal(err)
	}
	if !progress.Empty {
		t.Fatalf("Delete found the prefix not empty after deleting %d", progress.Deleted)
	}
	for _, signed := range f.signatures() {
		if signed != "the-tenants-key eu-central-1" {
			t.Errorf("a request was signed by %q, want the Secret's key in its region", signed)
		}
	}
	return progress
}

func remaining(f *fakeS3, prefix string) []string {
	entries, uploads := f.under(prefix)
	var left []string
	for _, e := range entries {
		kind := "version"
		if e.marker {
			kind = "marker"
		}
		left = append(left, fmt.Sprintf("%s %s %s", kind, e.key, e.versionID))
	}
	for _, u := range uploads {
		left = append(left, "upload "+u.key)
	}
	return left
}

func TestAnUnversionedPrefixIsDeletedAndItsNeighboursKept(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.page = 2
	f.put(ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2", ownPrefix+"/v2/Incr-00000021-00000030-3", ownPrefix+"/v2/Incr-00000031-00000040-4", ownPrefix+"/v2/Incr-00000041-00000050-5")
	f.startUpload(ownPrefix+"/v2/Full-00000000-00000060-6", ownPrefix+"/v2/Full-00000000-00000070-7", ownPrefix+"/v2/Full-00000000-00000080-8")
	neighbour := ownPrefix + "x"
	f.put(neighbour+"/v2/Full-00000000-00000010-1", "prod/"+namespaceUID+"/controlplanes/other/v2/Full-1")
	f.startUpload(neighbour + "/v2/Full-00000000-00000020-2")

	progress := deleteAll(t, f, location(f, ownPrefix), secret(""))
	if progress.Deleted != 8 {
		t.Errorf("Delete says it deleted %d, want the 5 objects and 3 uploads", progress.Deleted)
	}
	if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("left under the prefix: %v", left)
	}
	if left := remaining(f, neighbour+"/"); len(left) != 2 {
		t.Errorf("the neighbour %s keeps %v, want its object and its upload", neighbour, left)
	}
	if left := remaining(f, "prod/"+namespaceUID+"/controlplanes/other/"); len(left) != 1 {
		t.Errorf("another prefix keeps %v, want its object", left)
	}
	for _, prefix := range f.listed() {
		if prefix != ownPrefix+"/" {
			t.Errorf("a listing asked for prefix %q, want %q", prefix, ownPrefix+"/")
		}
	}
}

func TestAVersionedPrefixIsDeletedVersionByVersion(t *testing.T) {
	for _, versioning := range []string{"Enabled", "Suspended"} {
		t.Run(versioning, func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			f.versioning = "Enabled"
			f.page = 3
			full, delta := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2"
			f.put(full, full, delta)
			f.deleteMarker(delta)
			f.put(ownPrefix + "/v2/Incr-00000021-00000030-3")
			f.startUpload(ownPrefix + "/v2/Full-00000000-00000040-4")
			neighbour := ownPrefix + "x/v2/Full-00000000-00000010-1"
			f.put(neighbour, neighbour)
			f.deleteMarker(neighbour)
			f.versioning = versioning

			deleteAll(t, f, location(f, ownPrefix), secret(""))
			if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
				t.Errorf("left under the prefix: %v", left)
			}
			if left := remaining(f, ownPrefix+"x/"); len(left) != 3 {
				t.Errorf("the neighbour keeps %v, want its two versions and its marker", left)
			}
			if slices.ContainsFunc(f.calls(), func(call string) bool { return strings.Contains(call, "list-type=2") }) {
				t.Error("a versioned bucket was listed by ListObjectsV2, which shows no version and no marker")
			}
		})
	}
}

func TestEmptyComesOnlyFromAListing(t *testing.T) {
	clean(t)
	defer objectstore.SetBudget(time.Second)()
	f := newFakeS3(t)
	kept := ownPrefix + "/v2/Full-00000000-00000010-1"
	f.put(kept, ownPrefix+"/v2/Incr-00000011-00000020-2")
	f.sticky[kept] = true
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	if err != nil {
		t.Fatal(err)
	}
	if progress.Empty {
		t.Fatalf("Delete says the prefix is empty while it holds %v", remaining(f, ownPrefix+"/"))
	}
}

func TestAnUploadKeepsThePrefixFromEmpty(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.startUpload(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, f, location(f, ownPrefix), secret(""))
	if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("left under the prefix: %v", left)
	}
	if !slices.ContainsFunc(f.calls(), func(call string) bool { return strings.HasPrefix(call, "DELETE uploadId=") }) {
		t.Error("no upload was aborted")
	}
}

func refused(t *testing.T, err error, code string) {
	t.Helper()
	var r *objectstore.Refused
	if !errors.As(err, &r) {
		t.Fatalf("got %v, want a refusal %s", err, code)
	}
	if r.Code != code {
		t.Fatalf("refused with %s (%s), want %s", r.Code, r.Message, code)
	}
}

func TestEachKeysErrorIsRead(t *testing.T) {
	for _, c := range []struct {
		code    string
		refused bool
	}{
		{"AccessDenied", true},
		{"InternalError", false},
	} {
		t.Run(c.code, func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			locked := ownPrefix + "/v2/Full-00000000-00000010-1"
			f.put(locked, ownPrefix+"/v2/Incr-00000011-00000020-2")
			f.keyErrors[locked] = c.code
			progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			if progress.Empty {
				t.Fatal("Delete says the prefix is empty while a key was not deleted")
			}
			if c.refused {
				refused(t, err, c.code)
				return
			}
			var r *objectstore.Refused
			if err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), c.code) {
				t.Fatalf("got %v, want a failure naming %s", err, c.code)
			}
		})
	}
}

func TestAGoneBucketLeavesNothingToDelete(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.gone = true
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	if err != nil || !progress.Empty {
		t.Fatalf("got %+v, %v; want the prefix empty", progress, err)
	}
}

func TestTheStoresRefusalsHold(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		code   string
	}{
		{"a revoked key", http.StatusForbidden, "InvalidAccessKeyId"},
		{"a delete not permitted", http.StatusForbidden, "AccessDenied"},
		{"a bucket in another region", http.StatusMovedPermanently, "PermanentRedirect"},
		{"a region the bucket is not in", http.StatusBadRequest, "AuthorizationHeaderMalformed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			f.refuseStatus, f.refuseCode = c.status, c.code
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			refused(t, err, c.code)
		})
	}
	t.Run("a redirect is not followed", func(t *testing.T) {
		clean(t)
		elsewhere := newFakeS3(t)
		redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", elsewhere.URL+r.URL.RequestURI())
			s3Error(w, http.StatusMovedPermanently, "PermanentRedirect")
		}))
		t.Cleanup(redirecting.Close)
		l := objectstore.Location{Provider: "S3", Endpoint: redirecting.URL, Bucket: bucket, Prefix: ownPrefix}
		_, err := objectstore.Delete(t.Context(), l, secret(""))
		refused(t, err, "PermanentRedirect")
		if calls := elsewhere.calls(); len(calls) > 0 {
			t.Errorf("the redirect was followed: %v", calls)
		}
	})
}

func TestAListingAnsweredWith400IsRefused(t *testing.T) {
	for _, c := range []struct {
		operation, versioning string
		answer                failure
		refused               bool
	}{
		{"ListObjectsV2", "", failure{http.StatusBadRequest, "InvalidArgument"}, true},
		{"ListObjectsV2", "", failure{http.StatusBadRequest, "InvalidRequest"}, true},
		{"ListObjectVersions", "Enabled", failure{http.StatusBadRequest, "InvalidArgument"}, true},
		{"ListMultipartUploads", "", failure{http.StatusBadRequest, "InvalidArgument"}, true},
		{"ListObjectsV2", "", failure{http.StatusInternalServerError, "InternalError"}, false},
		{"GetBucketVersioning", "", failure{http.StatusBadRequest, "InvalidArgument"}, false},
	} {
		t.Run(fmt.Sprintf("%s answered %d %s", c.operation, c.answer.status, c.answer.code), func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			f.versioning = c.versioning
			f.put(ownPrefix + "/v2/Full-00000000-00000010-1")
			f.failing[c.operation] = c.answer
			progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			if progress.Empty {
				t.Fatalf("Delete says the prefix is empty after %s was answered %d", c.operation, c.answer.status)
			}
			if c.refused {
				refused(t, err, c.answer.code)
				return
			}
			var r *objectstore.Refused
			if err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), c.answer.code) {
				t.Fatalf("got %v, want a failure naming %s", err, c.answer.code)
			}
		})
	}
}

func TestOnlyAnObjectsOwnPrefixIsDeleted(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	for _, prefix := range []string{
		"",
		"prod",
		"prod/" + namespaceUID,
		"prod/" + namespaceUID + "/controlplanes",
		"prod/" + namespaceUID + "/controlplanes/",
		ownPrefix + "/",
		ownPrefix + "/v2",
		"prod/" + namespaceUID + "/secrets/" + objectUID,
		"prod/not-a-uid/controlplanes/" + objectUID,
		"prod/" + namespaceUID + "/controlplanes/not-a-uid",
		"prod/" + strings.ToUpper(namespaceUID) + "/controlplanes/" + objectUID,
		namespaceUID + "/" + objectUID,
		"prod//" + namespaceUID + "/controlplanes/" + objectUID,
		"prod/./" + namespaceUID + "/controlplanes/" + objectUID,
		"prod/x/../" + namespaceUID + "/controlplanes/" + objectUID,
		"//" + namespaceUID + "/backups/" + objectUID,
		"/" + namespaceUID + "/backups/" + objectUID,
		"/prod/" + namespaceUID + "/controlplanes/" + objectUID,
		"../" + namespaceUID + "/controlplanes/" + objectUID,
		"../../" + namespaceUID + "/controlplanes/" + objectUID,
		"../x/" + namespaceUID + "/backups/" + objectUID,
		"prod\x01x/" + namespaceUID + "/controlplanes/" + objectUID,
		"prod\x7fx/" + namespaceUID + "/backups/" + objectUID,
		"prod\u0080x/" + namespaceUID + "/controlplanes/" + objectUID,
		"prod\U0000fffex/" + namespaceUID + "/backups/" + objectUID,
	} {
		_, err := objectstore.Delete(t.Context(), location(f, prefix), secret(""))
		refused(t, err, "NotAnObjectsPrefix")
	}
	if calls := f.calls(); len(calls) > 0 {
		t.Errorf("the store was called for a prefix that is not an object's own: %v", calls)
	}
	for _, prefix := range []string{
		namespaceUID + "/controlplanes/" + objectUID,
		"a/b/" + namespaceUID + "/backups/" + objectUID,
		"..prod/" + namespaceUID + "/controlplanes/" + objectUID,
		"prod x/" + namespaceUID + "/controlplanes/" + objectUID,
		"prod+x/" + namespaceUID + "/backups/" + objectUID,
		"pröd/" + namespaceUID + "/controlplanes/" + objectUID,
	} {
		if _, _, ok := objectstore.OwnPrefix(prefix); !ok {
			t.Errorf("%s is refused, and it is an object's own prefix", prefix)
		}
	}
}

func TestAListedKeyOutsideThePrefixRefusesTheCall(t *testing.T) {
	foreign := "prod/" + namespaceUID + "/controlplanes/other/v2/Full-00000000-00000010-1"
	for _, c := range []struct {
		name       string
		versioning string
		plant      func(f *fakeS3, key string)
	}{
		{"an object", "", func(f *fakeS3, key string) { f.put(key) }},
		{"a version", "Enabled", func(f *fakeS3, key string) { f.put(key) }},
		{"a delete marker", "Enabled", func(f *fakeS3, key string) { f.deleteMarker(key) }},
		{"an upload", "", func(f *fakeS3, key string) { f.startUpload(key) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			f.versioning = c.versioning
			f.ignorePrefix = true
			c.plant(f, ownPrefix+"/v2/Full-00000000-00000010-1")
			c.plant(f, foreign)
			progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			refused(t, err, "KeyOutsideThePrefix")
			if !strings.Contains(err.Error(), foreign) {
				t.Errorf("the refusal %q does not name the key %s", err, foreign)
			}
			if progress != (objectstore.Progress{}) {
				t.Errorf("Delete says %+v after a listing outside the prefix", progress)
			}
			for _, call := range f.calls() {
				if strings.HasPrefix(call, http.MethodPost+" ") || strings.HasPrefix(call, http.MethodDelete+" ") {
					t.Errorf("the store was asked to delete after a listing outside the prefix: %s", call)
				}
			}
			if left := remaining(f, ownPrefix+"/"); len(left) != 1 {
				t.Errorf("the prefix keeps %v, want what was planted", left)
			}
			if left := remaining(f, foreign); len(left) != 1 {
				t.Errorf("the key outside the prefix keeps %v, want what was planted", left)
			}
		})
	}
}

func TestAnotherProviderIsNeverCalled(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	for _, provider := range []string{"GCS", "ABS", "Swift", "", "s3"} {
		l := location(f, ownPrefix)
		l.Provider = lodiav1alpha1.StoreProvider(provider)
		_, err := objectstore.Delete(t.Context(), l, secret(""))
		refused(t, err, "ProviderUnsupported")
	}
	if calls := f.calls(); len(calls) > 0 {
		t.Errorf("the store was called for another provider: %v", calls)
	}
}

func TestCredentialsTheClientCannotUseAreRefused(t *testing.T) {
	for _, c := range []struct {
		name string
		edit func(objectstore.Credentials)
		code string
	}{
		{"a web identity", func(c objectstore.Credentials) {
			delete(c, "accessKeyID")
			delete(c, "secretAccessKey")
			c["roleARN"], c["token"] = []byte("arn:aws:iam::123456789012:role/lodia"), []byte("a-token")
		}, "CredentialsUnusable"},
		{"a web identity beside a secret key", func(c objectstore.Credentials) {
			delete(c, "accessKeyID")
			c["roleARN"], c["token"] = []byte("arn:aws:iam::123456789012:role/lodia"), []byte("a-token")
		}, "CredentialsUnusable"},
		{"no secret key", func(c objectstore.Credentials) { delete(c, "secretAccessKey") }, "CredentialsUnusable"},
		{"no region", func(c objectstore.Credentials) { delete(c, "region") }, "CredentialsUnusable"},
		{"a region that is no host label", func(c objectstore.Credentials) { c["region"] = []byte("eu central") }, "CredentialsUnusable"},
		{"a flag that is no bool", func(c objectstore.Credentials) { c["s3ForcePathStyle"] = []byte("yes please") }, "CredentialsUnreadable"},
		{"a checksum setting the sidecar refuses", func(c objectstore.Credentials) { c["requestChecksumCalculation"] = []byte("always") }, "CredentialsUnusable"},
		{"a JSON file without a key", func(c objectstore.Credentials) {
			c["credentials.json"] = []byte(`{"region":"eu-central-1","roleARN":"arn:aws:iam::123456789012:role/lodia","tokenPath":"/var/run/token"}`)
		}, "CredentialsUnusable"},
		{"a JSON file that does not parse", func(c objectstore.Credentials) { c["credentials.json"] = []byte(`{`) }, "CredentialsUnreadable"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clean(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "the-operators-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "the-operators-secret")
			t.Setenv("AWS_REGION", "us-east-1")
			f := newFakeS3(t)
			credentials := secret("")
			c.edit(credentials)
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), credentials)
			refused(t, err, c.code)
			if calls := f.calls(); len(calls) > 0 {
				t.Errorf("the store was called with credentials the client cannot use: %v", calls)
			}
		})
	}
}

func TestNothingButTheSecretSignsAndPointsTheCalls(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	operators := newFakeS3(t)
	operators.put(ownPrefix + "/v2/Full-00000000-00000010-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "the-operators-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "the-operators-secret")
	t.Setenv("AWS_SESSION_TOKEN", "the-operators-token")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("AWS_ENDPOINT_URL", operators.URL)
	t.Setenv("AWS_ENDPOINT_URL_S3", operators.URL)
	f.put(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, f, location(f, ownPrefix), secret(""))
	if len(f.signatures()) == 0 {
		t.Fatal("no request was signed")
	}
	if calls := operators.calls(); len(calls) > 0 {
		t.Errorf("a call went to the environment's endpoint: %v", calls)
	}
}

func TestTheLocationsEndpointComesBeforeTheSecrets(t *testing.T) {
	clean(t)
	recorded, inSecret := newFakeS3(t), newFakeS3(t)
	recorded.put(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, recorded, location(recorded, ownPrefix), secret(inSecret.URL))
	if calls := inSecret.calls(); len(calls) > 0 {
		t.Errorf("a call went to the Secret's endpoint while the location names one: %v", calls)
	}
	if left := remaining(recorded, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("left under the prefix: %v", left)
	}

	inSecret.put(ownPrefix + "/v2/Full-00000000-00000010-1")
	withoutEndpoint := location(inSecret, ownPrefix)
	withoutEndpoint.Endpoint = ""
	deleteAll(t, inSecret, withoutEndpoint, secret(inSecret.URL))
	if left := remaining(inSecret, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("the Secret's endpoint was not used without the location's: %v left", left)
	}
}

func TestTheFirstJSONKeyIsTheCredentials(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.put(ownPrefix + "/v2/Full-00000000-00000010-1")
	credentials := objectstore.Credentials{
		"accessKeyID":     []byte("a-key-the-sidecar-ignores"),
		"secretAccessKey": []byte("a-secret-the-sidecar-ignores"),
		"region":          []byte("us-west-2"),
		"b.json":          []byte(`{"accessKeyID":"not-the-first","secretAccessKey":"s","region":"us-west-2"}`),
		"a.json":          []byte(`{"accessKeyID":"the-tenants-key","secretAccessKey":"the-tenants-secret","region":"eu-central-1","s3ForcePathStyle":true}`),
	}
	deleteAll(t, f, location(f, ownPrefix), credentials)
}

func TestNoCallWaitsForASlot(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.block = make(chan struct{})
	store := objectstore.New(3)
	var wg sync.WaitGroup
	results := make(chan error, 3)
	for range 3 {
		wg.Go(func() {
			_, err := store.Delete(context.Background(), location(f, ownPrefix), secret(""))
			results <- err
		})
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(f.calls()) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("three calls did not reach the store: %v", f.calls())
		}
		time.Sleep(10 * time.Millisecond)
	}
	started := time.Now()
	if _, err := store.Delete(t.Context(), location(f, ownPrefix), secret("")); !errors.Is(err, objectstore.ErrBusy) {
		t.Errorf("a fourth call returned %v, want ErrBusy", err)
	}
	if waited := time.Since(started); waited > time.Second {
		t.Errorf("a fourth call waited %s for a slot", waited)
	}
	close(f.block)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Error(err)
		}
	}
	if _, err := store.Delete(t.Context(), location(f, ownPrefix), secret("")); err != nil {
		t.Errorf("a call once the slots were freed returned %v", err)
	}
}

func notS3(t *testing.T, status int) objectstore.Location {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		identify(w)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "<html>not an S3 answer")
	}))
	t.Cleanup(server.Close)
	return objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}
}

func TestAFailureIsQuotedWithoutItsRequestsIDs(t *testing.T) {
	f := newFakeS3(t)
	f.failing["GetBucketVersioning"] = failure{http.StatusBadRequest, "InvalidArgument"}
	for _, c := range []struct {
		name     string
		location objectstore.Location
		want     string
	}{
		{"an API error", location(f, ownPrefix), "InvalidArgument: the fake store answers InvalidArgument"},
		{"an HTTP response without one", notS3(t, http.StatusBadRequest), "HTTP status 400"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clean(t)
			var failures [2]error
			for i := range failures {
				_, err := objectstore.Delete(t.Context(), c.location, secret(""))
				var r *objectstore.Refused
				if err == nil || errors.As(err, &r) {
					t.Fatalf("got %v, want a failure", err)
				}
				failures[i] = err
			}
			if failures[0].Error() == failures[1].Error() || !strings.Contains(failures[0].Error(), "RequestID: request-") || !strings.Contains(failures[0].Error(), "HostID: host-") {
				t.Fatalf("the SDK says %q and %q, want a text that carries the IDs of its request", failures[0], failures[1])
			}
			for _, err := range failures {
				if got := objectstore.Quote(err); got != c.want {
					t.Errorf("Quote is %q, want %q", got, c.want)
				}
			}
		})
	}
}

func TestAStatusRefusalIsQuotedWithoutItsRequestsIDs(t *testing.T) {
	for _, c := range []struct {
		status int
		want   string
	}{
		{http.StatusForbidden, "403: Forbidden"},
		{306, "306: HTTP status 306"},
	} {
		t.Run(strconv.Itoa(c.status), func(t *testing.T) {
			clean(t)
			_, err := objectstore.Delete(t.Context(), notS3(t, c.status), secret(""))
			refused(t, err, strconv.Itoa(c.status))
			if got := err.Error(); got != c.want {
				t.Errorf("the refusal says %q, want %q", got, c.want)
			}
		})
	}
}

func sendFailure(cause error) error {
	return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{}},
		Err:      &smithyhttp.RequestSendError{Err: &url.Error{Op: "Post", URL: "https://store.example.com/bucket", Err: cause}},
	}}
}

func TestASendFailureIsQuotedWithoutItsAddresses(t *testing.T) {
	for _, c := range []struct {
		name  string
		cause [2]error
		want  string
	}{
		{"a connection reset", [2]error{
			&net.OpError{Op: "read", Net: "tcp", Source: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 7), Port: 40312}, Addr: &net.TCPAddr{IP: net.IPv4(52, 216, 1, 9), Port: 443}, Err: os.NewSyscallError("read", syscall.ECONNRESET)},
			&net.OpError{Op: "read", Net: "tcp", Source: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 7), Port: 40978}, Addr: &net.TCPAddr{IP: net.IPv4(52, 216, 4, 33), Port: 443}, Err: os.NewSyscallError("read", syscall.ECONNRESET)},
		}, "read tcp: read: connection reset by peer"},
		{"a refused dial", [2]error{
			&net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(52, 216, 1, 9), Port: 443}, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)},
			&net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(52, 216, 4, 33), Port: 443}, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)},
		}, "dial tcp: connect: connection refused"},
	} {
		t.Run(c.name, func(t *testing.T) {
			first, second := sendFailure(c.cause[0]), sendFailure(c.cause[1])
			if first.Error() == second.Error() {
				t.Fatalf("the two failures read alike, %q", first)
			}
			for _, err := range []error{first, second} {
				if got := objectstore.Quote(err); got != c.want {
					t.Errorf("Quote is %q, want %q", got, c.want)
				}
			}
		})
	}
}

func TestARefusedConnectionIsQuotedWithoutTheStoresAddress(t *testing.T) {
	stores := [2]*httptest.Server{httptest.NewServer(http.NotFoundHandler()), httptest.NewServer(http.NotFoundHandler())}
	var failures [2]error
	for i, store := range stores {
		store.Close()
		_, failures[i] = objectstore.Delete(t.Context(), objectstore.Location{Provider: "S3", Endpoint: store.URL, Bucket: bucket, Prefix: ownPrefix}, secret(""))
	}
	if failures[0] == nil || failures[1] == nil || failures[0].Error() == failures[1].Error() {
		t.Fatalf("got %v and %v, want two failures that name their own address", failures[0], failures[1])
	}
	for _, err := range failures {
		if got := objectstore.Quote(err); got != "dial tcp: connect: connection refused" {
			t.Errorf("Quote is %q, want the network error without its address", got)
		}
	}
}

func TestASendFailureThatIsNoNetworkErrorIsQuotedAsItIs(t *testing.T) {
	err := sendFailure(errors.New("tls: failed to verify certificate"))
	if got := objectstore.Quote(err); got != err.Error() || !strings.Contains(got, "failed to verify certificate") {
		t.Errorf("Quote is %q, want %q", got, err.Error())
	}
}

func TestACallThatDeletedNothingWithinItsBudgetIsAFailure(t *testing.T) {
	clean(t)
	defer objectstore.SetBudget(200 * time.Millisecond)()
	f := newFakeS3(t)
	f.block = make(chan struct{})
	t.Cleanup(func() { close(f.block) })
	kept := ownPrefix + "/v2/Full-00000000-00000010-1"
	f.put(kept)
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	var r *objectstore.Refused
	if err == nil || errors.As(err, &r) || progress.Empty || progress.Deleted != 0 {
		t.Fatalf("got %+v, %v; want a failure, since the store deleted nothing", progress, err)
	}
	if got, want := objectstore.Quote(err), "the store deleted nothing within a call's 200ms"; got != want {
		t.Errorf("Quote is %q, want %q", got, want)
	}
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "GetBucketVersioning") {
		t.Errorf("the error says %q, want the request that was waiting", err)
	}
	if left := remaining(f, ownPrefix+"/"); len(left) != 1 {
		t.Errorf("left under the prefix: %v", left)
	}
}

func TestAKeysFailureIsQuotedByItsCodeAndMessageAlone(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	first, second, third := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2", ownPrefix+"/v2/Incr-00000021-00000030-3"
	f.put(first, second, third)
	f.keyErrors[first], f.keyErrors[second] = "InternalError", "InternalError"
	var failures [2]error
	for i := range failures {
		_, failures[i] = objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
		delete(f.keyErrors, second)
	}
	for i, count := range []string{"2", "1"} {
		if err := failures[i]; err == nil || !strings.HasPrefix(err.Error(), count+" of the keys were not deleted, the first InternalError: "+first) {
			t.Errorf("the error says %v, want the count %s and the first key", err, count)
		}
		if got, want := objectstore.Quote(failures[i]), "InternalError: the fake store answers InternalError"; got != want {
			t.Errorf("Quote is %q, want %q", got, want)
		}
	}
}

func TestAKeysRefusalNamesItsFirstKeyAndNoCount(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	first, second := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2"
	f.put(first, second, ownPrefix+"/v2/Incr-00000021-00000030-3")
	f.keyErrors[first], f.keyErrors[second] = "AccessDenied", "AccessDenied"
	want := "AccessDenied: keys were not deleted, the first refused " + first + ": the fake store answers AccessDenied"
	for i, count := range []string{"2", "1"} {
		_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
		refused(t, err, "AccessDenied")
		if err.Error() != want {
			t.Errorf("the refusal says %q, want %q", err, want)
		}
		if cause := errors.Unwrap(err); cause == nil || !strings.HasPrefix(cause.Error(), count+" of the keys were not deleted, the first refused "+first) {
			t.Errorf("the refusal's cause is %v, want the count %s", cause, count)
		}
		if i == 0 {
			delete(f.keyErrors, second)
		}
	}
}

func TestARefusalKeepsTheStoresError(t *testing.T) {
	clean(t)
	f := newFakeS3(t)
	f.refuseStatus, f.refuseCode = http.StatusForbidden, "AccessDenied"
	for name, at := range map[string]objectstore.Location{"an API error": location(f, ownPrefix), "a status alone": notS3(t, http.StatusForbidden)} {
		_, err := objectstore.Delete(t.Context(), at, secret(""))
		var r *objectstore.Refused
		if !errors.As(err, &r) {
			t.Fatalf("%s: got %v, want a refusal", name, err)
		}
		if strings.Contains(err.Error(), "RequestID") || r.Err == nil || !strings.Contains(r.Err.Error(), "RequestID: request-") || !errors.Is(err, r.Err) {
			t.Errorf("%s: the refusal says %q and keeps %v, want its text without the IDs of the request and the store's error with them", name, err, r.Err)
		}
	}
}

func TestAnAnswerWhoseBodyFailedIsQuotedByItsCause(t *testing.T) {
	const decoding = "deserialization failed, failed to decode response body, XML syntax error on line 1: unexpected EOF"
	for _, c := range []struct {
		name, body string
	}{
		{"a body cut short", `<?xml version="1.0"?><VersioningConfiguration xmlns="` + s3Namespace + `"><Stat`},
		{"a web server's page", "<html>not an S3 answer"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clean(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				identify(w)
				_, _ = io.WriteString(w, c.body)
			}))
			t.Cleanup(server.Close)
			_, err := objectstore.Delete(t.Context(), objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}, secret(""))
			if err == nil || !strings.Contains(err.Error(), "StatusCode: 200") {
				t.Fatalf("got %v, want a failure of an answer with status 200", err)
			}
			if got := objectstore.Quote(err); got != decoding {
				t.Errorf("Quote is %q, want %q", got, decoding)
			}
		})
	}
	t.Run("a reset inside the body", func(t *testing.T) {
		var failures [2]error
		for i, port := range []int{40312, 40978} {
			reset := &net.OpError{Op: "read", Net: "tcp", Source: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 7), Port: port}, Addr: &net.TCPAddr{IP: net.IPv4(52, 216, 1, 9), Port: 443}, Err: os.NewSyscallError("read", syscall.ECONNRESET)}
			failures[i] = &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusOK}},
				Err:      &smithy.DeserializationError{Err: fmt.Errorf("failed to decode response body, %w", reset)},
			}}
		}
		if failures[0].Error() == failures[1].Error() {
			t.Fatalf("the two failures read alike, %q", failures[0])
		}
		for _, err := range failures {
			if got, want := objectstore.Quote(err), "read tcp: read: connection reset by peer"; got != want {
				t.Errorf("Quote is %q, want %q", got, want)
			}
		}
	})
}

func tlsStore(t *testing.T, template *x509.Certificate) (objectstore.Location, objectstore.Credentials) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template.SerialNumber, template.Subject = big.NewInt(1), pkix.Name{CommonName: "store"}
	template.KeyUsage = x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign
	template.IPAddresses, template.IsCA, template.BasicConstraintsValid = []net.IP{net.IPv4(127, 0, 0, 1)}, true, true
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	server.StartTLS()
	t.Cleanup(server.Close)
	credentials := secret("")
	credentials["trustedCaCert"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}, credentials
}

func TestAnExpiredCertificateIsQuotedWithoutTheCurrentTime(t *testing.T) {
	clean(t)
	location, credentials := tlsStore(t, &x509.Certificate{
		NotBefore: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	_, err := objectstore.Delete(t.Context(), location, credentials)
	if err == nil || !strings.Contains(err.Error(), "current time") {
		t.Fatalf("got %v, want a failure that names the current time", err)
	}
	if got, want := objectstore.Quote(err), "x509: certificate has expired or is not yet valid: valid from 2020-01-01T00:00:00Z to 2021-01-01T00:00:00Z"; got != want {
		t.Errorf("Quote is %q, want %q", got, want)
	}
}

func TestACertificateInDateThatIsRefusedForAnotherReasonIsQuotedAsItIs(t *testing.T) {
	clean(t)
	now := time.Now()
	location, credentials := tlsStore(t, &x509.Certificate{
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	_, err := objectstore.Delete(t.Context(), location, credentials)
	if err == nil || !strings.Contains(err.Error(), "incompatible key usage") {
		t.Fatalf("got %v, want a failure that names the key usage", err)
	}
	if got := objectstore.Quote(err); got != err.Error() || strings.Contains(got, "expired") {
		t.Errorf("Quote is %q, want the error as it is, %q", got, err)
	}
}

func TestAKeysAnswerKeepsItsRequestsIDsForTheLogAndOutOfTheQuote(t *testing.T) {
	for _, c := range []struct {
		code    string
		refused bool
	}{
		{"InternalError", false},
		{"AccessDenied", true},
	} {
		t.Run(c.code, func(t *testing.T) {
			clean(t)
			f := newFakeS3(t)
			key := ownPrefix + "/v2/Full-00000000-00000010-1"
			f.put(key)
			f.keyErrors[key] = c.code
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			logged, shown := err, objectstore.Quote(err)
			if c.refused {
				refused(t, err, c.code)
				var r *objectstore.Refused
				errors.As(err, &r)
				logged, shown = r.Err, err.Error()
			}
			if logged == nil {
				t.Fatal("no error")
			}
			for _, id := range []string{deleteRequestID, deleteHostID} {
				if !strings.Contains(logged.Error(), id) {
					t.Errorf("the error for the log says %q, want the answer's %q", logged, id)
				}
				if strings.Contains(shown, id) {
					t.Errorf("the text a condition quotes says %q, want no %q", shown, id)
				}
			}
		})
	}
}
