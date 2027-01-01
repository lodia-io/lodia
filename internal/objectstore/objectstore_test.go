// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"bytes"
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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func TestMain(m *testing.M) {
	os.Exit(storetest.Run(m))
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

func location(f *storetest.S3, prefix string) objectstore.Location {
	return objectstore.Location{Provider: "S3", Endpoint: f.URL, Bucket: bucket, Prefix: prefix}
}

func deleteAll(t *testing.T, f *storetest.S3, l objectstore.Location, c objectstore.Credentials) objectstore.Progress {
	t.Helper()
	progress, err := objectstore.Delete(t.Context(), l, c)
	if err != nil {
		t.Fatal(err)
	}
	if !progress.Empty {
		t.Fatalf("Delete found the prefix not empty after deleting %d", progress.Deleted)
	}
	for _, signed := range f.Signatures() {
		if signed != "the-tenants-key eu-central-1" {
			t.Errorf("a request was signed by %q, want the Secret's key in its region", signed)
		}
	}
	return progress
}

func remaining(f *storetest.S3, prefix string) []string {
	entries, uploads := f.Under(prefix)
	var left []string
	for _, e := range entries {
		kind := "version"
		if e.Marker {
			kind = "marker"
		}
		left = append(left, fmt.Sprintf("%s %s %s", kind, e.Key, e.VersionID))
	}
	for _, u := range uploads {
		left = append(left, "upload "+u.Key)
	}
	return left
}

func TestAnUnversionedPrefixIsDeletedAndItsNeighboursKept(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Page = 2
	f.Put(ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2", ownPrefix+"/v2/Incr-00000021-00000030-3", ownPrefix+"/v2/Incr-00000031-00000040-4", ownPrefix+"/v2/Incr-00000041-00000050-5")
	f.StartUpload(ownPrefix+"/v2/Full-00000000-00000060-6", ownPrefix+"/v2/Full-00000000-00000070-7", ownPrefix+"/v2/Full-00000000-00000080-8")
	neighbour := ownPrefix + "x"
	f.Put(neighbour+"/v2/Full-00000000-00000010-1", "prod/"+namespaceUID+"/controlplanes/other/v2/Full-1")
	f.StartUpload(neighbour + "/v2/Full-00000000-00000020-2")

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
	for _, prefix := range f.Listed() {
		if prefix != ownPrefix+"/" {
			t.Errorf("a listing asked for prefix %q, want %q", prefix, ownPrefix+"/")
		}
	}
}

func TestAVersionedPrefixIsDeletedVersionByVersion(t *testing.T) {
	for _, versioning := range []string{"Enabled", "Suspended"} {
		t.Run(versioning, func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			f.Versioning = "Enabled"
			f.Page = 3
			full, delta := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2"
			f.Put(full, full, delta)
			f.DeleteMarker(delta)
			f.Put(ownPrefix + "/v2/Incr-00000021-00000030-3")
			f.StartUpload(ownPrefix + "/v2/Full-00000000-00000040-4")
			neighbour := ownPrefix + "x/v2/Full-00000000-00000010-1"
			f.Put(neighbour, neighbour)
			f.DeleteMarker(neighbour)
			f.Versioning = versioning

			deleteAll(t, f, location(f, ownPrefix), secret(""))
			if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
				t.Errorf("left under the prefix: %v", left)
			}
			if left := remaining(f, ownPrefix+"x/"); len(left) != 3 {
				t.Errorf("the neighbour keeps %v, want its two versions and its marker", left)
			}
			if slices.ContainsFunc(f.Calls(), func(call string) bool { return strings.Contains(call, "list-type=2") }) {
				t.Error("a versioned bucket was listed by ListObjectsV2, which shows no version and no marker")
			}
		})
	}
}

func TestEmptyComesOnlyFromAListing(t *testing.T) {
	storetest.Clean(t)
	defer objectstore.SetBudget(time.Second)()
	f := storetest.New(t, bucket)
	kept := ownPrefix + "/v2/Full-00000000-00000010-1"
	f.Put(kept, ownPrefix+"/v2/Incr-00000011-00000020-2")
	f.Sticky[kept] = true
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	if err != nil {
		t.Fatal(err)
	}
	if progress.Empty {
		t.Fatalf("Delete says the prefix is empty while it holds %v", remaining(f, ownPrefix+"/"))
	}
}

func TestAnUploadKeepsThePrefixFromEmpty(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.StartUpload(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, f, location(f, ownPrefix), secret(""))
	if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("left under the prefix: %v", left)
	}
	if !slices.ContainsFunc(f.Calls(), func(call string) bool { return strings.HasPrefix(call, "DELETE uploadId=") }) {
		t.Error("no upload was aborted")
	}
}

func TestUploadsBeyondOnePageAreAllAbortedBeforeThePrefixIsEmpty(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Page = 2
	f.StartUpload(ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Full-00000000-00000020-2", ownPrefix+"/v2/Full-00000000-00000030-3")
	progress := deleteAll(t, f, location(f, ownPrefix), secret(""))
	if progress.Deleted != 3 {
		t.Errorf("Delete says it deleted %d, want the 3 uploads", progress.Deleted)
	}
	if left := remaining(f, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("Delete says the prefix is empty while it holds %v", left)
	}
}

func TestAnUploadGoneBeforeItIsAbortedDoesNotFailTheCall(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Finishing = true
	f.StartUpload(ownPrefix + "/v2/Full-00000000-00000010-1")
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	if err != nil || !progress.Empty {
		t.Fatalf("got %+v, %v; want the prefix empty, since the upload that was gone needs no abort", progress, err)
	}
	if !slices.ContainsFunc(f.Calls(), func(call string) bool { return strings.HasPrefix(call, "DELETE uploadId=") }) {
		t.Error("no upload was aborted, so the test holds nothing")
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

func TestAGoneBucketLeavesNothingToDelete(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Gone = true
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
		{"an expired token", http.StatusBadRequest, "ExpiredToken"},
		{"a token that is no token", http.StatusBadRequest, "InvalidToken"},
		{"a bucket the region's constraint refuses", http.StatusBadRequest, "IllegalLocationConstraintException"},
		{"a gateway without GetBucketVersioning", http.StatusNotImplemented, "NotImplemented"},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			f.RefuseStatus, f.RefuseCode = c.status, c.code
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			refused(t, err, c.code)
		})
	}
	t.Run("a redirect is not followed", func(t *testing.T) {
		storetest.Clean(t)
		elsewhere := storetest.New(t, bucket)
		redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", elsewhere.URL+r.URL.RequestURI())
			storetest.Error(w, http.StatusMovedPermanently, "PermanentRedirect")
		}))
		t.Cleanup(redirecting.Close)
		l := objectstore.Location{Provider: "S3", Endpoint: redirecting.URL, Bucket: bucket, Prefix: ownPrefix}
		_, err := objectstore.Delete(t.Context(), l, secret(""))
		refused(t, err, "PermanentRedirect")
		if calls := elsewhere.Calls(); len(calls) > 0 {
			t.Errorf("the redirect was followed: %v", calls)
		}
	})
}

func TestAListingAnsweredWith400IsRefused(t *testing.T) {
	for _, c := range []struct {
		operation, versioning string
		answer                storetest.Failure
		refused               bool
	}{
		{"ListObjectsV2", "", storetest.Failure{Status: http.StatusBadRequest, Code: "InvalidArgument"}, true},
		{"ListObjectVersions", "Enabled", storetest.Failure{Status: http.StatusBadRequest, Code: "InvalidArgument"}, true},
		{"ListMultipartUploads", "", storetest.Failure{Status: http.StatusBadRequest, Code: "InvalidArgument"}, true},
		{"ListObjectsV2", "", storetest.Failure{Status: http.StatusInternalServerError, Code: "InternalError"}, false},
		{"GetBucketVersioning", "", storetest.Failure{Status: http.StatusBadRequest, Code: "InvalidArgument"}, false},
	} {
		t.Run(fmt.Sprintf("%s answered %d %s", c.operation, c.answer.Status, c.answer.Code), func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			f.Versioning = c.versioning
			f.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
			f.Failing[c.operation] = c.answer
			progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			if progress.Empty {
				t.Fatalf("Delete says the prefix is empty after %s was answered %d", c.operation, c.answer.Status)
			}
			if c.refused {
				refused(t, err, c.answer.Code)
				return
			}
			var r *objectstore.Refused
			if err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), c.answer.Code) {
				t.Fatalf("got %v, want a failure naming %s", err, c.answer.Code)
			}
		})
	}
}

func TestOnlyAnObjectsOwnPrefixIsDeleted(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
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
	if calls := f.Calls(); len(calls) > 0 {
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
		plant      func(f *storetest.S3, key string)
	}{
		{"an object", "", func(f *storetest.S3, key string) { f.Put(key) }},
		{"a version", "Enabled", func(f *storetest.S3, key string) { f.Put(key) }},
		{"a delete marker", "Enabled", func(f *storetest.S3, key string) { f.DeleteMarker(key) }},
		{"an upload", "", func(f *storetest.S3, key string) { f.StartUpload(key) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			f.Versioning = c.versioning
			f.IgnorePrefix = true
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
			for _, call := range f.Calls() {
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

type listing struct {
	name, operation, root, versioning, element string
}

var listings = []listing{
	{"ListObjectsV2", "ListObjectsV2", "ListBucketResult", "", "Name"},
	{"ListObjectVersions", "ListObjectVersions", "ListVersionsResult", "Enabled", "Name"},
	{"ListMultipartUploads of an unversioned bucket", "ListMultipartUploads", "ListMultipartUploadsResult", "", "Bucket"},
	{"ListMultipartUploads of a versioned bucket", "ListMultipartUploads", "ListMultipartUploadsResult", "Enabled", "Bucket"},
}

func (l listing) store(t *testing.T) *storetest.S3 {
	t.Helper()
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Versioning = l.versioning
	l.plant(f, ownPrefix+"/v2/Full-00000000-00000010-1")
	return f
}

func (l listing) plant(f *storetest.S3, key string) {
	if l.operation == "ListMultipartUploads" {
		f.StartUpload(key)
		return
	}
	f.Put(key)
}

func (l listing) refusedAndUntouched(t *testing.T, f *storetest.S3, progress objectstore.Progress, err error, found string) {
	t.Helper()
	refused(t, err, "ListingNotAsked")
	var r *objectstore.Refused
	errors.As(err, &r)
	if want := fmt.Sprintf("%s under %q was not answered with a %s: %s", l.operation, ownPrefix+"/", l.root, found); r.Message != want {
		t.Errorf("the refusal says %q, want %q", r.Message, want)
	}
	if strings.Contains(err.Error(), "RequestID") || r.Err == nil || !strings.Contains(r.Err.Error(), "RequestID: request-") {
		t.Errorf("the refusal says %q and keeps %v, want its text without the IDs of the request and the call's error with them", err, r.Err)
	}
	if progress != (objectstore.Progress{}) {
		t.Errorf("Delete says %+v after an answer that is not the listing asked", progress)
	}
	untouched(t, f)
}

func untouched(t *testing.T, f *storetest.S3) {
	t.Helper()
	for _, call := range f.Calls() {
		if strings.HasPrefix(call, http.MethodPost+" ") || strings.HasPrefix(call, http.MethodDelete+" ") {
			t.Errorf("the store was asked to delete after an answer that is not the listing asked: %s", call)
		}
	}
	if left := remaining(f, ownPrefix+"/"); len(left) != 1 {
		t.Errorf("the prefix keeps %v, want what was planted", left)
	}
}

func echoing(element string, name, prefix *string) func(string) string {
	set := func(body, element string, value *string) string {
		pattern := regexp.MustCompile(`<` + element + `>[^<]*</` + element + `>`)
		if value == nil {
			return pattern.ReplaceAllLiteralString(body, "")
		}
		return pattern.ReplaceAllLiteralString(body, "<"+element+">"+storetest.Escaped(*value)+"</"+element+">")
	}
	return func(body string) string {
		return set(set(body, element, name), "Prefix", prefix)
	}
}

func TestAnAnswerThatIsNotTheListingAskedIsRefused(t *testing.T) {
	asked := ownPrefix + "/"
	snapshot := ownPrefix + "/v2/Full-00000000-00000010-1"
	document := func(root, body string) string {
		return `<?xml version="1.0" encoding="UTF-8"?><` + root + ` xmlns="` + storetest.Namespace + `">` + body + `</` + root + `>`
	}
	carrying := func(element, entries string) string {
		return `<` + element + `>` + bucket + `</` + element + `><Prefix>` + asked + `</Prefix>` + entries
	}
	for _, answer := range []struct {
		name, body, root string
	}{
		{"an empty body", "", ""},
		{"text", "OK", ""},
		{"JSON", `{"status":"ok"}`, ""},
		{"an XHTML page", `<?xml version="1.0"?><html xmlns="http://www.w3.org/1999/xhtml"><head><title>Welcome</title></head><body><p>It works</p></body></html>`, "html"},
		{"a ListAllMyBucketsResult that carries the prefix asked", document("ListAllMyBucketsResult", `<Owner><ID>owner</ID></Owner><Buckets><Bucket><Name>`+bucket+`</Name></Bucket></Buckets><Prefix>`+asked+`</Prefix>`), "ListAllMyBucketsResult"},
		{"a listing whose root is spelled in another case", document("listbucketresult", carrying("Name", `<Contents><Key>`+snapshot+`</Key><Size>1</Size></Contents>`)), "listbucketresult"},
		{"an object listing", document("ListBucketResult", carrying("Name", `<Contents><Key>`+snapshot+`</Key><Size>1</Size></Contents>`)), "ListBucketResult"},
		{"a versions listing", document("ListVersionsResult", carrying("Name", `<Version><Key>`+snapshot+`</Key><VersionId>null</VersionId><IsLatest>true</IsLatest></Version>`)), "ListVersionsResult"},
		{"an uploads listing", document("ListMultipartUploadsResult", carrying("Bucket", `<Upload><Key>`+snapshot+`</Key><UploadId>upload-1</UploadId></Upload>`)), "ListMultipartUploadsResult"},
	} {
		for _, l := range listings {
			if answer.root == l.root {
				continue
			}
			t.Run(l.name+" answered with "+answer.name, func(t *testing.T) {
				f := l.store(t)
				f.Replace[l.operation] = func(string) string { return answer.body }
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				found := "it holds no XML element"
				if answer.root != "" {
					found = fmt.Sprintf("its root is %q", answer.root)
				}
				l.refusedAndUntouched(t, f, progress, err, found)
			})
		}
	}
}

func TestAnEmptyPageThatSaysThatMoreFollowIsRefused(t *testing.T) {
	for _, l := range listings {
		t.Run(l.name, func(t *testing.T) {
			f := l.store(t)
			f.Page = 0
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			refused(t, err, "ListingIncomplete")
		})
	}
}

func TestAnAnswerWithTheRootAskedIsTakenWhateverItNames(t *testing.T) {
	asked := ownPrefix + "/"
	for _, c := range []struct {
		name   string
		answer func(l listing) func(string) string
	}{
		{"its root in no namespace", func(listing) func(string) string {
			return func(body string) string { return strings.Replace(body, ` xmlns="`+storetest.Namespace+`"`, "", 1) }
		}},
		{"an XML declaration and a comment before its root", func(listing) func(string) string {
			return func(body string) string { return `<?xml version="1.0" encoding="UTF-8"?><!-- a gateway --> ` + body }
		}},
		{"another bucket", func(l listing) func(string) string { return echoing(l.element, new("another-bucket"), new(asked)) }},
		{"the bucket in another case", func(l listing) func(string) string {
			return echoing(l.element, new(strings.ToUpper(bucket)), new(asked))
		}},
		{"no bucket", func(l listing) func(string) string { return echoing(l.element, nil, new(asked)) }},
		{"an empty bucket", func(l listing) func(string) string { return echoing(l.element, new(""), new(asked)) }},
		{"another prefix", func(l listing) func(string) string {
			return echoing(l.element, new(bucket), new("prod/"+namespaceUID+"/controlplanes/other/"))
		}},
		{"the prefix in another case", func(l listing) func(string) string {
			return echoing(l.element, new(bucket), new(strings.ToUpper(asked)))
		}},
		{"an empty prefix", func(l listing) func(string) string { return echoing(l.element, new(bucket), new("")) }},
		{"no prefix", func(l listing) func(string) string { return echoing(l.element, new(bucket), nil) }},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered with "+c.name, func(t *testing.T) {
				f := l.store(t)
				f.Replace[l.operation] = c.answer(l)
				deleteAll(t, f, location(f, ownPrefix), secret(""))
				if left := remaining(f, ownPrefix+"/"); len(left) != 0 {
					t.Errorf("the prefix keeps %v, want nothing", left)
				}
			})
		}
	}
}

func TestAKeyOutsideThePrefixIsRefusedWhateverTheListingNames(t *testing.T) {
	foreign := "prod/" + namespaceUID + "/controlplanes/other/v2/Full-00000000-00000010-1"
	for _, c := range []struct {
		name   string
		prefix *string
	}{
		{"another prefix", new("prod/" + namespaceUID + "/controlplanes/other/")},
		{"no prefix", nil},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered with "+c.name, func(t *testing.T) {
				f := l.store(t)
				f.IgnorePrefix = true
				l.plant(f, foreign)
				f.Replace[l.operation] = echoing(l.element, new(bucket), c.prefix)
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				refused(t, err, "KeyOutsideThePrefix")
				if progress != (objectstore.Progress{}) {
					t.Errorf("Delete says %+v after a listing outside the prefix", progress)
				}
				if left := remaining(f, foreign); len(left) != 1 {
					t.Errorf("the key outside the prefix keeps %v, want what was planted", left)
				}
			})
		}
	}
}

func TestAnErrorRootIsLeftToTheSDK(t *testing.T) {
	for _, c := range []struct {
		name, root, code string
		refused          bool
	}{
		{"an InternalError", "Error", "InternalError", false},
		{"an AccessDenied", "Error", "AccessDenied", true},
		{"an InternalError under a root in capitals", "ERROR", "InternalError", false},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered 200 with "+c.name, func(t *testing.T) {
				f := l.store(t)
				f.Replace[l.operation] = func(string) string {
					return `<?xml version="1.0" encoding="UTF-8"?><` + c.root + `><Code>` + c.code + `</Code><Message>the fake store answers ` + c.code + `</Message></` + c.root + `>`
				}
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				if progress.Empty {
					t.Fatalf("Delete says the prefix is empty after %s was answered with an error", l.operation)
				}
				var r *objectstore.Refused
				switch {
				case c.refused:
					refused(t, err, c.code)
				case err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), c.code):
					t.Fatalf("got %v, want a failure naming %s", err, c.code)
				}
				untouched(t, f)
			})
		}
	}
}

func TestOnlyAnAnswerOf2xxIsCheckedForItsRoot(t *testing.T) {
	for _, c := range []struct {
		name    string
		answer  storetest.Canned
		code    string
		refused bool
	}{
		{"204 with an empty body", storetest.Canned{Status: http.StatusNoContent, Body: ""}, "ListingNotAsked", true},
		{"503 with an empty body", storetest.Canned{Status: http.StatusServiceUnavailable, Body: ""}, "ServiceUnavailable", false},
		{"403 with an HTML page", storetest.Canned{Status: http.StatusForbidden, Body: `<html><head><title>403 Forbidden</title></head><body><h1>Forbidden</h1></body></html>`}, "Forbidden", true},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered "+c.name, func(t *testing.T) {
				f := l.store(t)
				f.Canned[l.operation] = c.answer
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				if progress.Empty {
					t.Fatalf("Delete says the prefix is empty after %s was answered %d", l.operation, c.answer.Status)
				}
				var r *objectstore.Refused
				switch {
				case c.code == "ListingNotAsked":
					l.refusedAndUntouched(t, f, progress, err, "it holds no XML element")
					return
				case c.refused:
					refused(t, err, c.code)
				case err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), c.code):
					t.Fatalf("got %v, want a failure naming %s", err, c.code)
				}
				untouched(t, f)
			})
		}
	}
}

func TestAPageLongerThanTheDecodersFirstReadIsDeletedWhole(t *testing.T) {
	for _, l := range listings {
		t.Run(l.name, func(t *testing.T) {
			f := l.store(t)
			keys := []string{ownPrefix + "/v2/Full-00000000-00000010-1"}
			for i := 2; i <= 40; i++ {
				keys = append(keys, fmt.Sprintf("%s/v2/Incr-%08d-%08d-%d", ownPrefix, i*10+1, i*10+10, i))
			}
			if size := len(strings.Join(keys, "")); size <= 4096 {
				t.Fatalf("the keys come to %d bytes, want a page longer than the 4,096 the XML decoder reads first", size)
			}
			for _, key := range keys[1:] {
				l.plant(f, key)
			}
			progress := deleteAll(t, f, location(f, ownPrefix), secret(""))
			if progress.Deleted != len(keys) {
				t.Errorf("Delete says it deleted %d, want %d", progress.Deleted, len(keys))
			}
			if left := remaining(f, ownPrefix+"/"); len(left) != 0 {
				t.Errorf("the prefix keeps %v, want nothing", left)
			}
		})
	}
}

func TestAnAnswerNotWellFormedBeforeItsRootIsRefused(t *testing.T) {
	for _, answer := range []struct{ name, body string }{
		{"JSON holding &", `{"next":"/x?a=1&b=2"}`},
		{"minified HTML", `<!doctype html><html lang=en>`},
		{"text holding &", "OK & fine"},
		{"text holding <", "1 < 2"},
		{"XML that ends inside a token before its root", `<?xml version="1.0"?><ListBucketResult xmlns="`},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered with "+answer.name, func(t *testing.T) {
				f := l.store(t)
				f.Replace[l.operation] = func(string) string { return answer.body }
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				l.refusedAndUntouched(t, f, progress, err, "it is not well-formed XML before its root")
			})
		}
	}
}

func TestABodyTheTransportCutsBeforeItsRootIsAFailureAndNotARefusal(t *testing.T) {
	for _, l := range listings {
		t.Run(l.name, func(t *testing.T) {
			f := l.store(t)
			f.Replace[l.operation] = func(string) string { return `<?xml version="1.0" encoding="UTF-8"?><` + l.root + ` xmlns="` }
			f.Declared[l.operation] = 1024
			progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
			var r *objectstore.Refused
			if err == nil || errors.As(err, &r) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("got %v, want a failure to read the answer", err)
			}
			if progress.Empty {
				t.Error("Delete says the prefix is empty after an answer it could not read")
			}
			untouched(t, f)
		})
	}
}

func TestAnXMLDeclarationTheDecoderRefusesIsAFailureAndNotARefusal(t *testing.T) {
	for _, declaration := range []struct{ name, text, cause string }{
		{"an encoding it cannot read", `<?xml version="1.0" encoding="ISO-8859-1"?>`, "ISO-8859-1"},
		{"version 1.1", `<?xml version="1.1"?>`, "unsupported version"},
	} {
		for _, l := range listings {
			t.Run(l.name+" answered with "+declaration.name, func(t *testing.T) {
				f := l.store(t)
				f.Replace[l.operation] = func(body string) string { return declaration.text + body }
				progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
				var r *objectstore.Refused
				if err == nil || errors.As(err, &r) || !strings.Contains(err.Error(), declaration.cause) {
					t.Fatalf("got %v, want the failure to decode the answer", err)
				}
				if progress.Empty {
					t.Error("Delete says the prefix is empty after an answer it could not read")
				}
			})
		}
	}
}

func TestAnotherProviderIsNeverCalled(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	for _, provider := range []string{"GCS", "ABS", "Swift", "", "s3"} {
		l := location(f, ownPrefix)
		l.Provider = provider
		_, err := objectstore.Delete(t.Context(), l, secret(""))
		refused(t, err, "ProviderUnsupported")
	}
	if calls := f.Calls(); len(calls) > 0 {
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
		{"a JSON file that does not parse", func(c objectstore.Credentials) { c["credentials.json"] = []byte("%") }, "CredentialsUnreadable"},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "the-operators-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "the-operators-secret")
			t.Setenv("AWS_REGION", "us-east-1")
			f := storetest.New(t, bucket)
			credentials := secret("")
			c.edit(credentials)
			_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), credentials)
			refused(t, err, c.code)
			for key, value := range credentials {
				if len(value) > 0 && strings.Contains(err.Error(), string(value)) {
					t.Errorf("the refusal %q holds the value of the key %s", err, key)
				}
			}
			if calls := f.Calls(); len(calls) > 0 {
				t.Errorf("the store was called with credentials the client cannot use: %v", calls)
			}
		})
	}
}

func TestAJSONFileThatCannotBeReadIsToldWithoutWhatItHolds(t *testing.T) {
	for file, want := range map[string]string{
		`{"accessKeyID":"spike","s3ForcePathStyle":"spike"}`: "in the key credentials.json, s3ForcePathStyle has to be a bool",
		`{"accessKeyID":"spike","SecretAccessKey":123456}`:   "in the key credentials.json, SecretAccessKey has to be a string",
		`{"region":{"spike":{"spike":"spike"}}}`:             "in the key credentials.json, region has to be a string",
		`{"secretAccessKey":"spike\`:                         "the key credentials.json cannot be read as a JSON object",
		`["spike"]`:                                          "the key credentials.json cannot be read as a JSON object",
	} {
		if _, err := objectstore.ParseS3(objectstore.Credentials{"credentials.json": []byte(file)}); err == nil || err.Error() != want {
			t.Errorf("the file %s is refused with %v, want %q", file, err, want)
		}
	}
}

func TestNothingButTheSecretSignsAndPointsTheCalls(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	operators := storetest.New(t, bucket)
	operators.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "the-operators-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "the-operators-secret")
	t.Setenv("AWS_SESSION_TOKEN", "the-operators-token")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("AWS_ENDPOINT_URL", operators.URL)
	t.Setenv("AWS_ENDPOINT_URL_S3", operators.URL)
	f.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, f, location(f, ownPrefix), secret(""))
	if len(f.Signatures()) == 0 {
		t.Fatal("no request was signed")
	}
	if calls := operators.Calls(); len(calls) > 0 {
		t.Errorf("a call went to the environment's endpoint: %v", calls)
	}
}

func TestTheLocationsEndpointComesBeforeTheSecrets(t *testing.T) {
	storetest.Clean(t)
	recorded, inSecret := storetest.New(t, bucket), storetest.New(t, bucket)
	recorded.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
	deleteAll(t, recorded, location(recorded, ownPrefix), secret(inSecret.URL))
	if calls := inSecret.Calls(); len(calls) > 0 {
		t.Errorf("a call went to the Secret's endpoint while the location names one: %v", calls)
	}
	if left := remaining(recorded, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("left under the prefix: %v", left)
	}

	inSecret.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
	withoutEndpoint := location(inSecret, ownPrefix)
	withoutEndpoint.Endpoint = ""
	deleteAll(t, inSecret, withoutEndpoint, secret(inSecret.URL))
	if left := remaining(inSecret, ownPrefix+"/"); len(left) > 0 {
		t.Errorf("the Secret's endpoint was not used without the location's: %v left", left)
	}
}

func TestTheFirstJSONKeyIsTheCredentials(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Put(ownPrefix + "/v2/Full-00000000-00000010-1")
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
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Block = make(chan struct{})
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
	for len(f.Calls()) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("three calls did not reach the store: %v", f.Calls())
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
	close(f.Block)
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
		storetest.Identify(w)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "<html>not an S3 answer")
	}))
	t.Cleanup(server.Close)
	return objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}
}

func TestAFailureIsQuotedWithoutItsRequestsIDs(t *testing.T) {
	f := storetest.New(t, bucket)
	f.Failing["GetBucketVersioning"] = storetest.Failure{Status: http.StatusBadRequest, Code: "InvalidArgument"}
	for _, c := range []struct {
		name     string
		location objectstore.Location
		want     string
	}{
		{"an API error", location(f, ownPrefix), "InvalidArgument: the fake store answers InvalidArgument"},
		{"an HTTP response without one", notS3(t, http.StatusBadRequest), "HTTP status 400"},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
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
			storetest.Clean(t)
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
	lookup := func(port int) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{
			Err:  fmt.Sprintf("read udp 10.0.0.7:%d->10.96.0.10:53: read: connection refused", port),
			Name: "store.example.com", Server: "10.96.0.10:53", IsTemporary: true,
		}}
	}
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
		{"a refused lookup", [2]error{lookup(40312), lookup(40978)}, "dial tcp: lookup store.example.com on 10.96.0.10:53: temporary failure in name resolution"},
	} {
		t.Run(c.name, func(t *testing.T) {
			first, second := sendFailure(c.cause[0]), sendFailure(c.cause[1])
			if first.Error() == second.Error() {
				t.Fatalf("the two failures read alike, %q", first)
			}
			for _, err := range []error{first, second, c.cause[0], c.cause[1]} {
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

func TestAHostThatDoesNotExistIsQuotedAsSuch(t *testing.T) {
	err := sendFailure(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "store.example.com", Server: "10.96.0.10:53", IsNotFound: true}})
	if got, want := objectstore.Quote(err), "dial tcp: lookup store.example.com on 10.96.0.10:53: no such host"; got != want {
		t.Errorf("Quote is %q, want %q", got, want)
	}
}

func TestACutConnectionIsQuotedWithoutTheUploadAndThePart(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	var quoted [2]string
	for i := range quoted {
		f.Next("UploadPart", times(i, storetest.Fault{})...)
		f.Next("UploadPart", times(3, storetest.Fault{Answer: true, Cut: true})...)
		err := h.Put(t.Context(), savedKey, bytes.NewReader(content(2*partSize)))
		request, ok := errors.AsType[*url.Error](err)
		if named := fmt.Sprintf("partNumber=%d&uploadId=upload-%d", i+1, i+1); !ok || !strings.Contains(request.URL, named) {
			t.Fatalf("got %v, want the failure of a request that names %s", err, named)
		}
		quoted[i] = objectstore.Quote(err)
		if want := `Put "` + f.URL + `": ` + request.Err.Error(); quoted[i] != want {
			t.Errorf("Quote is %q, want %q", quoted[i], want)
		}
	}
	if quoted[0] != quoted[1] {
		t.Errorf("two tries that were cut at two parts are quoted as %q", quoted)
	}
}

func TestACallThatDeletedNothingWithinItsBudgetIsAFailure(t *testing.T) {
	storetest.Clean(t)
	defer objectstore.SetBudget(200 * time.Millisecond)()
	f := storetest.New(t, bucket)
	f.Block = make(chan struct{})
	t.Cleanup(func() { close(f.Block) })
	kept := ownPrefix + "/v2/Full-00000000-00000010-1"
	f.Put(kept)
	progress, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
	var r *objectstore.Refused
	if err == nil || errors.As(err, &r) || progress.Empty || progress.Deleted != 0 {
		t.Fatalf("got %+v, %v; want a failure, since the store deleted nothing", progress, err)
	}
	if got, want := objectstore.Quote(err), "the store deleted nothing within 200ms"; got != want {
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
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	first, second, third := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2", ownPrefix+"/v2/Incr-00000021-00000030-3"
	f.Put(first, second, third)
	f.KeyErrors[first], f.KeyErrors[second] = "InternalError", "InternalError"
	var failures [2]error
	for i := range failures {
		_, failures[i] = objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
		delete(f.KeyErrors, second)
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

func TestAKeysRefusalNamesTheFirstKeyByNameAndNoCount(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	first, second := ownPrefix+"/v2/Full-00000000-00000010-1", ownPrefix+"/v2/Incr-00000011-00000020-2"
	f.Put(first, second, ownPrefix+"/v2/Incr-00000021-00000030-3")
	f.KeyErrors[first], f.KeyErrors[second], f.Backwards = "AccessDenied", "AccessDenied", true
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
			delete(f.KeyErrors, second)
		}
	}
}

func TestAKeysRefusalNamesTheSameVersionInWhateverOrderTheStoreAnswers(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.Versioning = "Enabled"
	key := ownPrefix + "/v2/Full-00000000-00000010-1"
	f.Put(key, key)
	f.KeyErrors[key] = "AccessDenied"
	for _, backwards := range []bool{false, true} {
		f.Backwards = backwards
		_, err := objectstore.Delete(t.Context(), location(f, ownPrefix), secret(""))
		refused(t, err, "AccessDenied")
		if want := "the first refused " + key + " version v1: "; !strings.Contains(err.Error(), want) {
			t.Errorf("answered backwards: %t, the refusal says %q, want %q in it", backwards, err, want)
		}
	}
}

func TestARefusalKeepsTheStoresError(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	f.RefuseStatus, f.RefuseCode = http.StatusForbidden, "AccessDenied"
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
	const decoding = "deserialization failed, XML syntax error on line 1: unexpected EOF"
	for _, c := range []struct {
		name, body string
	}{
		{"a body cut short", `<?xml version="1.0"?><VersioningConfiguration xmlns="` + storetest.Namespace + `"><Stat`},
		{"a web server's page", "<html>not an S3 answer"},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				storetest.Identify(w)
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
				Err:      &smithy.DeserializationError{Err: reset},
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

func TestAStoreWhoseCertificateNobodySignedIsCalledOnlyWhereTheSecretSaysSoAndNamesNoCA(t *testing.T) {
	now := time.Now()
	_, another := tlsStore(t, &x509.Certificate{NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)})
	for _, c := range []struct {
		name   string
		edit   func(objectstore.Credentials)
		called bool
	}{
		{"no CA", func(objectstore.Credentials) {}, false},
		{"insecureSkipVerify", func(c objectstore.Credentials) { c["insecureSkipVerify"] = []byte("true") }, true},
		{"insecureSkipVerify beside another store's CA", func(c objectstore.Credentials) {
			c["insecureSkipVerify"], c["trustedCaCert"] = []byte("true"), another["trustedCaCert"]
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			server := httptest.NewTLSServer(f)
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			t.Cleanup(server.Close)
			credentials := secret("")
			c.edit(credentials)
			progress, err := objectstore.Delete(t.Context(), objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}, credentials)
			if _, unsigned := errors.AsType[x509.UnknownAuthorityError](err); unsigned == c.called || c.called && err != nil {
				t.Errorf("got %v, want a failure of the store's certificate: %t", err, !c.called)
			}
			if calls := f.Calls(); progress.Empty != c.called || len(calls) > 0 != c.called {
				t.Errorf("Delete says the prefix is empty: %t, after the calls %v, want both: %t", progress.Empty, calls, c.called)
			}
		})
	}
}

func TestAnExpiredCertificateIsQuotedWithoutTheCurrentTime(t *testing.T) {
	storetest.Clean(t)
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

func TestACertificateInDateThatIsRefusedForAnotherReasonIsQuotedWithIt(t *testing.T) {
	storetest.Clean(t)
	now := time.Now()
	location, credentials := tlsStore(t, &x509.Certificate{
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	_, err := objectstore.Delete(t.Context(), location, credentials)
	if err == nil || !strings.Contains(err.Error(), "incompatible key usage") {
		t.Fatalf("got %v, want a failure that names the key usage", err)
	}
	if got, want := objectstore.Quote(err), `Get "`+location.Endpoint+`": tls: failed to verify certificate: x509: certificate specifies an incompatible key usage`; got != want {
		t.Errorf("Quote is %q, want %q", got, want)
	}
}

func TestAKeysAnswerKeepsItsRequestsIDsForTheLogAndOutOfTheQuote(t *testing.T) {
	for _, c := range []struct {
		code    string
		refused bool
	}{
		{"InternalError", false},
		{"AccessDenied", true},
		{"InvalidRequest", true},
	} {
		t.Run(c.code, func(t *testing.T) {
			storetest.Clean(t)
			f := storetest.New(t, bucket)
			key := ownPrefix + "/v2/Full-00000000-00000010-1"
			f.Put(key)
			f.KeyErrors[key] = c.code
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
			for _, id := range []string{storetest.DeleteRequestID, storetest.DeleteHostID} {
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
