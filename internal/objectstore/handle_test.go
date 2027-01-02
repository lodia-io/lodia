// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

const (
	mib      = 1 << 20
	partSize = 16 * mib
)

var (
	savedKey  = saved(objectstore.CauseFirst).Key()
	directory = "snapshots/0123456789abcdef"
	stored    = ownPrefix + "/" + savedKey
)

func handle(t *testing.T, f *storetest.S3) *objectstore.Handle {
	t.Helper()
	storetest.Clean(t)
	return opened(t, location(f, ownPrefix), secret(""))
}

func opened(t *testing.T, l objectstore.Location, c objectstore.Credentials) *objectstore.Handle {
	t.Helper()
	h, err := objectstore.Open(l, c)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func content(size int) []byte {
	return bytes.Repeat([]byte("0123456789abcdef-"), size/17+1)[:size]
}

func put(t *testing.T, h *objectstore.Handle, key string, body []byte) {
	t.Helper()
	if err := h.Put(t.Context(), key, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

func holds(t *testing.T, f *storetest.S3, key string, want []byte) {
	t.Helper()
	got, ok := f.Object(key)
	if !ok || !bytes.Equal(got, want) {
		t.Errorf("the store has %q: %t, with %d bytes, want the %d that were put", key, ok, len(got), len(want))
	}
}

func asked(f *storetest.S3, operation string) int {
	n := 0
	for _, name := range f.Operations() {
		if name == operation {
			n++
		}
	}
	return n
}

func nothingLeft(t *testing.T, f *storetest.S3) {
	t.Helper()
	if left := remaining(f, ""); len(left) > 0 {
		t.Errorf("the store keeps %v, want neither an object nor an upload", left)
	}
}

func times(n int, fault storetest.Fault) []storetest.Fault {
	return slices.Repeat([]storetest.Fault{fault}, n)
}

func TestASaveOfAFewBytesIsAnUploadInParts(t *testing.T) {
	f := storetest.New(t, bucket)
	body := content(1 << 10)
	put(t, handle(t, f), savedKey, body)
	holds(t, f, stored, body)
	if got, want := f.Operations(), []string{"CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload"}; !slices.Equal(got, want) {
		t.Errorf("the store was asked for %v, want %v", got, want)
	}
}

func TestAnAnswerThatSaysNoLengthFailsTheGet(t *testing.T) {
	f := storetest.New(t, bucket)
	f.Canned["GetObject"] = storetest.Canned{Status: http.StatusOK, Body: "some bytes"}
	f.Next("GetObject", storetest.Fault{Answer: true, Bytes: 4})
	if r, size, err := handle(t, f).Get(t.Context(), savedKey); err == nil {
		_ = r.Close()
		t.Errorf("an answer without a length gave a body of %d bytes", size)
	}
}

type closer struct {
	io.Reader
	closed chan struct{}
}

func (c *closer) Close() error {
	close(c.closed)
	return nil
}

func TestAReaderIsClosedAsSoonAsItIsReadNoMore(t *testing.T) {
	refuse := storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}
	for _, c := range []struct {
		name   string
		size   int
		faults map[string]storetest.Fault
		before string
	}{
		{"before its last part is sent", 100, nil, "UploadPart"},
		{"before the upload that failed is ended", partSize + 1, map[string]storetest.Fault{"UploadPart": refuse}, "AbortMultipartUpload"},
		{"where no upload began", partSize + 1, map[string]storetest.Fault{"CreateMultipartUpload": refuse}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			for operation, fault := range c.faults {
				f.Next(operation, fault)
			}
			r := &closer{Reader: bytes.NewReader(content(c.size)), closed: make(chan struct{})}
			hold, ended := make(chan struct{}), make(chan error, 1)
			if c.before != "" {
				f.Next(c.before, storetest.Fault{Hold: hold})
			}
			go func() { ended <- h.Put(t.Context(), savedKey, r) }()
			if c.before != "" {
				f.Await(t, c.before, 1)
				select {
				case <-r.closed:
				default:
					t.Errorf("the reader is open as the store is asked for %s", c.before)
				}
			}
			close(hold)
			if err := <-ended; (err == nil) != (c.faults == nil) {
				t.Errorf("the put ended with %v", err)
			}
			select {
			case <-r.closed:
			default:
				t.Error("the put left its reader open")
			}
		})
	}
}

func TestAnUploadWhoseBeginningWasNotAnsweredIsListed(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	f.Next("CreateMultipartUpload", storetest.Fault{Answer: true, Cut: true})
	put(t, h, savedKey, content(100))
	left, err := h.Unfinished(t.Context(), directory)
	if err != nil || len(left) != 1 || left[0].Key != savedKey {
		t.Fatalf("listed %+v, %v; want the upload whose ID never came", left, err)
	}
	if err := h.End(t.Context(), left[0]); err != nil {
		t.Error(err)
	}
	if got := remaining(f, ""); len(got) != 1 {
		t.Errorf("the store keeps %v, want the object alone", got)
	}
}

func TestAnEndThatFailsIsSaidWithTheUploadsKeyAndID(t *testing.T) {
	f := storetest.New(t, bucket)
	f.Failing["AbortMultipartUpload"] = storetest.Failure{Status: http.StatusForbidden, Code: "AccessDenied"}
	broke := errors.New("the source broke off")
	storetest.Clean(t)
	credentials := secret("")
	credentials["accessKeyID"] = []byte("Denied")
	err := opened(t, location(f, ownPrefix), credentials).Put(t.Context(), savedKey, io.MultiReader(bytes.NewReader(content(partSize)), iotest.ErrReader(broke)))
	_, uploads := f.Under(stored)
	if len(uploads) != 1 {
		t.Fatalf("the store has the uploads %v, want the one that could not be ended", uploads)
	}
	if !errors.Is(err, broke) || !strings.Contains(err.Error(), "the upload "+uploads[0].ID+" of "+savedKey+" was not ended") || !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("got %v, want the reader's error, the upload that is left, and why", err)
	}
	if _, ok := errors.AsType[*objectstore.Refused](err); ok {
		t.Errorf("the refusal of the end stands for the failure of the put: %v", err)
	}
	if got := objectstore.Quote(err); !strings.Contains(got, "the source broke off; its upload was not ended: AccessDenied: ") || strings.Contains(got, uploads[0].ID) || strings.Contains(got, "RequestID") {
		t.Errorf("Quote is %q, want both failures, and neither the upload's ID nor the request's", got)
	}
}

func TestAnUploadWithoutAnIDIsNotGoneOnWith(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	f.Canned["CreateMultipartUpload"] = storetest.Canned{Status: http.StatusOK, Body: "<html>welcome</html>"}
	if err := h.Put(t.Context(), savedKey, bytes.NewReader(content(100))); err == nil {
		t.Error("an upload without an ID was completed")
	}
	refused(t, h.End(t.Context(), objectstore.Upload{Key: savedKey}), "NoUploadID")
	if got := f.Operations(); len(got) != 1 {
		t.Errorf("the store was asked for %v, want the beginning alone", got)
	}
}

func TestAnUploadOfAnotherStartIsListedAndEndedByItself(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	first := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)
	second := first.Add(time.Hour)
	f.Now = func() time.Time { return first }
	f.StartUpload(stored)
	f.Now = func() time.Time { return second }
	f.StartUpload(stored)
	_, began := f.Under(stored)
	want := []objectstore.Upload{{Key: savedKey, ID: began[0].ID, Started: first}, {Key: savedKey, ID: began[1].ID, Started: second}}
	got, err := h.Unfinished(t.Context(), directory)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("listed %+v, %v; want %+v", got, err, want)
	}
	for range 2 {
		if err := h.End(t.Context(), want[0]); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := h.Unfinished(t.Context(), directory); err != nil || !slices.Equal(got, want[1:]) {
		t.Errorf("after the first was ended the store lists %+v, %v; want %+v", got, err, want[1:])
	}
}

func TestAPutReplacesAnEarlierOneWholeAndLeavesItsUpload(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	put(t, h, savedKey, content(200))
	f.StartUpload(stored)
	put(t, h, savedKey, content(100))
	holds(t, f, stored, content(100))
	if uploads, err := h.Unfinished(t.Context(), directory); err != nil || len(uploads) != 1 {
		t.Errorf("listed %+v, %v; want the upload of the earlier try", uploads, err)
	}
}

func TestAnUploadWhoseProcessDiedIsListedAndEnded(t *testing.T) {
	for _, c := range []struct {
		name  string
		part  storetest.Fault
		after int
	}{
		{"after its beginning", storetest.Fault{Hold: make(chan struct{})}, 100},
		{"after a part", storetest.Fault{}, partSize},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Next("UploadPart", c.part)
			r, w := io.Pipe()
			ended := make(chan error, 1)
			ctx, cancel := context.WithCancel(t.Context())
			go func() { ended <- h.Put(ctx, savedKey, r) }()
			if _, err := w.Write(content(c.after)); err != nil {
				t.Fatal(err)
			}
			if c.after < partSize {
				_ = w.Close()
			} else if _, err := w.Write(content(1)); err != nil {
				t.Fatal(err)
			}
			f.Await(t, "UploadPart", 1)
			other := opened(t, location(f, ownPrefix), secret(""))
			left, err := other.Unfinished(t.Context(), directory)
			if err != nil || len(left) != 1 || left[0].Key != savedKey {
				t.Fatalf("listed %+v, %v; want the upload that is left", left, err)
			}
			if err := other.End(t.Context(), left[0]); err != nil {
				t.Fatal(err)
			}
			nothingLeft(t, f)
			cancel()
			_ = w.CloseWithError(context.Canceled)
			if err := <-ended; err == nil {
				t.Error("an upload that another ended was completed")
			}
		})
	}
}

func TestAListingOfUploadsIsReadToItsEnd(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	f.Page = 1
	at := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)
	f.Now = func() time.Time { at = at.Add(time.Minute); return at }
	f.StartUpload(stored, stored, stored, ownPrefix+"/"+directory+"/other", ownPrefix+"/"+directory+"x/object")
	_, began := f.Under(ownPrefix + "/" + directory + "/")
	var uploads []objectstore.Upload
	for _, u := range began {
		uploads = append(uploads, objectstore.Upload{Key: strings.TrimPrefix(u.Key, ownPrefix+"/"), ID: u.ID, Started: u.Started})
	}
	if got, err := h.Unfinished(t.Context(), directory); err != nil || len(uploads) != 4 || !slices.Equal(got, uploads) {
		t.Errorf("listed %+v, %v; want %+v", got, err, uploads)
	}
}

func TestAListingThatSaysThatMoreFollowAndNotFromWhereFails(t *testing.T) {
	nothing := regexp.MustCompile(`<(Contents|Upload|Version|DeleteMarker)>.*</(Contents|Upload|Version|DeleteMarker)>`)
	markers := regexp.MustCompile(`<(Next(?:ContinuationToken|(?:Key|UploadId|VersionId)Marker))>[^<]*</(?:Next(?:ContinuationToken|(?:Key|UploadId|VersionId)Marker))>`)
	for _, l := range ofS3.listings() {
		for name, page := range map[string]func(page int, body string) string{
			"an empty page": func(page int, body string) string {
				if page == 2 {
					return nothing.ReplaceAllString(body, "")
				}
				return body
			},
			"a first page without a marker": func(_ int, body string) string { return markers.ReplaceAllString(body, "") },
			"a later page without a marker": func(page int, body string) string {
				if page == 2 {
					return markers.ReplaceAllString(body, "")
				}
				return body
			},
		} {
			t.Run(l.name+", "+name, func(t *testing.T) {
				p := s3InMemory(t)
				l.plant(p)
				p.page(1)
				before, pages := p.left(), 0
				p.replace(l.operation, func(body string) string { pages++; return page(pages, body) })
				n, err := l.list(t.Context(), p.open(t))
				if n > 0 {
					t.Errorf("got a listing of %d, want none", n)
				}
				refused(t, err, "ListingIncomplete")
				if got := p.left(); !slices.Equal(got, before) {
					t.Errorf("the store keeps %v, want all of %v", got, before)
				}
			})
		}
	}
}

func TestAnEntryWithoutATimeOrASizeFailsItsListing(t *testing.T) {
	objects, uploads := ofS3.listings()[0], ofS3.listings()[2]
	for _, c := range []struct {
		listing listed
		element string
	}{
		{objects, "LastModified"},
		{objects, "Size"},
		{uploads, "Initiated"},
		{uploads, "UploadId"},
	} {
		t.Run(c.element, func(t *testing.T) {
			p := s3InMemory(t)
			telling := ownPrefix + "/" + directory + "/" + p.secrets[0]
			p.Put(telling)
			p.startUpload(telling)
			named := regexp.MustCompile(`<` + c.element + `>[^<]*</` + c.element + `>`)
			p.replace(c.listing.operation, func(body string) string { return named.ReplaceAllString(body, "") })
			_, err := c.listing.list(t.Context(), p.open(t))
			refused(t, err, "ListingIncomplete")
			p.tellsNoSecret(t, err)
		})
	}
}

func TestAnUploadWithoutAnIDFailsTheDeletionOfItsPrefix(t *testing.T) {
	p := s3InMemory(t)
	p.startUpload(stored)
	id := regexp.MustCompile(`<UploadId>[^<]*</UploadId>`)
	p.replace(ofS3.uploads, func(body string) string { return id.ReplaceAllString(body, "") })
	_, err := objectstore.Delete(t.Context(), p.location, p.credentials)
	refused(t, err, "ListingIncomplete")
	if left := p.left(); len(left) != 1 || p.asked(ofS3.end) > 0 {
		t.Errorf("the store keeps %v after %v, want the upload, and no call to end it", left, p.Operations())
	}
}

func TestAVersionWithoutAKeyFailsTheDeletion(t *testing.T) {
	for _, element := range []string{"Version", "DeleteMarker"} {
		t.Run(element, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Versioning = "Enabled"
			f.Put(stored)
			f.DeleteMarker(stored)
			key := regexp.MustCompile(`(<` + element + `>)<Key>[^<]*</Key>`)
			f.Replace["ListObjectVersions"] = func(body string) string { return key.ReplaceAllString(body, "$1") }
			refused(t, h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)), "KeyOutsideThePrefix")
		})
	}
}

func TestADeletedSaveLeavesNoVersionAndItsNeighboursStay(t *testing.T) {
	for _, versioning := range []string{"", "Enabled", "Suspended"} {
		t.Run("versioning "+versioning, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Page = 2
			f.Put(stored)
			if versioning != "" {
				f.Versioning = "Enabled"
				f.Put(stored, stored)
				f.DeleteMarker(stored)
				f.Put(stored)
				f.Versioning = versioning
				f.Put(stored)
			}
			neighbours := []string{stored + "x", ownPrefix + "/" + saved(objectstore.CauseAsked).Key(), ownPrefix + "x/" + savedKey}
			f.Put(neighbours...)
			f.StartUpload(stored)
			if err := h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)); err != nil {
				t.Fatal(err)
			}
			entries, uploads := f.Under("")
			var kept []string
			for _, e := range entries {
				kept = append(kept, e.Key)
			}
			if !slices.Equal(kept, neighbours) || len(uploads) != 1 {
				t.Errorf("the store keeps %v, want the neighbours and the upload alone", remaining(f, ""))
			}
		})
	}
}

func TestASaveThatTheStoreKeepsIsNotDeleted(t *testing.T) {
	f := storetest.New(t, bucket)
	f.Put(stored)
	f.KeyErrors[stored] = "AccessDenied"
	refused(t, handle(t, f).DeleteSave(t.Context(), saved(objectstore.CauseFirst)), "AccessDenied")
}

func TestWhatIsNoSaveIsNotDeleted(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	for name, edit := range map[string]func(*objectstore.Save){
		"no cause":                     func(s *objectstore.Save) { s.Cause = "" },
		"a cause that leads elsewhere": func(s *objectstore.Save) { s.Cause = "first.db.zst/../other" },
		"a revision below zero":        func(s *objectstore.Save) { s.Revision = -1 },
		"a year of five digits":        func(s *objectstore.Save) { s.Time = time.Date(12026, 1, 1, 0, 0, 0, 0, time.UTC) },
	} {
		save := saved(objectstore.CauseFirst)
		edit(&save)
		t.Run(name, func(t *testing.T) { refused(t, h.DeleteSave(t.Context(), save), "NotASave") })
	}
	if calls := f.Operations(); len(calls) > 0 {
		t.Errorf("the store was asked for %v, want nothing", calls)
	}
}

func each(h *objectstore.Handle, key string) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"Put":        func(ctx context.Context) error { return h.Put(ctx, key, strings.NewReader("x")) },
		"Get":        func(ctx context.Context) error { _, _, err := h.Get(ctx, key); return err },
		"List":       func(ctx context.Context) error { _, err := h.List(ctx, key); return err },
		"Unfinished": func(ctx context.Context) error { _, err := h.Unfinished(ctx, key); return err },
		"End":        func(ctx context.Context) error { return h.End(ctx, objectstore.Upload{Key: key, ID: "upload-1"}) },
	}
}

func TestAKeyThatLeavesThePrefixIsRefusedBeforeAnyRequest(t *testing.T) {
	f := storetest.New(t, bucket)
	h := handle(t, f)
	for _, key := range []string{
		"", ".", "..", "../" + objectUID + "x/v2", "snapshots/../../x", "snapshots/..", "/snapshots/x", "snapshots//x", "snapshots/./x", "snapshots/",
		"snapshots/\x00", "snapshots/\n", "snapshots/\u0085", "snapshots/\uFFFE", "snapshots/\uFFFF",
	} {
		for name, call := range each(h, key) {
			t.Run(fmt.Sprintf("%s of %q", name, key), func(t *testing.T) { refused(t, call(t.Context()), "NotACleanKey") })
		}
	}
	if calls := f.Operations(); len(calls) > 0 {
		t.Errorf("the store was asked for %v, want nothing", calls)
	}
}

func TestAHandleIsRefusedWhereADeletionIs(t *testing.T) {
	storetest.Clean(t)
	l := objectstore.Location{Provider: "S3", Bucket: bucket, Prefix: "prod"}
	_, err := objectstore.Open(l, secret(""))
	refused(t, err, "NotAnObjectsPrefix")
	l.Prefix = ownPrefix
	_, err = objectstore.Open(l, objectstore.Credentials{})
	refused(t, err, "CredentialsUnusable")
}

func TestAHandleKeepsTheCredentialsThatItWasMadeWith(t *testing.T) {
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	credentials := secret("")
	h := opened(t, location(f, ownPrefix), credentials)
	copy(credentials["accessKeyID"], "another-key----")
	credentials["region"] = []byte("us-west-2")
	put(t, h, savedKey, content(100))
	for _, signed := range f.Signatures() {
		if signed != "the-tenants-key eu-central-1" {
			t.Errorf("a request was signed by %q, want the key and the region of the handle's making", signed)
		}
	}
}

func overTLS(t *testing.T, f *storetest.S3, h2 bool, pipes *storetest.Pipes) (objectstore.Location, objectstore.Credentials, *x509.CertPool) {
	t.Helper()
	server := storetest.Unstarted(f, pipes)
	server.EnableHTTP2 = h2
	server.Config.ConnContext = f.Config.ConnContext
	server.StartTLS()
	t.Cleanup(server.Close)
	l, c, pool := location(f, ownPrefix), secret(""), x509.NewCertPool()
	l.Endpoint = server.URL
	c["trustedCaCert"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	pool.AddCert(server.Certificate())
	return l, c, pool
}

func TestAPartCarriesAChecksumOnlyWhereTheSecretAsksForOne(t *testing.T) {
	for _, tls := range []bool{false, true} {
		for asks, want := range map[string]bool{"": false, "when_required": false, "when_supported": true} {
			t.Run(fmt.Sprintf("%q over TLS: %t", asks, tls), func(t *testing.T) {
				storetest.Clean(t)
				f := storetest.New(t, bucket)
				l, c := location(f, ownPrefix), secret("")
				if tls {
					l, c, _ = overTLS(t, f, false, nil)
				}
				if asks != "" {
					c["requestChecksumCalculation"] = []byte(asks)
				}
				body := content(partSize + 100)
				put(t, opened(t, l, c), savedKey, body)
				holds(t, f, stored, body)
				for _, request := range f.Requests() {
					var carried []string
					for name := range maps.Keys(request.Header) {
						if strings.HasPrefix(name, "X-Amz-Checksum") || strings.HasPrefix(name, "X-Amz-Sdk-Checksum") || name == "X-Amz-Trailer" {
							carried = append(carried, name)
						}
					}
					names := request.Operation == "CreateMultipartUpload" || request.Operation == "UploadPart"
					if !want && len(carried) > 0 || want && names && len(carried) == 0 {
						t.Errorf("%s carries %v, want a checksum or its algorithm: %t", request.Operation, carried, want)
					}
				}
			})
		}
	}
}
