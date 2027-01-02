// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

type fake interface {
	Next(operation string, faults ...storetest.Fault)
	Operations() []string
	Await(t testing.TB, operation string, calls int)
	Object(key string) ([]byte, bool)
	Put(keys ...string)
	Write(key string, body []byte)
}

type kind struct {
	name  string
	start func(t *testing.T) *promising

	begin, part, last, list, versions, get, remove string
	uploads, end, versioning, token                string

	forbidden, noObject, noBucket string
}

type promising struct {
	fake
	location    objectstore.Location
	credentials objectstore.Credentials
	secrets     []string
	valued      func(value string) objectstore.Credentials

	page        func(entries int)
	replace     func(operation string, edit func(body string) string)
	keepHistory func(keys ...string)
	startUpload func(keys ...string)
	refuseFirst func(key string)
	dropBucket  func()
	left        func() []string
}

func (p *promising) open(t *testing.T) *objectstore.Handle {
	t.Helper()
	return opened(t, p.location, p.credentials)
}

func (p *promising) asked(operation string) int {
	n := 0
	for _, name := range p.Operations() {
		if name == operation {
			n++
		}
	}
	return n
}

func (p *promising) holds(t *testing.T, key string, want []byte) {
	t.Helper()
	got, ok := p.Object(key)
	if !ok || !bytes.Equal(got, want) {
		t.Errorf("the store has %q: %t, with %d bytes, want the %d that were put", key, ok, len(got), len(want))
	}
}

func (p *promising) tellsNoSecret(t *testing.T, err error) {
	t.Helper()
	words := fmt.Sprint(err, objectstore.Quote(err))
	if r, ok := errors.AsType[*objectstore.Refused](err); ok {
		words += fmt.Sprint(r.Code, r.Message, r.Err)
	}
	for _, secret := range append(p.secrets, "upload_id=") {
		for line := range strings.Lines(secret) {
			if strings.Contains(words, strings.TrimSpace(line)) {
				t.Errorf("the error holds %q: %s", line, words)
			}
		}
	}
}

func (p *promising) nothingLeft(t *testing.T) {
	t.Helper()
	if left := p.left(); len(left) > 0 {
		t.Errorf("the store keeps %v, want nothing", left)
	}
}

func s3InMemory(t *testing.T) *promising {
	t.Helper()
	storetest.Clean(t)
	f := storetest.New(t, bucket)
	const lines = "the-tenants-secret\nin-two\xff-lines"
	credentials := secret("")
	credentials["secretAccessKey"] = []byte(lines)
	return &promising{
		fake: f, location: location(f, ownPrefix), credentials: credentials, secrets: []string{"the-tenants-key", lines},
		valued: func(value string) objectstore.Credentials {
			credentials := secret("")
			credentials["secretAccessKey"] = []byte(value)
			return credentials
		},
		page:    func(entries int) { f.Page = entries },
		replace: func(operation string, edit func(string) string) { f.Replace[operation] = edit },
		keepHistory: func(keys ...string) {
			f.Versioning = "Enabled"
			for _, key := range keys {
				f.Put(key, key)
				f.DeleteMarker(key)
				f.Put(key)
			}
		},
		startUpload: f.StartUpload,
		refuseFirst: func(key string) { f.KeyErrors[key] = "AccessDenied" },
		dropBucket:  func() { f.Gone = true },
		left:        func() []string { return remaining(f, "") },
	}
}

var ofS3 = kind{
	name: "S3", start: s3InMemory,
	begin: "CreateMultipartUpload", part: "UploadPart", last: "CompleteMultipartUpload",
	list: "ListObjectsV2", versions: "ListObjectVersions", get: "GetObject", remove: "DeleteObjects",
	uploads: "ListMultipartUploads", end: "AbortMultipartUpload", versioning: "GetBucketVersioning",
	forbidden: "AccessDenied", noObject: "NoSuchKey", noBucket: "NoSuchBucket",
}

func TestEveryStoreKeepsThePromises(t *testing.T) {
	for _, k := range []kind{ofS3, ofGoogle} {
		t.Run(k.name, func(t *testing.T) { k.keepsThePromises(t) })
	}
}

func (k kind) keepsThePromises(t *testing.T) {
	for _, p := range promises {
		t.Run(p.name, func(t *testing.T) { p.holds(t, k) })
	}
}

var errBroke = errors.New("the source broke off")

var promises = []struct {
	name  string
	holds func(t *testing.T, k kind)
}{
	{"what is put is there whole and comes back whole", func(t *testing.T, k kind) {
		p := k.start(t)
		h := p.open(t)
		for _, size := range []int{1, partSize, 3*partSize + partSize/2} {
			body := content(size)
			put(t, h, savedKey, body)
			p.holds(t, stored, body)
			r, length, err := h.Get(t.Context(), savedKey)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(r)
			if err != nil || !bytes.Equal(got, body) || length != int64(size) {
				t.Errorf("a get of %d bytes gave %d and said %d, %v", size, len(got), length, err)
			}
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		}
	}},
	{"a put replaces an earlier one whole", func(t *testing.T, k kind) {
		p := k.start(t)
		h := p.open(t)
		put(t, h, savedKey, content(200))
		put(t, h, savedKey, content(100))
		p.holds(t, stored, content(100))
		if objects, err := h.List(t.Context(), directory); err != nil || len(objects) != 1 || objects[0].Size != 100 {
			t.Errorf("listed %v, %v; want the later object alone", objects, err)
		}
	}},
	{"a reader that fails leaves nothing", func(t *testing.T, k kind) {
		for _, c := range []struct {
			name string
			size int
			err  error
		}{
			{"before its first byte", 0, errBroke},
			{"inside the first part", 100, errBroke},
			{"at a part's boundary", partSize, errBroke},
			{"inside the last part", partSize + 100, errBroke},
			{"with io.ErrUnexpectedEOF before its first byte", 0, io.ErrUnexpectedEOF},
			{"with io.ErrUnexpectedEOF inside the first part", 100, io.ErrUnexpectedEOF},
			{"with io.ErrUnexpectedEOF at a part's boundary", partSize, io.ErrUnexpectedEOF},
			{"with io.ErrUnexpectedEOF inside the last part", partSize + 100, io.ErrUnexpectedEOF},
			{"with an io.EOF that is wrapped", 100, fmt.Errorf("read the source: %w", io.EOF)},
		} {
			t.Run(c.name, func(t *testing.T) {
				p := k.start(t)
				err := p.open(t).Put(t.Context(), savedKey, io.MultiReader(bytes.NewReader(content(c.size)), iotest.ErrReader(c.err)))
				if !errors.Is(err, c.err) || errors.Is(err, objectstore.ErrOutcomeUnknown) {
					t.Errorf("got %v, want the reader's own error and no doubt", err)
				}
				p.tellsNoSecret(t, err)
				if got := fmt.Sprint(err); !strings.Contains(got, " to "+savedKey+": ") {
					t.Errorf("the error says %q, want the key as the caller gave it", got)
				}
				p.nothingLeft(t)
				if p.asked(k.last) > 0 {
					t.Error("the last call went out after its reader failed")
				}
			})
		}
	}},
	{"a reader without a byte begins nothing", func(t *testing.T, k kind) {
		p := k.start(t)
		if err := p.open(t).Put(t.Context(), savedKey, strings.NewReader("")); err == nil {
			t.Error("an empty reader was put")
		}
		if calls := p.Operations(); len(calls) > 0 {
			t.Errorf("the store was asked for %v, want nothing", calls)
		}
	}},
	{"a reader is closed before the last call goes out", func(t *testing.T, k kind) {
		for name, size := range map[string]int{"of a few bytes": 100, "of two parts": partSize + 1} {
			t.Run(name, func(t *testing.T) {
				p := k.start(t)
				hold, ended := make(chan struct{}), make(chan error, 1)
				p.Next(k.last, storetest.Fault{Hold: hold})
				r := &closer{Reader: bytes.NewReader(content(size)), closed: make(chan struct{})}
				h := p.open(t)
				go func() { ended <- h.Put(t.Context(), savedKey, r) }()
				p.Await(t, k.last, 1)
				select {
				case <-r.closed:
				default:
					t.Error("the reader is still open")
				}
				close(hold)
				if err := <-ended; err != nil {
					t.Error(err)
				}
			})
		}
	}},
	{"a part that fails once is sent again", func(t *testing.T, k kind) {
		for name, fault := range map[string]storetest.Fault{
			"after a 503":                  {Status: http.StatusServiceUnavailable, Code: "backendError"},
			"after a cut inside its bytes": {Bytes: 10 * mib, Cut: true},
			"after its answer was cut":     {Answer: true, Cut: true},
		} {
			t.Run(name, func(t *testing.T) {
				p := k.start(t)
				p.Next(k.part, storetest.Fault{}, fault)
				body := content(2*partSize + 100)
				put(t, p.open(t), savedKey, body)
				p.holds(t, stored, body)
			})
		}
	}},
	{"a call that reads or deletes and fails once is sent again", func(t *testing.T, k kind) {
		for _, c := range k.calls() {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				p := k.start(t)
				p.Put(stored)
				p.Next(c.operation, storetest.Fault{Status: http.StatusServiceUnavailable, Code: "backendError"})
				if err := c.call(t.Context(), p.open(t)); err != nil {
					t.Error(err)
				}
				if got := p.asked(c.operation); got != 2 {
					t.Errorf("the store was asked %d times, want once more after the 503", got)
				}
			})
		}
	}},
	{"a refusal of any call is told as one and leaves nothing half done", func(t *testing.T, k kind) {
		for name, operation := range map[string]string{
			"the beginning": k.begin,
			"a part":        k.part,
			"the last call": k.last,
		} {
			t.Run(name, func(t *testing.T) {
				p := k.start(t)
				p.Next(operation, storetest.Fault{Status: http.StatusForbidden, Code: k.forbidden})
				err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(content(partSize+1)))
				refused(t, err, k.forbidden)
				p.tellsNoSecret(t, err)
				if errors.Is(err, objectstore.ErrOutcomeUnknown) {
					t.Errorf("a refusal leaves a doubt: %v", err)
				}
				p.nothingLeft(t)
			})
		}
		for _, c := range k.calls() {
			t.Run(c.name, func(t *testing.T) {
				p := k.start(t)
				p.Put(stored)
				p.Next(c.operation, storetest.Fault{Status: http.StatusForbidden, Code: k.forbidden})
				err := c.call(t.Context(), p.open(t))
				refused(t, err, k.forbidden)
				p.tellsNoSecret(t, err)
				p.holds(t, stored, []byte("x"))
			})
		}
	}},
	{"a value of the credentials that a store quotes is not told", func(t *testing.T, k kind) {
		putting := func(ctx context.Context, h *objectstore.Handle) error {
			return h.Put(ctx, savedKey, bytes.NewReader(content(partSize+1)))
		}
		deleting := func(ctx context.Context, h *objectstore.Handle) error {
			return h.DeleteSave(ctx, saved(objectstore.CauseFirst))
		}
		for _, c := range append(k.calls(), call{"the token", k.token, putting}, call{"the beginning", k.begin, putting}, call{"a part", k.part, putting}, call{"the last call", k.last, putting},
			call{"the question of versions", k.versioning, deleting}, call{"a listing of versions", k.versions, deleting}) {
			if c.operation == "" {
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				p := k.start(t)
				p.keepHistory(stored)
				for _, secret := range p.secrets {
					said := "the caller " + secret
					for _, space := range []string{" ", "  ", "\r\n", "\n\t", "\u00a0", "\u2028"} {
						said += " or " + strings.Join(strings.Fields(secret), space)
					}
					p.Next(c.operation, storetest.Fault{Status: http.StatusForbidden, Code: k.forbidden, Says: said + " may not"})
					err := c.call(t.Context(), p.open(t))
					refused(t, err, k.forbidden)
					p.tellsNoSecret(t, err)
					if got := objectstore.Quote(err); !strings.Contains(got, "the caller …"+strings.Repeat(" or …", 6)+" may not") {
						t.Errorf("Quote is %q, want the store's words around the value", got)
					}
				}
			})
		}
	}},
	{"a listed key that holds a value of the credentials is told without it", func(t *testing.T, k kind) {
		for name, between := range map[string]string{"a tab": "\t", "a line feed": "\n", "a no-break space": "\u00a0", "a quote": `"`, "a backslash": `\`} {
			for _, l := range k.listings() {
				t.Run(l.name+", "+name, func(t *testing.T) {
					t.Parallel()
					p := k.start(t)
					value := "a-secret" + between + "of-two"
					p.keepHistory(stored + value)
					if p.startUpload != nil {
						p.startUpload(stored + value)
					}
					p.replace(l.operation, func(body string) string { return strings.ReplaceAll(body, ownPrefix, "elsewhere") })
					_, err := l.list(t.Context(), opened(t, p.location, p.valued(value)))
					refused(t, err, "KeyOutsideThePrefix")
					want := strings.Replace(stored, ownPrefix, "elsewhere", 1) + `…"`
					for _, words := range []string{err.Error(), objectstore.Quote(err)} {
						if !strings.HasSuffix(words, want) {
							t.Errorf("the words are %s, want them to end with %s", words, want)
						}
					}
				})
			}
		}
	}},
	{"a code is told as the store gave it, whatever the credentials hold", func(t *testing.T, k kind) {
		for name, kept := range map[string]storetest.Fault{
			"of a refusal": {Status: http.StatusForbidden, Code: k.forbidden},
			"of a failure": {Status: http.StatusInternalServerError, Code: "internalError"},
		} {
			for _, value := range []string{kept.Code[1:4], kept.Code} {
				t.Run(name+" that has "+value+" in it", func(t *testing.T) {
					t.Parallel()
					p := k.start(t)
					fault := kept
					fault.Says = "no right of " + value
					p.Next(k.list, times(3, fault)...)
					_, err := opened(t, p.location, p.valued(value)).List(t.Context(), directory)
					want := fault.Code + ": no right of …"
					if got := objectstore.Quote(err); got != want || !strings.HasSuffix(err.Error(), want) {
						t.Errorf("Quote is %q of %q, want %q", got, err, want)
					}
					if fault.Code == k.forbidden {
						refused(t, err, k.forbidden)
					}
				})
			}
		}
	}},
	{"a call before the last that gets no answer leaves nothing and no doubt", func(t *testing.T, k kind) {
		for name, operation := range map[string]string{
			"the beginning": k.begin,
			"a part":        k.part,
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				p := k.start(t)
				p.Next(operation, times(3, storetest.Fault{Cut: true})...)
				err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(content(partSize+1)))
				if err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
					t.Errorf("got %v, want a failure without a doubt", err)
				}
				p.tellsNoSecret(t, err)
				p.nothingLeft(t)
			})
		}
	}},
	{"nobody can tell what became of a last call unless every try was refused", func(t *testing.T, k kind) {
		failed := storetest.Fault{Status: http.StatusInternalServerError, Code: "internalError"}
		invalid := storetest.Fault{Status: http.StatusBadRequest, Code: "invalid"}
		for _, c := range []struct {
			name    string
			faults  []storetest.Fault
			unknown bool
			arrives bool
		}{
			{"it gets no answer", times(3, storetest.Fault{Cut: true}), true, false},
			{"its answers are lost", times(3, storetest.Fault{Answer: true, Cut: true}), true, true},
			{"it is answered with a 500", times(3, failed), true, false},
			{"it is answered with a 500 and done", times(3, storetest.Fault{Answer: true, Status: failed.Status, Code: failed.Code}), true, true},
			{"it gets no answer, and then a 400", []storetest.Fault{{Answer: true, Cut: true}, invalid}, true, true},
			{"it is answered with a 400", []storetest.Fault{invalid}, false, false},
		} {
			for size, bytesOf := range map[string]int{"a few bytes": 100, "two parts": partSize + 1} {
				t.Run(c.name+", "+size, func(t *testing.T) {
					t.Parallel()
					p := k.start(t)
					p.Next(k.last, c.faults...)
					err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(content(bytesOf)))
					if err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) != c.unknown {
						t.Errorf("got %v, want a failure that says that nobody can tell: %t", err, c.unknown)
					}
					p.tellsNoSecret(t, err)
					if !c.arrives {
						p.nothingLeft(t)
					} else if _, there := p.Object(stored); !there {
						t.Error("the store has no object, so the row is none of an answer that was lost")
					}
				})
			}
		}
	}},
	{"no object is refused with the store's code", func(t *testing.T, k kind) {
		p := k.start(t)
		_, _, err := p.open(t).Get(t.Context(), savedKey)
		refused(t, err, k.noObject)
		p.tellsNoSecret(t, err)
	}},
	{"a body that is cut fails its reader", func(t *testing.T, k kind) {
		p := k.start(t)
		p.Write(stored, content(1<<10))
		p.Next(k.get, storetest.Fault{Answer: true, Bytes: 700, Cut: true})
		r, _, err := p.open(t).Get(t.Context(), savedKey)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		if got, err := io.ReadAll(r); err == nil {
			t.Errorf("the reader ended with io.EOF after %d bytes of 1024", len(got))
		}
	}},
	{"a listing is read to its last page", func(t *testing.T, k kind) {
		p := k.start(t)
		p.page(2)
		began := time.Now().Add(-time.Minute)
		var want []string
		for i := range 5 {
			key := fmt.Sprintf("%s/object-%d", directory, i)
			p.Write(ownPrefix+"/"+key, content(i+5))
			want = append(want, fmt.Sprintf("%s of %d bytes", key, i+5))
		}
		p.Put(ownPrefix+"/"+directory+"x/object", ownPrefix+"/other/object")
		objects, err := p.open(t).List(t.Context(), directory)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, o := range objects {
			got = append(got, fmt.Sprintf("%s of %d bytes", o.Key, o.Size))
			if o.Modified.Before(began) || o.Modified.After(time.Now().Add(time.Minute)) {
				t.Errorf("%s was written at %s, want about now", o.Key, o.Modified)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("listed %q, want %q", got, want)
		}
		if got := p.asked(k.list); got != 3 {
			t.Errorf("the objects were listed in %d pages, want 3", got)
		}
	}},
	{"a listing that breaks off is none and deletes nothing", func(t *testing.T, k kind) {
		for _, c := range []struct {
			name   string
			second []storetest.Fault
			page   func(first string, page int, body string) string
			code   string
		}{
			{"a page that is refused", []storetest.Fault{{Status: http.StatusForbidden, Code: "refusedHere"}}, nil, "refusedHere"},
			{"a page that is cut", times(6, storetest.Fault{Cut: true}), nil, ""},
			{"a page whose body is cut", times(6, storetest.Fault{Answer: true, Bytes: 200, Cut: true}), nil, ""},
			{"a page that is no listing", nil, func(_ string, page int, body string) string {
				if page == 2 {
					return "<html/>"
				}
				return body
			}, "ListingNotAsked"},
			{"a page that comes again and again", nil, func(first string, _ int, _ string) string { return first }, "ListingIncomplete"},
			{"a key outside the directory", nil, func(_ string, page int, body string) string {
				if page == 2 {
					return strings.ReplaceAll(body, ownPrefix, "elsewhere")
				}
				return body
			}, "KeyOutsideThePrefix"},
		} {
			for _, l := range k.listings() {
				t.Run(l.name+", "+c.name, func(t *testing.T) {
					t.Parallel()
					p := k.start(t)
					l.plant(p)
					p.page(1)
					before := p.left()
					p.Next(l.operation, slices.Concat([]storetest.Fault{{}}, c.second)...)
					if c.page != nil {
						page, first := 0, ""
						p.replace(l.operation, func(body string) string {
							if page++; page == 1 {
								first = body
							}
							return c.page(first, page, body)
						})
					}
					n, err := l.list(t.Context(), p.open(t))
					if err == nil || n > 0 {
						t.Fatalf("got a listing of %d and %v, want none and a failure", n, err)
					}
					p.tellsNoSecret(t, err)
					if c.code != "" {
						refused(t, err, c.code)
					}
					if got := p.left(); !slices.Equal(got, before) {
						t.Errorf("the store keeps %v, want all of %v", got, before)
					}
				})
			}
		}
	}},
	{"an answer that is not the listing asked is none", func(t *testing.T, k kind) {
		for name, body := range map[string]string{
			"an empty body":          "",
			"an empty JSON object":   "{}",
			"null":                   "null",
			"a web page":             "<!DOCTYPE html><html><body>welcome</body></html>",
			"another listing of S3":  `<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult xmlns="` + storetest.Namespace + `"></ListAllMyBucketsResult>`,
			"another Google listing": `{"kind":"storage#buckets"}`,
		} {
			t.Run(name, func(t *testing.T) {
				p := k.start(t)
				p.keepHistory(stored)
				before := p.left()
				p.replace(k.list, func(string) string { return body })
				p.replace(k.versions, func(string) string { return body })
				h := p.open(t)
				_, err := h.List(t.Context(), directory)
				refused(t, err, "ListingNotAsked")
				p.tellsNoSecret(t, err)
				refused(t, h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)), "ListingNotAsked")
				progress, err := objectstore.Delete(t.Context(), p.location, p.credentials)
				refused(t, err, "ListingNotAsked")
				if progress.Empty {
					t.Error("the prefix counts as empty")
				}
				if got := p.left(); !slices.Equal(got, before) {
					t.Errorf("the store keeps %v, want all of %v", got, before)
				}
			})
		}
	}},
	{"a deletion leaves no version and no neighbour loses any", func(t *testing.T, k kind) {
		beside := []string{stored + "x", ownPrefix + "/" + saved(objectstore.CauseAsked).Key()}
		outside := []string{ownPrefix + "x/" + savedKey}
		for _, versions := range []bool{false, true} {
			plant := func(t *testing.T) *promising {
				p := k.start(t)
				if versions {
					p.keepHistory(stored)
				} else {
					p.Put(stored)
				}
				p.page(2)
				return p
			}
			t.Run(fmt.Sprintf("a save, with versions: %t", versions), func(t *testing.T) {
				p := plant(t)
				p.Put(beside...)
				p.Put(outside...)
				if err := p.open(t).DeleteSave(t.Context(), saved(objectstore.CauseFirst)); err != nil {
					t.Fatal(err)
				}
				left := p.left()
				if len(left) != len(beside)+len(outside) || slices.ContainsFunc(left, func(entry string) bool { return slices.Contains(strings.Fields(entry), stored) }) {
					t.Errorf("the store keeps %v, want the neighbours alone", left)
				}
			})
			t.Run(fmt.Sprintf("the prefix, with versions: %t", versions), func(t *testing.T) {
				p := plant(t)
				p.Put(beside...)
				planted := len(p.left())
				p.Put(outside...)
				progress, err := objectstore.Delete(t.Context(), p.location, p.credentials)
				if err != nil || !progress.Empty || progress.Deleted != planted {
					t.Errorf("got %+v, %v; want %d deleted and an empty prefix", progress, err, planted)
				}
				if left := p.left(); len(left) != len(outside) || !strings.Contains(left[0], outside[0]) {
					t.Errorf("the store keeps %v, want the neighbour alone", left)
				}
			})
		}
	}},
	{"a deletion goes on past an object that the store keeps", func(t *testing.T, k kind) {
		p := k.start(t)
		kept := ownPrefix + "/a"
		p.Put(kept, ownPrefix+"/b", ownPrefix+"/c")
		p.refuseFirst(kept)
		progress, err := objectstore.Delete(t.Context(), p.location, p.credentials)
		refused(t, err, k.forbidden)
		if left := p.left(); progress.Empty || progress.Deleted != 2 || len(left) != 1 || !strings.Contains(left[0], kept) {
			t.Errorf("got %+v, and the store keeps %v; want two deleted and the first kept", progress, left)
		}
	}},
	{"an object that is gone before its deletion fails nothing", func(t *testing.T, k kind) {
		p := k.start(t)
		p.Put(stored)
		hold, ended := make(chan struct{}), make(chan error, 1)
		p.Next(k.remove, storetest.Fault{Hold: hold})
		go func() {
			progress, err := objectstore.Delete(t.Context(), p.location, p.credentials)
			if err == nil && !progress.Empty {
				err = errors.New("the prefix is not empty")
			}
			ended <- err
		}()
		p.Await(t, k.remove, 1)
		if err := p.open(t).DeleteSave(t.Context(), saved(objectstore.CauseFirst)); err != nil {
			t.Error(err)
		}
		p.nothingLeft(t)
		close(hold)
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}},
	{"a bucket that is gone fails a handle and leaves a deletion nothing", func(t *testing.T, k kind) {
		p := k.start(t)
		h := p.open(t)
		p.dropBucket()
		errs := []error{h.Put(t.Context(), savedKey, strings.NewReader("x"))}
		for _, c := range k.calls() {
			errs = append(errs, c.call(t.Context(), h))
		}
		for _, err := range errs {
			refused(t, err, k.noBucket)
			p.tellsNoSecret(t, err)
		}
		if progress, err := objectstore.Delete(t.Context(), p.location, p.credentials); err != nil || !progress.Empty {
			t.Errorf("got %+v, %v; want an empty prefix", progress, err)
		}
	}},
}

type call struct {
	name, operation string
	call            func(ctx context.Context, h *objectstore.Handle) error
}

func (k kind) calls() []call {
	all := []call{
		{"a listing", k.list, func(ctx context.Context, h *objectstore.Handle) error {
			_, err := h.List(ctx, directory)
			return err
		}},
		{"a download", k.get, func(ctx context.Context, h *objectstore.Handle) error {
			r, _, err := h.Get(ctx, savedKey)
			if err == nil {
				err = r.Close()
			}
			return err
		}},
		{"a deletion", k.remove, func(ctx context.Context, h *objectstore.Handle) error {
			return h.DeleteSave(ctx, saved(objectstore.CauseFirst))
		}},
		{"a listing of uploads", k.uploads, func(ctx context.Context, h *objectstore.Handle) error {
			_, err := h.Unfinished(ctx, directory)
			return err
		}},
		{"the end of an upload", k.end, func(ctx context.Context, h *objectstore.Handle) error {
			return h.End(ctx, objectstore.Upload{Key: savedKey, ID: "upload-1"})
		}},
	}
	return slices.DeleteFunc(all, func(c call) bool { return c.operation == "" })
}

type listed struct {
	name, operation string
	plant           func(p *promising)
	list            func(ctx context.Context, h *objectstore.Handle) (int, error)
}

func (k kind) listings() []listed {
	all := []listed{
		{"objects", k.list, func(p *promising) {
			p.Put(stored, ownPrefix+"/"+directory+"/a", ownPrefix+"/"+directory+"/b")
		}, func(ctx context.Context, h *objectstore.Handle) (int, error) {
			objects, err := h.List(ctx, directory)
			return len(objects), err
		}},
		{"versions", k.versions, func(p *promising) { p.keepHistory(stored) }, func(ctx context.Context, h *objectstore.Handle) (int, error) {
			return 0, h.DeleteSave(ctx, saved(objectstore.CauseFirst))
		}},
		{"uploads", k.uploads, func(p *promising) { p.startUpload(stored, stored, stored) }, func(ctx context.Context, h *objectstore.Handle) (int, error) {
			uploads, err := h.Unfinished(ctx, directory)
			return len(uploads), err
		}},
	}
	return slices.DeleteFunc(all, func(l listed) bool { return l.operation == "" })
}
