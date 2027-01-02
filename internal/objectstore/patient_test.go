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
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

const given = "the store moved no byte for 30s"

func inMemory(t *testing.T) (*storetest.S3, *objectstore.Handle) {
	t.Helper()
	pipes := storetest.NewPipes()
	f := storetest.On(t, bucket, pipes)
	h := handle(t, f)
	h.ConnectBy(pipes.Dial)
	return f, h
}

func stands(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("a call that moved no byte did not fail")
	}
	if got := objectstore.Quote(err); got != given {
		t.Errorf("Quote is %q of %v, want %q", got, err, given)
	}
	if _, ok := errors.AsType[*objectstore.Refused](err); ok || errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want neither a refusal nor the end of the caller's context", err)
	}
}

func TestACallThatMovesNoByteIsGivenUpAndNotSentAgain(t *testing.T) {
	first := saved(objectstore.CauseFirst)
	for _, c := range []struct {
		operation string
		fault     storetest.Fault
		call      func(context.Context, *objectstore.Handle) error
	}{
		{"CreateMultipartUpload", storetest.Fault{}, nil},
		{"UploadPart", storetest.Fault{}, nil},
		{"UploadPart", storetest.Fault{Bytes: 4 * mib}, nil},
		{"CompleteMultipartUpload", storetest.Fault{}, nil},
		{"CompleteMultipartUpload", storetest.Fault{Answer: true, Bytes: 20}, nil},
		{"AbortMultipartUpload", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error {
			return h.End(ctx, objectstore.Upload{Key: savedKey, ID: "upload-1"})
		}},
		{"ListObjectsV2", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error { _, err := h.List(ctx, directory); return err }},
		{"ListObjectsV2", storetest.Fault{Answer: true, Bytes: 50}, func(ctx context.Context, h *objectstore.Handle) error { _, err := h.List(ctx, directory); return err }},
		{"ListObjectsV2", storetest.Fault{Answer: true, Bytes: 200}, func(ctx context.Context, h *objectstore.Handle) error { _, err := h.List(ctx, directory); return err }},
		{"ListMultipartUploads", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error {
			_, err := h.Unfinished(ctx, directory)
			return err
		}},
		{"GetBucketVersioning", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error { return h.DeleteSave(ctx, first) }},
		{"DeleteObjects", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error { return h.DeleteSave(ctx, first) }},
		{"GetObject", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error { _, _, err := h.Get(ctx, savedKey); return err }},
		{"GetObject", storetest.Fault{Answer: true, Bytes: 100}, func(ctx context.Context, h *objectstore.Handle) error {
			r, _, err := h.Get(ctx, savedKey)
			if err != nil {
				return errors.New("the get failed before its body")
			}
			defer func() { _ = r.Close() }()
			_, err = io.Copy(io.Discard, r)
			return err
		}},
	} {
		name := c.operation
		if c.fault.Bytes > 0 {
			name += fmt.Sprintf(" after %d bytes", c.fault.Bytes)
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, h := inMemory(t)
				c.fault.Hold = make(chan struct{})
				f.Next(c.operation, c.fault)
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				if c.call == nil {
					stands(t, h.Put(ctx, savedKey, bytes.NewReader(content(partSize))))
				} else {
					f.Write(stored, content(1<<10))
					stands(t, c.call(ctx, h))
				}
				if got := asked(f, c.operation); got != 1 {
					t.Errorf("the store was asked %d times for %s, want once", got, c.operation)
				}
			})
		})
	}
}

func TestACallThatMovesBytesSlowlyIsNotGivenUp(t *testing.T) {
	const bound = 1400 * time.Millisecond
	storetest.Clean(t)
	defer objectstore.SetPatience(bound)()
	f := storetest.New(t, bucket)
	l, c, _ := overTLS(t, f, false, nil)
	h := opened(t, l, c)
	body := content(partSize)
	f.Next("UploadPart", storetest.Fault{Rate: 8 * mib})
	began := time.Now()
	put(t, h, savedKey, body)
	holds(t, f, stored, body)
	f.Next("GetObject", storetest.Fault{Rate: 8 * mib})
	uploaded := time.Since(began)
	r, _, err := h.Get(t.Context(), savedKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, body) {
		t.Errorf("read %d bytes, %v", len(got), err)
	}
	if downloaded := time.Since(began) - uploaded; uploaded < bound || downloaded < bound {
		t.Errorf("the part took %s and the body %s, want both past the bound", uploaded, downloaded)
	}
}

func TestAnAnswerWhoseHeadComesSlowlyIsNotGivenUp(t *testing.T) {
	storetest.Clean(t)
	defer objectstore.SetPatience(300 * time.Millisecond)()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = c.Close() }()
		for _, b := range []byte("HTTP/1.1 200 OK\r\nContent-Type: binary/octet-stream\r\nContent-Length: 1\r\n\r\nx") {
			time.Sleep(10 * time.Millisecond)
			_, _ = c.Write([]byte{b})
		}
	}))
	t.Cleanup(server.Close)
	h := opened(t, objectstore.Location{Provider: "S3", Endpoint: server.URL, Bucket: bucket, Prefix: ownPrefix}, secret(""))
	r, size, err := h.Get(t.Context(), savedKey)
	if err != nil || size != 1 {
		t.Fatalf("got %d bytes, %v; want the one that the store sent", size, err)
	}
	_ = r.Close()
}

func TestTheEndOfAnUploadHasABoundOfItsOwn(t *testing.T) {
	defer objectstore.SetEnding(300 * time.Millisecond)()
	f := storetest.New(t, bucket)
	h := handle(t, f)
	f.Next("UploadPart", storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"})
	f.Failing["AbortMultipartUpload"] = storetest.Failure{Status: http.StatusForbidden, Code: "AccessDenied"}
	f.Next("AbortMultipartUpload", storetest.Fault{Rate: 20})
	began := time.Now()
	err := h.Put(t.Context(), savedKey, bytes.NewReader(content(100)))
	refused(t, err, "AccessDenied")
	if took := time.Since(began); took > 3*time.Second || !strings.Contains(err.Error(), "was not ended") {
		t.Errorf("the put took %s and failed with %v, want the slow end given up and said", took, err)
	}
}

func TestTheEndOfAnUploadIsGivenUpSoonOnceThePutsContextHasEnded(t *testing.T) {
	defer objectstore.SetLeaving(200 * time.Millisecond)()
	for name, c := range map[string]struct {
		part    storetest.Fault
		endedAt string
	}{
		"while a part was sent":      {storetest.Fault{Hold: make(chan struct{})}, "UploadPart"},
		"while the upload was ended": {storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}, "AbortMultipartUpload"},
	} {
		t.Run(name, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Next("UploadPart", c.part)
			f.Next("AbortMultipartUpload", storetest.Fault{Hold: make(chan struct{})})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ended := make(chan error, 1)
			go func() { ended <- h.Put(ctx, savedKey, bytes.NewReader(content(100))) }()
			f.Await(t, c.endedAt, 1)
			cancel()
			select {
			case err := <-ended:
				if err == nil || !strings.Contains(err.Error(), "was not ended") {
					t.Errorf("the put failed with %v, want the upload that is left", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("5 s after its context ended the put goes on")
			}
			if asked(f, "AbortMultipartUpload") != 1 {
				t.Errorf("the store was asked for %v, want the end of the upload", f.Operations())
			}
		})
	}
}

func TestAReaderThatTakesItsTimeIsNotTheStoresFault(t *testing.T) {
	defer objectstore.SetPatience(200 * time.Millisecond)()
	f := storetest.New(t, bucket)
	body := content(4 * mib)
	f.Write(stored, body)
	r, _, err := handle(t, f).Get(t.Context(), savedKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	for _, next := range []int{10, len(body) - 10} {
		time.Sleep(600 * time.Millisecond)
		if n, err := io.ReadFull(r, make([]byte, next)); err != nil {
			t.Fatalf("read %d bytes of %d after a pause of the reader, %v", n, next, err)
		}
	}
}

func TestACallThatStandsIsGivenUpWhileAnotherMovesBytes(t *testing.T) {
	for name, named := range map[string]bool{"with the Secret's CA": true, "with the system's CAs": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				storetest.Clean(t)
				f, pipes := storetest.On(t, bucket, storetest.NewPipes()), storetest.NewPipes()
				f.Write(stored, content(2*mib))
				l, c, pool := overTLS(t, f, true, pipes)
				if !named {
					delete(c, "trustedCaCert")
				}
				h := opened(t, l, c)
				if !named {
					h.TrustRoots(pool)
				}
				h.ConnectBy(pipes.Dial)
				hold := make(chan struct{})
				t.Cleanup(func() { close(hold) })
				f.Next("GetObject", storetest.Fault{Rate: mib / 32})
				r, _, err := h.Get(t.Context(), savedKey)
				if err != nil {
					t.Fatal(err)
				}
				read := make(chan error, 1)
				go func() {
					_, err := io.Copy(io.Discard, r)
					read <- err
				}()
				f.Next("ListObjectsV2", storetest.Fault{Hold: hold})
				_, err = h.List(t.Context(), directory)
				select {
				case err := <-read:
					t.Fatalf("the listing that stood outlasted the body that moved, which ended with %v", err)
				default:
				}
				stands(t, err)
				if err := <-read; err != nil {
					t.Errorf("the body that moved failed: %v", err)
				}
				_ = r.Close()
			})
		})
	}
}

func TestAPutWhoseContextEndsLeavesNothing(t *testing.T) {
	for _, operation := range []string{"CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload"} {
		t.Run(operation, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Next(operation, storetest.Fault{Hold: make(chan struct{})})
			ctx, cancel := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() { ended <- h.Put(ctx, savedKey, bytes.NewReader(content(100))) }()
			f.Await(t, operation, 1)
			cancel()
			err := <-ended
			if !errors.Is(err, context.Canceled) {
				t.Errorf("got %v, want the end of the context", err)
			}
			if unknown := errors.Is(err, objectstore.ErrOutcomeUnknown); unknown != (operation == "CompleteMultipartUpload") {
				t.Errorf("the error says that nobody can tell: %t: %v", unknown, err)
			}
			if aborts := asked(f, "AbortMultipartUpload"); operation != "CreateMultipartUpload" && aborts != 1 {
				t.Errorf("the upload was ended %d times after its context, want once", aborts)
			}
			nothingLeft(t, f)
		})
	}
}

func TestAContextThatEndsBeforeTheLastCallCompletesNothing(t *testing.T) {
	f := storetest.New(t, bucket)
	ctx, cancel := context.WithCancel(t.Context())
	err := handle(t, f).Put(ctx, savedKey, io.MultiReader(bytes.NewReader(content(partSize)), readerFunc(func([]byte) (int, error) {
		cancel()
		return 0, io.EOF
	})))
	if !errors.Is(err, context.Canceled) || errors.Is(err, objectstore.ErrOutcomeUnknown) {
		t.Errorf("got %v, want the end of the context and no doubt", err)
	}
	if asked(f, "CompleteMultipartUpload") > 0 {
		t.Error("the upload was completed after its context had ended")
	}
	nothingLeft(t, f)
}

type readerFunc func([]byte) (int, error)

func (r readerFunc) Read(p []byte) (int, error) { return r(p) }

func TestNobodyCanTellWhetherAnUnansweredPutArrived(t *testing.T) {
	defer objectstore.SetPatience(200 * time.Millisecond)()
	release := make(chan struct{})
	for _, c := range []struct {
		name    string
		faults  []storetest.Fault
		canned  storetest.Canned
		arrives bool
	}{
		{"the store completes it after the client gave up", []storetest.Fault{{Hold: release}}, storetest.Canned{}, true},
		{"the store never does", []storetest.Fault{{Hold: make(chan struct{})}}, storetest.Canned{}, false},
		{"its answer was cut, and the next says that there is no such upload", []storetest.Fault{{Answer: true, Cut: true}}, storetest.Canned{}, true},
		{"its answer was a 500", times(3, storetest.Fault{Answer: true, Status: http.StatusInternalServerError, Code: "InternalError"}), storetest.Canned{}, true},
		{"its answer of 200 names no object", nil, storetest.Canned{Status: http.StatusOK}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := storetest.New(t, bucket)
			h := handle(t, f)
			f.Next("CompleteMultipartUpload", c.faults...)
			if c.canned.Status != 0 {
				f.Canned["CompleteMultipartUpload"] = c.canned
			}
			err := h.Put(t.Context(), savedKey, bytes.NewReader(content(100)))
			if !errors.Is(err, objectstore.ErrOutcomeUnknown) {
				t.Errorf("got %v, want an error that says that nobody can tell", err)
			}
			if asked(f, "AbortMultipartUpload") != 1 {
				t.Errorf("the store was asked for %v, want the upload ended once", f.Operations())
			}
			if len(c.faults) > 0 && c.faults[0].Hold == release {
				if objects, err := h.List(t.Context(), directory); err != nil || len(objects) > 0 {
					t.Errorf("before the store went on it lists %v, %v", objects, err)
				}
				close(release)
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				objects, err := h.List(t.Context(), directory)
				if err != nil {
					t.Fatal(err)
				}
				if c.arrives == (len(objects) == 1) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the store lists %v, want the object there: %t", objects, c.arrives)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, uploads := f.Under(""); len(uploads) > 0 {
				t.Errorf("the store keeps the uploads %v", uploads)
			}
		})
	}
}
