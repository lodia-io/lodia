// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

var ofGoogle = kind{
	name: "Google", start: gcsInMemory,
	begin: "Begin", part: "Chunk", last: "Last", list: "List", versions: "ListVersions", get: "Get", remove: "Delete",
	token: "Token", forbidden: "forbidden", noObject: "notFound", noBucket: "notFound",
}

func gcsInMemory(t *testing.T) *promising {
	t.Helper()
	return gcsOver(t, storetest.NewGCS(t, bucket))
}

func gcsOver(t *testing.T, f *storetest.GCS) *promising {
	t.Helper()
	storetest.Clean(t)
	var file map[string]string
	if err := json.Unmarshal(f.Account()[accountKey], &file); err != nil {
		t.Fatal(err)
	}
	return &promising{
		fake: f, location: gcsLocation(f.Bucket, f.URL), credentials: f.Account(),
		secrets: []string{strings.TrimSpace(file["private_key"]), file["private_key_id"], file["client_email"], file["client_id"]},
		valued: func(value string) objectstore.Credentials {
			return without(t, f.Account(), func(file map[string]any) { file["client_id"] = value })
		},
		page:    func(entries int) { f.Page = entries },
		replace: func(operation string, edit func(string) string) { f.Replace[operation] = edit },
		keepHistory: func(keys ...string) {
			f.KeepVersions()
			for _, key := range keys {
				f.Put(key, key)
				f.DropCurrent(key)
				f.Put(key)
			}
		},
		refuseFirst: func(string) { f.Next("Delete", storetest.Fault{Status: http.StatusForbidden, Code: "forbidden"}) },
		dropBucket:  f.DropBucket,
		left:        f.Left,
	}
}

func gcsLocation(bucket, server string) objectstore.Location {
	return objectstore.Location{Provider: "GCS", Endpoint: server + "/storage/v1/", Bucket: bucket, Prefix: ownPrefix}
}

func behind(t *testing.T, f *storetest.GCS, answers func(w http.ResponseWriter, r *http.Request) bool) (objectstore.Location, objectstore.Credentials) {
	t.Helper()
	storetest.Clean(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !answers(w, r) {
			f.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return gcsLocation(f.Bucket, server.URL), movedTo(f, server.URL)
}

func movedTo(f *storetest.GCS, server string) objectstore.Credentials {
	account := f.Account()
	account[accountKey] = bytes.ReplaceAll(account[accountKey], []byte(f.URL), []byte(server))
	return account
}

const accountKey = "serviceaccount.json"

func without(t *testing.T, account objectstore.Credentials, edit func(file map[string]any)) objectstore.Credentials {
	t.Helper()
	var file map[string]any
	if err := json.Unmarshal(account[accountKey], &file); err != nil {
		t.Fatal(err)
	}
	edit(file)
	edited, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	return objectstore.Credentials{accountKey: edited}
}

func TestGooglesClientTakesNothingOfTheMachine(t *testing.T) {
	p := gcsInMemory(t)
	var strayed atomic.Int64
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		strayed.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(elsewhere.Close)
	other := without(t, p.credentials, func(file map[string]any) {
		file["client_email"], file["token_uri"] = "the-machines-own@another-project.iam.gserviceaccount.com", elsewhere.URL+"/token"
	})[accountKey]
	ours := filepath.Join(t.TempDir(), "account.json")
	wellKnown := filepath.Join(os.Getenv("HOME"), ".config", "gcloud", "application_default_credentials.json")
	if err := os.MkdirAll(filepath.Dir(wellKnown), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(wellKnown) })
	for _, name := range []string{ours, wellKnown} {
		if err := os.WriteFile(name, other, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", ours)
	t.Setenv("GOOGLE_API_USE_MTLS_ENDPOINT", "always")
	t.Setenv("GOOGLE_API_USE_CLIENT_CERTIFICATE", "true")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "elsewhere.example")
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(elsewhere.URL, "http://"))
	h := p.open(t)
	put(t, h, savedKey, content(100))
	p.holds(t, stored, content(100))
	if objects, err := h.List(t.Context(), directory); err != nil || len(objects) != 1 {
		t.Errorf("listed %v, %v; want the save in the store that the class names", objects, err)
	}
	if n := strayed.Load(); n > 0 {
		t.Errorf("%d requests went where the environment points", n)
	}
}

func TestAnAccountThatCannotBeUsedIsRefusedWithoutItsValues(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	storetest.Clean(t)
	at := func(uri string) objectstore.Credentials {
		return without(t, f.Account(), func(file map[string]any) { file["token_uri"] = uri })
	}
	typed := func(kind string) objectstore.Credentials {
		return without(t, f.Account(), func(file map[string]any) { file["type"] = kind })
	}
	for name, c := range map[string]struct {
		credentials objectstore.Credentials
		says        string
	}{
		"no file":                           {objectstore.Credentials{"accessKeyID": []byte("x")}, "no serviceaccount.json"},
		"a file that is no JSON":            {objectstore.Credentials{accountKey: []byte("the-private-key")}, "cannot be read as a JSON object"},
		"a key that is no text":             {without(t, f.Account(), func(file map[string]any) { file["private_key"] = 1234567890 }), "private_key has to be a string"},
		"a file without a type":             {without(t, f.Account(), func(file map[string]any) { delete(file, "type") }), "type in serviceaccount.json is not service_account"},
		"a type that nobody knows":          {typed("the-private-key"), "type in serviceaccount.json is not service_account"},
		"a person's own account":            {typed("authorized_user"), "type authorized_user"},
		"an identity of the workload":       {typed("external_account"), "type external_account,"},
		"a person's of another provider":    {typed("external_account_authorized_user"), "type external_account_authorized_user"},
		"an account that stands for one":    {typed("impersonated_service_account"), "type impersonated_service_account"},
		"one of Google's Distributed Cloud": {typed("gdch_service_account"), "type gdch_service_account"},
		"no private key":                    {without(t, f.Account(), func(file map[string]any) { delete(file, "private_key") }), "no client_email or no private_key"},
		"no email":                          {without(t, f.Account(), func(file map[string]any) { delete(file, "client_email") }), "no client_email or no private_key"},
		"a private key that is none":        {without(t, f.Account(), func(file map[string]any) { file["private_key"] = "the-private-key" }), "the private_key of serviceaccount.json cannot be read"},
		"a token server on no port":         {at("https://oauth2.googleapis.com:the-private-key/token"), "the token_uri of serviceaccount.json"},
		"a token server behind a space":     {at(" https://oauth2.googleapis.com/token"), "the token_uri of serviceaccount.json"},
		"a token server without a host":     {at("/token"), "the token_uri of serviceaccount.json"},
		"a token server of another scheme":  {at("ftp://oauth2.googleapis.com/token"), "the token_uri of serviceaccount.json"},
		"a bundle without a certificate":    {objectstore.Credentials{accountKey: f.Account()[accountKey], "trustedCaCert": []byte("the-private-key")}, "trustedCaCert holds no certificate"},
	} {
		t.Run(name, func(t *testing.T) {
			h, err := objectstore.Open(gcsLocation(bucket, f.URL), c.credentials)
			if err == nil {
				_, err = h.List(t.Context(), directory)
			}
			refused(t, err, "CredentialsUnusable")
			if !strings.Contains(err.Error(), c.says) || strings.Contains(err.Error(), "the-private-key") || strings.Contains(err.Error(), "1234567890") {
				t.Errorf("the refusal says %q, want %q and no value", err, c.says)
			}
		})
	}
	if calls := f.Operations(); len(calls) > 0 {
		t.Errorf("the store was asked for %v, want nothing", calls)
	}
}

func TestAnEndpointIsTheRootOfGooglesAPI(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	storetest.Clean(t)
	f.Put(stored)
	for path, taken := range map[string]bool{"": true, "/": true, "/storage/v1": true, "/storage/v1/": true, "/storage": false, "/gateway/storage/v1/": false} {
		t.Run(path, func(t *testing.T) {
			l := gcsLocation(bucket, f.URL)
			l.Endpoint = f.URL + path
			h, err := objectstore.Open(l, f.Account())
			if !taken {
				refused(t, err, "EndpointUnusable")
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if objects, err := h.List(t.Context(), directory); err != nil || len(objects) != 1 {
				t.Errorf("listed %v, %v; want the one object", objects, err)
			}
			put(t, h, savedKey, content(1))
		})
	}
	t.Run("without a scheme", func(t *testing.T) {
		_, err := objectstore.Open(gcsLocation(bucket, strings.TrimPrefix(f.URL, "http:")), f.Account())
		refused(t, err, "EndpointUnusable")
	})
}

func gcsOnPipes(t *testing.T) (*promising, *objectstore.Handle) {
	t.Helper()
	pipes := storetest.NewPipes()
	p := gcsOver(t, storetest.GCSOn(t, bucket, pipes))
	h := p.open(t)
	h.ConnectBy(pipes.Dial)
	return p, h
}

func TestACallToGoogleIsGivenUpOnceItStandsStillAndNotSentAgain(t *testing.T) {
	putting := func(ctx context.Context, h *objectstore.Handle) error {
		return h.Put(ctx, savedKey, bytes.NewReader(content(partSize+1)))
	}
	listing := func(ctx context.Context, h *objectstore.Handle) error { _, err := h.List(ctx, directory); return err }
	for _, c := range []struct {
		operation string
		fault     storetest.Fault
		call      func(context.Context, *objectstore.Handle) error
	}{
		{"Token", storetest.Fault{}, putting},
		{"Token", storetest.Fault{Answer: true, Bytes: 20}, listing},
		{"Begin", storetest.Fault{}, putting},
		{"Chunk", storetest.Fault{Bytes: 4 * mib}, putting},
		{"Last", storetest.Fault{}, putting},
		{"Last", storetest.Fault{Answer: true, Bytes: 20}, putting},
		{"List", storetest.Fault{}, listing},
		{"List", storetest.Fault{Answer: true, Bytes: 20}, listing},
		{"Delete", storetest.Fault{}, func(ctx context.Context, h *objectstore.Handle) error {
			return h.DeleteSave(ctx, saved(objectstore.CauseFirst))
		}},
		{"Get", storetest.Fault{Answer: true, Bytes: 100}, func(ctx context.Context, h *objectstore.Handle) error {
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
		if c.fault.Answer {
			name += " in its answer"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, h := gcsOnPipes(t)
				p.Write(stored, content(1<<10))
				c.fault.Hold = make(chan struct{})
				p.Next(c.operation, c.fault)
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				err := c.call(ctx, h)
				stands(t, err)
				if unknown := errors.Is(err, objectstore.ErrOutcomeUnknown); unknown != (c.operation == "Last") {
					t.Errorf("the error says that nobody can tell: %t: %v", unknown, err)
				}
				if got := p.asked(c.operation); got != 1 {
					t.Errorf("the store was asked %d times for %s, want once", got, c.operation)
				}
			})
		})
	}
	t.Run("and not while it moves bytes slowly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p, h := gcsOnPipes(t)
			p.Next("Chunk", storetest.Fault{Rate: mib / 4})
			began := time.Now()
			put(t, h, savedKey, content(partSize))
			p.holds(t, stored, content(partSize))
			if took := time.Since(began); took < time.Minute {
				t.Errorf("the chunk took %s, want it past the 30 s that it may stand still", took)
			}
		})
	})
}

func TestATryOfACallToGoogleWaitsForThePassingOfAFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, h := gcsOnPipes(t)
		p.Next("List", times(2, storetest.Fault{Status: http.StatusServiceUnavailable, Code: "backendError"})...)
		began := time.Now()
		if _, err := h.List(t.Context(), directory); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(began); took <= 0 || took > 3*time.Second {
			t.Errorf("three tries took %s, want a pause before each later one, of a second and of two at the most", took)
		}
	})
}

func TestAPutToGoogleWhoseContextEndsLeavesADoubtInItsLastCallAlone(t *testing.T) {
	for _, operation := range []string{"Token", "Begin", "Chunk", "Last"} {
		t.Run(operation, func(t *testing.T) {
			p := gcsInMemory(t)
			h := p.open(t)
			p.Next(operation, storetest.Fault{Hold: make(chan struct{})})
			ctx, cancel := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() { ended <- h.Put(ctx, savedKey, bytes.NewReader(content(partSize+1))) }()
			p.Await(t, operation, 1)
			cancel()
			err := <-ended
			if !errors.Is(err, context.Canceled) || errors.Is(err, objectstore.ErrOutcomeUnknown) != (operation == "Last") {
				t.Errorf("got %v, want the end of the context, and a doubt only in the last call", err)
			}
			p.nothingLeft(t)
		})
	}
}

func TestALastAnswerThatNamesNoWholeObjectLeavesADoubt(t *testing.T) {
	for name, body := range map[string]string{
		"nothing":        "",
		"null":           "null",
		"no fields":      "{}",
		"a web page":     "<html>welcome</html>",
		"a smaller size": `{"kind":"storage#object","name":"` + stored + `","size":"99"}`,
		"another name":   `{"kind":"storage#object","name":"another","generation":"1800000000000001","size":"100"}`,
	} {
		t.Run(name, func(t *testing.T) {
			p := gcsInMemory(t)
			p.replace("Last", func(string) string { return body })
			if err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(content(100))); !errors.Is(err, objectstore.ErrOutcomeUnknown) {
				t.Errorf("got %v, want an error that says that nobody can tell", err)
			}
		})
	}
	t.Run("the store has less than was sent", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		asked := 0
		l, c := behind(t, f, func(w http.ResponseWriter, r *http.Request) bool {
			part := r.Header.Get("Content-Range")
			if part == "" || strings.HasSuffix(part, "/*") {
				return false
			}
			asked++
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("X-Http-Status-Code-Override", "308")
			w.Header().Set("Range", "bytes=0-1")
			return true
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		err := opened(t, l, c).Put(ctx, savedKey, bytes.NewReader(content(partSize+1)))
		if !errors.Is(err, objectstore.ErrOutcomeUnknown) || ctx.Err() != nil || asked != 3 {
			t.Errorf("got %v after %d tries of the last call, want a failure after three", err, asked)
		}
	})
}

func withoutItsRange(t *testing.T, f *storetest.GCS, asked func(r *http.Request)) *objectstore.Handle {
	t.Helper()
	l, c := behind(t, f, func(_ http.ResponseWriter, r *http.Request) bool {
		asked(r)
		r.Header.Del("Content-Range")
		return false
	})
	return opened(t, l, c)
}

func TestAnObjectThatIsNotWhatWasPutIsTakenBack(t *testing.T) {
	smaller := func(p *promising) {
		p.replace("Last", func(body string) string { return strings.Replace(body, `"size":"100"`, `"size":"99"`, 1) })
	}
	holds := func(t *testing.T, f *storetest.GCS, objects int) {
		t.Helper()
		if left := f.Left(); len(left) != objects {
			t.Errorf("the store keeps %v, want %d", left, objects)
		}
	}
	small, large := content(100), content(2*partSize+100)
	t.Run("a part that is taken for the whole", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		err := withoutItsRange(t, f, func(*http.Request) {}).Put(t.Context(), savedKey, bytes.NewReader(large))
		if err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) || !strings.Contains(err.Error(), "the store answered a part with an object") {
			t.Errorf("got %v, want a failure without a doubt", err)
		}
		holds(t, f, 0)
	})
	t.Run("a part whose object the store keeps", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		f.Next("Delete", storetest.Fault{Status: http.StatusForbidden, Code: "forbidden", Says: "no right to delete"})
		err := withoutItsRange(t, f, func(*http.Request) {}).Put(t.Context(), savedKey, bytes.NewReader(large))
		left := f.Left()
		if errors.Is(err, objectstore.ErrOutcomeUnknown) || len(left) != 1 {
			t.Fatalf("got %v, and the store keeps %v; want the one object and no doubt", err, left)
		}
		generation := strings.Fields(left[0])[2]
		if want := "the object " + generation + " of " + savedKey + " was not deleted: forbidden: no right to delete"; !strings.Contains(err.Error(), want) {
			t.Errorf("the error says %q, want %q in it", err, want)
		}
		if got, want := objectstore.Quote(err), "objects.insert: the store answered a part with an object; the object that it left was not deleted: forbidden: no right to delete"; got != want {
			t.Errorf("Quote is %q, want %q", got, want)
		}
	})
	t.Run("a part that is answered with no object", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		l, c := behind(t, f, func(w http.ResponseWriter, r *http.Request) bool {
			if r.Header.Get("Content-Range") == "" {
				return false
			}
			r.Header.Del("Content-Range")
			f.ServeHTTP(httptest.NewRecorder(), r)
			_, _ = io.WriteString(w, "<html>welcome</html>")
			return true
		})
		if err := opened(t, l, c).Put(t.Context(), savedKey, bytes.NewReader(large)); err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
			t.Errorf("got %v, want a failure without a doubt, since the last call never went out", err)
		}
		holds(t, f, 1)
	})
	t.Run("an object of another size", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		p := gcsOver(t, f)
		smaller(p)
		if err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(small)); err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
			t.Errorf("got %v, want a failure without a doubt", err)
		}
		holds(t, f, 0)
	})
	t.Run("an object of another size after a try without an answer", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		p := gcsOver(t, f)
		smaller(p)
		p.Next("Last", storetest.Fault{Answer: true, Cut: true})
		if err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(small)); err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
			t.Errorf("got %v, want a failure without a doubt", err)
		}
		holds(t, f, 0)
	})
	t.Run("an object of another size whose deletion gets no answer", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		p := gcsOver(t, f)
		smaller(p)
		p.Next("Delete", times(3, storetest.Fault{Cut: true})...)
		err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(small))
		if err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) || !strings.Contains(err.Error(), " was not deleted: ") {
			t.Errorf("got %v, want a failure without a doubt that names what is left", err)
		}
		holds(t, f, 1)
	})
	t.Run("once its reader is closed", func(t *testing.T) {
		r := &closer{Reader: bytes.NewReader(large), closed: make(chan struct{})}
		h := withoutItsRange(t, storetest.NewGCS(t, bucket), func(request *http.Request) {
			if request.Method != http.MethodDelete {
				return
			}
			select {
			case <-r.closed:
			default:
				t.Error("the reader is open as the store is asked to delete the object")
			}
		})
		if err := h.Put(t.Context(), savedKey, r); err == nil {
			t.Error("a part was taken for the whole")
		}
	})
	t.Run("also once the context has ended", func(t *testing.T) {
		f := storetest.NewGCS(t, bucket)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		h := withoutItsRange(t, f, func(r *http.Request) {
			if r.Method == http.MethodDelete {
				cancel()
			}
		})
		if err := h.Put(ctx, savedKey, bytes.NewReader(large)); err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
			t.Errorf("got %v, want a failure without a doubt", err)
		}
		holds(t, f, 0)
	})
}

func TestALastCallToGoogleIsSentAgainWhereItsAnswerLeavesItOpen(t *testing.T) {
	for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusBadGateway} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			p := gcsInMemory(t)
			p.Next("Last", times(3, storetest.Fault{Status: status, Code: "passing"})...)
			if err := p.open(t).Put(t.Context(), savedKey, bytes.NewReader(content(100))); !errors.Is(err, objectstore.ErrOutcomeUnknown) || p.asked("Last") != 3 {
				t.Errorf("got %v after %d tries, want a doubt after three", err, p.asked("Last"))
			}
		})
	}
}

func TestATokenIsKeptForAsLongAsItLives(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	p := gcsOver(t, f)
	h := p.open(t)
	if asked := f.Operations(); len(asked) > 0 {
		t.Errorf("opening asked for %v, want nothing", asked)
	}
	put(t, h, savedKey, content(partSize+1))
	if got := p.asked("Token"); got != 1 {
		t.Errorf("a put of two chunks asked for %d tokens, want one", got)
	}
	f.Lifetime = 11 * time.Second
	slow := readerFunc(func([]byte) (int, error) {
		time.Sleep(1100 * time.Millisecond)
		return 0, io.EOF
	})
	if err := p.open(t).Put(t.Context(), savedKey, io.MultiReader(bytes.NewReader(content(partSize)), slow, bytes.NewReader(content(1)))); err != nil {
		t.Error(err)
	}
	if got := p.asked("Token"); got < 3 {
		t.Errorf("the store was asked for %d tokens, want another one inside the put once the last has ten seconds to live", got)
	}
}

func TestAnAnswerOfTheTokenServerIsToldWithoutItsPage(t *testing.T) {
	const page = "<!DOCTYPE html><html><body>a proxy's page</body></html>"
	for name, c := range map[string]struct {
		status  int
		body    string
		quote   string
		refused bool
	}{
		"a refusal":              {http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Invalid grant: account not found"}`, "invalid_grant: the token server answered Invalid grant: account not found", true},
		"a page with a 403":      {http.StatusForbidden, page, "403: the token server answered Forbidden", true},
		"a page with a 503":      {http.StatusServiceUnavailable, page, "503: the token server answered Service Unavailable", false},
		"a page with a 200":      {http.StatusOK, page, "the token server answered with no token", false},
		"an answer without one":  {http.StatusOK, "{}", "the token server answered with no token", false},
		"a redirect":             {http.StatusFound, "", "302: the token server answered Found", true},
		"a 404 in Google's form": {http.StatusNotFound, `{"error":{"code":404,"message":"Not here"}}`, "404: the token server answered Not Found", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := storetest.NewGCS(t, bucket)
			l, credentials := behind(t, f, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/token" {
					return false
				}
				w.Header().Set("Location", f.URL+"/token")
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
				return true
			})
			progress, err := objectstore.Delete(t.Context(), l, credentials)
			if progress.Empty || err == nil {
				t.Fatalf("got %+v, %v; want a failure", progress, err)
			}
			if got := objectstore.Quote(err); !strings.HasSuffix(got, c.quote) || strings.Contains(err.Error(), "proxy") {
				t.Errorf("Quote is %q of %q, want %q and nothing of the page", got, err, c.quote)
			}
			if _, ok := errors.AsType[*objectstore.Refused](err); ok != c.refused {
				t.Errorf("%v is a refusal: %t, want %t", err, ok, c.refused)
			}
			err = opened(t, l, credentials).Put(t.Context(), savedKey, bytes.NewReader(content(100)))
			if err == nil || errors.Is(err, objectstore.ErrOutcomeUnknown) {
				t.Errorf("got %v, want a failure without a doubt, since the put sent nothing", err)
			}
		})
	}
}

func TestATokenServerThatFailsOnceIsAskedAgain(t *testing.T) {
	p := gcsInMemory(t)
	p.Next("Token", storetest.Fault{Status: http.StatusServiceUnavailable, Code: "internal_failure"})
	put(t, p.open(t), savedKey, content(100))
	p.holds(t, stored, content(100))
}

func TestAnAnswerOfGooglesIsQuotedByItsFirstReasonAndNeverItsPage(t *testing.T) {
	const page = "<!DOCTYPE html><html><body>a proxy's page</body></html>"
	for name, c := range map[string]struct {
		status  int
		body    string
		quote   string
		refused bool
	}{
		"Google's form": {http.StatusForbidden, `{"error":{"code":403,"message":"The bucket is locked.","errors":[{"reason":"retentionPolicyNotMet"},{"reason":"forbidden"}]}}`, "retentionPolicyNotMet: The bucket is locked.", true},
		"no reason":     {http.StatusForbidden, `{"error":{"code":403,"message":"The bucket is locked."}}`, "403: The bucket is locked.", true},
		"a page":        {http.StatusBadGateway, page, "502: Bad Gateway", false},
		"a page of 404": {http.StatusNotFound, page, "404: Not Found", true},
		"a redirect":    {http.StatusTemporaryRedirect, "", "307: Temporary Redirect", true},
		"a 400":         {http.StatusBadRequest, `{"error":{"code":400,"message":"Invalid argument.","errors":[{"reason":"invalid"}]}}`, "invalid: Invalid argument.", true},
		"a 412":         {http.StatusPreconditionFailed, `{"error":{"code":412,"message":"A policy forbids it.","errors":[{"reason":"orgPolicyConstraintFailed"}]}}`, "orgPolicyConstraintFailed: A policy forbids it.", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := storetest.NewGCS(t, bucket)
			f.Put(stored)
			elsewhere := storetest.NewGCS(t, bucket)
			l, credentials := behind(t, f, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == "/token" {
					return false
				}
				w.Header().Set("Location", elsewhere.URL+r.URL.RequestURI())
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
				return true
			})
			h := opened(t, l, credentials)
			progress, err := objectstore.Delete(t.Context(), l, credentials)
			if progress.Empty {
				t.Error("the prefix counts as empty")
			}
			_, listed := h.List(t.Context(), directory)
			_, _, got := h.Get(t.Context(), savedKey)
			for call, err := range map[string]error{"the deletion": err, "the listing": listed, "the get": got, "the put": h.Put(t.Context(), savedKey, bytes.NewReader(content(100)))} {
				if err == nil {
					t.Fatalf("%s did not fail", call)
				}
				if said := objectstore.Quote(err); said != c.quote || strings.Contains(err.Error(), "proxy") {
					t.Errorf("Quote of %s is %q of %q, want %q and nothing of the page", call, said, err, c.quote)
				}
				if _, ok := errors.AsType[*objectstore.Refused](err); ok != c.refused {
					t.Errorf("%s is a refusal: %t, want %t: %v", call, ok, c.refused, err)
				}
			}
			if calls := elsewhere.Operations(); len(calls) > 0 {
				t.Errorf("a redirect was followed to %v", calls)
			}
		})
	}
}

func TestAnEmptyPageOfGooglesIsNotTheLast(t *testing.T) {
	p := gcsInMemory(t)
	p.Put(stored)
	for _, operation := range []string{"List", "ListVersions"} {
		page := 0
		p.replace(operation, func(body string) string {
			if page++; page%2 == 1 {
				return `{"kind":"storage#objects","nextPageToken":"from-0"}`
			}
			return body
		})
	}
	if objects, err := p.open(t).List(t.Context(), directory); err != nil || len(objects) != 1 {
		t.Errorf("listed %v, %v; want the object of the second page", objects, err)
	}
	if progress, err := objectstore.Delete(t.Context(), p.location, p.credentials); err != nil || !progress.Empty || progress.Deleted != 1 {
		t.Errorf("got %+v, %v; want the object of the second page deleted", progress, err)
	}
	p.nothingLeft(t)
}

func TestAnEmptyPageOfGooglesThatNamesItselfFailsItsListing(t *testing.T) {
	for operation, l := range map[string]listed{"List": ofGoogle.listings()[0], "ListVersions": ofGoogle.listings()[1]} {
		t.Run(operation, func(t *testing.T) {
			p := gcsInMemory(t)
			p.replace(operation, func(string) string { return `{"kind":"storage#objects","nextPageToken":"again"}` })
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, err := l.list(ctx, p.open(t))
			refused(t, err, "ListingIncomplete")
			if got := p.asked(operation); got != 2 {
				t.Errorf("the store was asked for %d pages, want 2", got)
			}
		})
	}
}

func TestAnEntryOfGooglesThatIsNoObjectFailsItsListing(t *testing.T) {
	p := gcsInMemory(t)
	p.Put(stored)
	for _, operation := range []string{"List", "ListVersions"} {
		p.replace(operation, func(string) string { return `{"kind":"storage#objects","items":[null]}` })
	}
	h := p.open(t)
	_, listed := h.List(t.Context(), directory)
	_, deleted := objectstore.Delete(t.Context(), p.location, p.credentials)
	for _, err := range []error{listed, h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)), deleted} {
		refused(t, err, "ListingIncomplete")
	}
	p.holds(t, stored, []byte("x"))
}

func TestAnEntryOfGooglesWithoutATimeOrAGenerationFailsItsListing(t *testing.T) {
	for field, l := range map[string]listed{"timeCreated": ofGoogle.listings()[0], "generation": ofGoogle.listings()[1]} {
		t.Run(field, func(t *testing.T) {
			p := gcsInMemory(t)
			p.Put(ownPrefix + "/" + directory + "/" + p.secrets[0])
			l.plant(p)
			before := p.left()
			named := regexp.MustCompile(`,"` + field + `":"[^"]*"`)
			p.replace(l.operation, func(body string) string { return named.ReplaceAllString(body, "") })
			_, err := l.list(t.Context(), p.open(t))
			refused(t, err, "ListingIncomplete")
			p.tellsNoSecret(t, err)
			if got := p.left(); len(got) != len(before) {
				t.Errorf("the store keeps %v, want all of %v", got, before)
			}
		})
	}
}

func TestADeletionOfGooglesTellsItsFirstRefusal(t *testing.T) {
	kept := storetest.Fault{Status: http.StatusForbidden, Code: "retentionPolicyNotMet"}
	for name, c := range map[string]struct {
		faults         []storetest.Fault
		asked, deleted int
	}{
		"before another":                 {[]storetest.Fault{{}, kept, {Status: http.StatusForbidden, Code: "forbidden"}}, 4, 2},
		"and stops where no answer came": {append([]storetest.Fault{{}, kept}, times(3, storetest.Fault{Cut: true})...), 5, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := gcsInMemory(t)
			p.Put(ownPrefix+"/a", ownPrefix+"/b", ownPrefix+"/c", ownPrefix+"/d")
			p.Next("Delete", c.faults...)
			progress, err := objectstore.Delete(t.Context(), p.location, p.credentials)
			refused(t, err, kept.Code)
			if progress.Deleted != c.deleted || p.asked("Delete") != c.asked {
				t.Errorf("got %+v after %d calls, want %d deleted after %d", progress, p.asked("Delete"), c.deleted, c.asked)
			}
		})
	}
}

func TestADeletionOfGooglesEndsWhereTheAccountIsRefusedAToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, h := gcsOnPipes(t)
		p.fake.(*storetest.GCS).Lifetime = 11 * time.Second
		p.keepHistory(stored)
		p.Next("Delete", storetest.Fault{Delay: 2 * time.Second})
		p.Next("Token", storetest.Fault{}, storetest.Fault{Status: http.StatusBadRequest, Code: "invalid_grant"})
		refused(t, h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)), "invalid_grant")
		if tokens, left := p.asked("Token"), p.left(); tokens != 2 || len(left) != 2 {
			t.Errorf("the store was asked for %d tokens and keeps %v, want 2 and two of three versions", tokens, left)
		}
	})
}

func TestAnAnswerOfGooglesThatSaysNoLengthFailsTheGet(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	l, c := behind(t, f, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Query().Get("alt") != "media" {
			return false
		}
		_, _ = io.WriteString(w, "some bytes")
		_ = http.NewResponseController(w).Flush()
		return true
	})
	if r, size, err := opened(t, l, c).Get(t.Context(), savedKey); err == nil {
		_ = r.Close()
		t.Errorf("an answer without a length gave a body of %d bytes", size)
	}
}

func TestAnAccountWithoutItsIDsLeavesTheStoresWordsWhole(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	storetest.Clean(t)
	h := opened(t, gcsLocation(bucket, f.URL), without(t, f.Account(), func(file map[string]any) { delete(file, "client_id"); file["private_key_id"] = " " }))
	f.Next("List", storetest.Fault{Status: http.StatusForbidden, Code: "forbidden", Says: "no right to list"})
	_, err := h.List(t.Context(), directory)
	if got := objectstore.Quote(err); got != "forbidden: no right to list" {
		t.Errorf("Quote is %q, want the store's words as they are", got)
	}
}

func TestGoogleIsAskedForABodyAsItIs(t *testing.T) {
	f := storetest.NewGCS(t, bucket)
	p := gcsOver(t, f)
	p.Write(stored, content(100))
	r, _, err := p.open(t).Get(t.Context(), savedKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	for _, request := range f.Requests() {
		if takes := request.Header.Get("Accept-Encoding"); takes != "" {
			t.Errorf("%s takes %s, whose answer has no length of its own", request.Operation, takes)
		}
	}
}

func TestAGoogleStoreIsTrustedByTheSecretsBundleAlone(t *testing.T) {
	storetest.Clean(t)
	f := storetest.NewGCS(t, bucket)
	server := httptest.NewTLSServer(f)
	t.Cleanup(server.Close)
	l, credentials := gcsLocation(bucket, server.URL), movedTo(f, server.URL)
	if _, err := opened(t, l, credentials).List(t.Context(), directory); err == nil {
		t.Error("a certificate that nobody signed was taken")
	}
	credentials["trustedCaCert"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if _, err := opened(t, l, credentials).List(t.Context(), directory); err != nil {
		t.Errorf("the certificate of the Secret's own bundle is refused: %v", err)
	}
}
