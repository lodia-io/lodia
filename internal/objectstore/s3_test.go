// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
)

const requestsFile = "testdata/s3-requests.txt"

var update = flag.Bool("update", false, "rewrite "+requestsFile+" from the calls that the test makes")

var varies = []struct {
	pattern *regexp.Regexp
	with    string
}{
	{regexp.MustCompile(`(Amz-Sdk-Invocation-Id: )\S+`), "${1}<id>"},
	{regexp.MustCompile(`(X-Amz-Date: )\w+`), "${1}<time>"},
	{regexp.MustCompile(`(Credential=[^/]+/)\d+/`), "${1}<day>/"},
	{regexp.MustCompile(`(Signature=)\w+`), "${1}<signature>"},
	{regexp.MustCompile(`(User-Agent: )[^|]*?(m/\S+)?( \||\n)`), "${1}<the SDK> ${2}${3}"},
}

type recorder struct {
	store http.Handler
	text  strings.Builder
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if request.Header.Get("Authorization") == "" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(request.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var headers []string
	for _, name := range slices.Sorted(maps.Keys(request.Header)) {
		headers = append(headers, name+": "+strings.Join(request.Header[name], ", "))
	}
	said := string(body)
	if len(body) > 4096 {
		said = fmt.Sprintf("%d bytes of the SHA-256 %x", len(body), sha256.Sum256(body))
	}
	line := fmt.Sprintf("%s %s %s\n  %s\n  length %d %v: %s\n", request.Method, request.RequestURI, request.Proto, strings.Join(headers, " | "), request.ContentLength, request.TransferEncoding, strings.ReplaceAll(said, "\r\n", "<crlf>"))
	for _, v := range varies {
		line = v.pattern.ReplaceAllString(line, v.with)
	}
	r.text.WriteString(line)
	request.Body = io.NopCloser(bytes.NewReader(body))
	r.store.ServeHTTP(w, request)
}

func TestS3IsAskedByTheRecordedRequests(t *testing.T) {
	storetest.Clean(t)
	r := &recorder{}
	for _, c := range []struct{ versioning, checksum string }{{"", ""}, {"Enabled", "when_supported"}} {
		f := storetest.New(t, bucket)
		f.Page = 2
		r.store = f
		server := httptest.NewServer(r)
		t.Cleanup(server.Close)
		l, credentials := location(f, ownPrefix), secret("")
		l.Endpoint = server.URL
		if c.checksum != "" {
			credentials["requestChecksumCalculation"] = []byte(c.checksum)
		}
		h := opened(t, l, credentials)
		say := func(call string) {
			fmt.Fprintf(&r.text, "\n# %s, versioning %q, checksums %q\n", call, c.versioning, c.checksum)
		}

		say("a put of two parts")
		put(t, h, savedKey, content(partSize+100))
		say("a put whose reader fails after a part")
		if err := h.Put(t.Context(), savedKey, io.MultiReader(bytes.NewReader(content(partSize)), iotest.ErrReader(errors.New("broke")))); err == nil {
			t.Fatal("a put whose reader failed did not fail")
		}
		say("a get")
		body, _, err := h.Get(t.Context(), savedKey)
		if err != nil {
			t.Fatal(err)
		}
		_ = body.Close()
		f.Put(ownPrefix+"/"+directory+"/b", ownPrefix+"/"+directory+"/c")
		say("a list of two pages")
		if objects, err := h.List(t.Context(), directory); err != nil || len(objects) != 3 {
			t.Fatalf("listed %v, %v; want three objects", objects, err)
		}
		f.StartUpload(stored, stored, stored)
		say("the unfinished uploads of two pages")
		uploads, err := h.Unfinished(t.Context(), directory)
		if err != nil || len(uploads) != 3 {
			t.Fatalf("listed %v, %v; want three uploads", uploads, err)
		}
		say("the end of an upload")
		if err := h.End(t.Context(), uploads[0]); err != nil {
			t.Fatal(err)
		}
		if f.Versioning = c.versioning; c.versioning != "" {
			f.Put(stored, stored)
			f.DeleteMarker(stored)
		}
		say("the deletion of a save")
		if err := h.DeleteSave(t.Context(), saved(objectstore.CauseFirst)); err != nil {
			t.Fatal(err)
		}
		say("the deletion of the prefix")
		if progress, err := objectstore.Delete(t.Context(), l, credentials); err != nil || !progress.Empty {
			t.Fatalf("got %+v, %v; want an empty prefix", progress, err)
		}
		if left := remaining(f, ""); len(left) > 0 {
			t.Errorf("left are %v", left)
		}
	}
	if *update {
		if err := os.WriteFile(requestsFile, []byte(r.text.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(requestsFile)
	if err != nil {
		t.Fatal(err)
	}
	got, recorded := strings.Split(r.text.String(), "\n"), strings.Split(string(want), "\n")
	for i := range max(len(got), len(recorded)) {
		if i >= len(got) || i >= len(recorded) || got[i] != recorded[i] {
			t.Fatalf("line %d of the requests is\n%s\nand %s has\n%s\nIf the change is meant, run this test with -update.", i+1, at(got, i), requestsFile, at(recorded, i))
		}
	}
}

func at(lines []string, i int) string {
	if i < len(lines) {
		return lines[i]
	}
	return "nothing"
}
