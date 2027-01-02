// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package storetest_test

import (
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"

	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func TestMain(m *testing.M) {
	os.Exit(storetest.Run(m))
}

func call(t *testing.T, method, url, body string) (status int, etag, answer string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	read, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, response.Header.Get("ETag"), string(read)
}

func begun(t *testing.T, f *storetest.S3) string {
	t.Helper()
	object := f.URL + "/" + f.Bucket + "/a"
	_, _, answer := call(t, http.MethodPost, object+"?uploads=", "")
	id := regexp.MustCompile(`<UploadId>(.*)</UploadId>`).FindStringSubmatch(answer)
	if id == nil {
		t.Fatalf("the store began no upload: %s", answer)
	}
	return object + "?uploadId=" + id[1]
}

func naming(parts ...string) string {
	return "<CompleteMultipartUpload>" + strings.Join(parts, "") + "</CompleteMultipartUpload>"
}

func part(number, etag string) string {
	return "<Part><PartNumber>" + number + "</PartNumber><ETag>" + storetest.Escaped(etag) + "</ETag></Part>"
}

func TestAnUploadIsCompletedOnlyWithTheWholeOfItsParts(t *testing.T) {
	f := storetest.New(t, "bucket")
	upload := begun(t, f)
	_, small, _ := call(t, http.MethodPut, upload+"&partNumber=1", "small")
	_, last, _ := call(t, http.MethodPut, upload+"&partNumber=2", "last")
	for code, parts := range map[string]string{
		"MalformedXML":     naming(),
		"InvalidPart":      naming(part("1", last)),
		"InvalidPartOrder": naming(part("2", last), part("1", small)),
		"EntityTooSmall":   naming(part("1", small), part("2", last)),
	} {
		if status, _, answer := call(t, http.MethodPost, upload, parts); status != http.StatusBadRequest || !strings.Contains(answer, code) {
			t.Errorf("the store answered %d %s, want %s", status, answer, code)
		}
	}
	if _, ok := f.Object("a"); ok {
		t.Error("an upload that was refused became an object")
	}
}

func TestAPartOnItsWayBringsAnEndedUploadBack(t *testing.T) {
	f := storetest.New(t, "bucket")
	upload := begun(t, f)
	release := make(chan struct{})
	f.Next("UploadPart", storetest.Fault{Hold: release})
	done := make(chan int, 1)
	go func() {
		status, _, _ := call(t, http.MethodPut, upload+"&partNumber=1", "late")
		done <- status
	}()
	f.Await(t, "UploadPart", 1)
	if status, _, _ := call(t, http.MethodDelete, upload, ""); status != http.StatusNoContent {
		t.Fatalf("the store answered %d to the end of an upload", status)
	}
	if _, uploads := f.Under(""); len(uploads) > 0 {
		t.Fatalf("the store keeps %v, want the upload ended", uploads)
	}
	close(release)
	if status := <-done; status != http.StatusOK {
		t.Errorf("the store answered %d to the late part", status)
	}
	if _, uploads := f.Under(""); len(uploads) != 1 {
		t.Errorf("the store keeps the uploads %v, want the one that the part brought back", uploads)
	}
}

func TestARequestWithoutCredentialsIsNoCallOfAStore(t *testing.T) {
	s3, gcs := storetest.New(t, "bucket"), storetest.NewGCS(t, "bucket")
	for address, operations := range map[string]func() []string{s3.URL: s3.Operations, gcs.URL: gcs.Operations} {
		response, err := http.Get(address + "/raft/stream/message/5137d67ba85991ab")
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if calls := operations(); len(calls) > 0 {
			t.Errorf("another program's request counted as %v", calls)
		}
	}
}
