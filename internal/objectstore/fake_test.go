// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type fakeS3 struct {
	*httptest.Server
	mu           sync.Mutex
	bucket       string
	versioning   string
	entries      []entry
	uploads      []upload
	nextID       int
	page         int
	gone         bool
	refuseStatus int
	refuseCode   string
	failing      map[string]failure
	canned       map[string]canned
	keyErrors    map[string]string
	sticky       map[string]bool
	backwards    bool
	ignorePrefix bool
	finishing    bool
	replace      map[string]func(string) string
	declared     map[string]int
	block        chan struct{}
	requests     []string
	signed       []string
	prefixes     []string
}

type entry struct {
	key, versionID string
	marker         bool
}

type upload struct {
	key, id string
}

type failure struct {
	status int
	code   string
}

type canned struct {
	status int
	body   string
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{bucket: bucket, page: 1000, keyErrors: map[string]string{}, sticky: map[string]bool{}, failing: map[string]failure{}, canned: map[string]canned{}, replace: map[string]func(string) string{}, declared: map[string]int{}}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

const (
	s3Namespace     = "http://s3.amazonaws.com/doc/2006-03-01/"
	deleteRequestID = "delete-answer-request"
	deleteHostID    = "delete-answer-host"
)

func (f *fakeS3) put(keys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, key := range keys {
		f.entries = append(f.entries, entry{key: key, versionID: f.version()})
	}
}

func (f *fakeS3) deleteMarker(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, entry{key: key, versionID: f.version(), marker: true})
}

func (f *fakeS3) startUpload(keys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, key := range keys {
		f.nextID++
		f.uploads = append(f.uploads, upload{key: key, id: "upload-" + strconv.Itoa(f.nextID)})
	}
}

func (f *fakeS3) version() string {
	if f.versioning != "Enabled" {
		return "null"
	}
	f.nextID++
	return "v" + strconv.Itoa(f.nextID)
}

func (f *fakeS3) under(prefix string) (entries []entry, uploads []upload) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.entries {
		if strings.HasPrefix(e.key, prefix) {
			entries = append(entries, e)
		}
	}
	for _, u := range f.uploads {
		if strings.HasPrefix(u.key, prefix) {
			uploads = append(uploads, u)
		}
	}
	return entries, uploads
}

func (f *fakeS3) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

func (f *fakeS3) signatures() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.signed)
}

func (f *fakeS3) listed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.prefixes)
}

func (f *fakeS3) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	block := f.block
	query := r.URL.Query()
	f.requests = append(f.requests, r.Method+" "+r.URL.RawQuery)
	if credential, ok := strings.CutPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="); ok {
		parts := strings.Split(strings.SplitN(credential, ",", 2)[0], "/")
		if len(parts) >= 3 {
			f.signed = append(f.signed, parts[0]+" "+parts[2])
		}
	}
	if _, ok := query["prefix"]; ok {
		f.prefixes = append(f.prefixes, query.Get("prefix"))
	}
	f.mu.Unlock()
	if _, ok := query["versioning"]; ok && block != nil {
		<-block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	switch {
	case f.refuseStatus != 0:
		s3Error(w, f.refuseStatus, f.refuseCode)
		return
	case f.gone || bucket != f.bucket:
		s3Error(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	if failure, ok := f.failing[operation(r.Method, query)]; ok {
		s3Error(w, failure.status, failure.code)
		return
	}
	if answer, ok := f.canned[operation(r.Method, query)]; ok {
		identify(w)
		w.WriteHeader(answer.status)
		_, _ = io.WriteString(w, answer.body)
		return
	}
	_, versioning := query["versioning"]
	_, versions := query["versions"]
	_, deletes := query["delete"]
	_, uploads := query["uploads"]
	asked := query.Get("prefix")
	prefix := asked
	if f.ignorePrefix {
		prefix = ""
	}
	switch {
	case r.Method == http.MethodGet && versioning:
		status := ""
		if f.versioning != "" {
			status = "<Status>" + f.versioning + "</Status>"
		}
		reply(w, `<VersioningConfiguration xmlns="`+s3Namespace+`">`+status+`</VersioningConfiguration>`)
	case r.Method == http.MethodGet && query.Get("list-type") == "2":
		f.listObjects(w, asked, prefix)
	case r.Method == http.MethodGet && versions:
		f.listVersions(w, asked, prefix)
	case r.Method == http.MethodGet && uploads:
		f.listUploads(w, asked, prefix)
	case r.Method == http.MethodPost && deletes:
		f.deleteObjects(w, r)
	case r.Method == http.MethodDelete && query.Get("uploadId") != "":
		f.abort(w, key, query.Get("uploadId"))
	default:
		s3Error(w, http.StatusNotImplemented, "NotImplemented")
	}
}

func operation(method string, query url.Values) string {
	switch {
	case method != http.MethodGet:
		return ""
	case query.Has("versioning"):
		return "GetBucketVersioning"
	case query.Get("list-type") == "2":
		return "ListObjectsV2"
	case query.Has("versions"):
		return "ListObjectVersions"
	case query.Has("uploads"):
		return "ListMultipartUploads"
	}
	return ""
}

func reply(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>`+body)
}

func (f *fakeS3) replyList(w http.ResponseWriter, operation, body string) {
	replace, ok := f.replace[operation]
	if !ok {
		reply(w, body)
		return
	}
	identify(w)
	w.Header().Set("Content-Type", "application/xml")
	if length, ok := f.declared[operation]; ok {
		w.Header().Set("Content-Length", strconv.Itoa(length))
	}
	_, _ = io.WriteString(w, replace(body))
}

var answers atomic.Int64

func s3Error(w http.ResponseWriter, status int, code string) {
	identify(w)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>the fake store answers %s</Message></Error>`, code, code)
}

func identify(w http.ResponseWriter) {
	n := answers.Add(1)
	w.Header().Set("X-Amz-Request-Id", "request-"+strconv.FormatInt(n, 10))
	w.Header().Set("X-Amz-Id-2", "host-"+strconv.FormatInt(n, 10))
}

func escaped(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func (f *fakeS3) current(prefix string) []string {
	latest := map[string]entry{}
	var keys []string
	for _, e := range f.entries {
		if !strings.HasPrefix(e.key, prefix) {
			continue
		}
		if _, seen := latest[e.key]; !seen {
			keys = append(keys, e.key)
		}
		latest[e.key] = e
	}
	var current []string
	for _, key := range keys {
		if !latest[key].marker {
			current = append(current, key)
		}
	}
	slices.Sort(current)
	return current
}

func (f *fakeS3) listObjects(w http.ResponseWriter, asked, prefix string) {
	keys := f.current(prefix)
	truncated := len(keys) > f.page
	keys = keys[:min(len(keys), f.page)]
	var b strings.Builder
	fmt.Fprintf(&b, `<ListBucketResult xmlns="%s"><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>%t</IsTruncated>`, s3Namespace, f.bucket, escaped(asked), len(keys), truncated)
	for _, key := range keys {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>`, escaped(key))
	}
	if truncated {
		b.WriteString(`<NextContinuationToken>next</NextContinuationToken>`)
	}
	b.WriteString(`</ListBucketResult>`)
	f.replyList(w, "ListObjectsV2", b.String())
}

func (f *fakeS3) listVersions(w http.ResponseWriter, asked, prefix string) {
	var under []entry
	latest := map[string]int{}
	for i, e := range f.entries {
		if strings.HasPrefix(e.key, prefix) {
			under = append(under, e)
			latest[e.key] = i
		}
	}
	truncated := len(under) > f.page
	under = under[:min(len(under), f.page)]
	var b strings.Builder
	fmt.Fprintf(&b, `<ListVersionsResult xmlns="%s"><Name>%s</Name><Prefix>%s</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>%t</IsTruncated>`, s3Namespace, f.bucket, escaped(asked), truncated)
	for _, e := range under {
		isLatest := f.entries[latest[e.key]] == e
		element := "Version"
		if e.marker {
			element = "DeleteMarker"
		}
		fmt.Fprintf(&b, `<%s><Key>%s</Key><VersionId>%s</VersionId><IsLatest>%t</IsLatest></%s>`, element, escaped(e.key), e.versionID, isLatest, element)
	}
	if truncated {
		b.WriteString(`<NextKeyMarker>next</NextKeyMarker><NextVersionIdMarker>next</NextVersionIdMarker>`)
	}
	b.WriteString(`</ListVersionsResult>`)
	f.replyList(w, "ListObjectVersions", b.String())
}

func (f *fakeS3) listUploads(w http.ResponseWriter, asked, prefix string) {
	var under []upload
	for _, u := range f.uploads {
		if strings.HasPrefix(u.key, prefix) {
			under = append(under, u)
		}
	}
	truncated := len(under) > f.page
	under = under[:min(len(under), f.page)]
	var b strings.Builder
	fmt.Fprintf(&b, `<ListMultipartUploadsResult xmlns="%s"><Bucket>%s</Bucket><Prefix>%s</Prefix><MaxUploads>1000</MaxUploads><IsTruncated>%t</IsTruncated>`, s3Namespace, f.bucket, escaped(asked), truncated)
	for _, u := range under {
		fmt.Fprintf(&b, `<Upload><Key>%s</Key><UploadId>%s</UploadId></Upload>`, escaped(u.key), u.id)
	}
	if f.finishing {
		f.uploads = slices.DeleteFunc(f.uploads, func(u upload) bool { return slices.Contains(under, u) })
	}
	b.WriteString(`</ListMultipartUploadsResult>`)
	f.replyList(w, "ListMultipartUploads", b.String())
}

type deleteRequest struct {
	Objects []struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId"`
	} `xml:"Object"`
	Quiet bool `xml:"Quiet"`
}

func (f *fakeS3) deleteObjects(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s3Error(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	var request deleteRequest
	if err := xml.Unmarshal(body, &request); err != nil {
		s3Error(w, http.StatusBadRequest, "MalformedXML")
		return
	}
	w.Header().Set("X-Amz-Request-Id", deleteRequestID)
	w.Header().Set("X-Amz-Id-2", deleteHostID)
	var b strings.Builder
	fmt.Fprintf(&b, `<DeleteResult xmlns="%s">`, s3Namespace)
	if f.backwards {
		slices.Reverse(request.Objects)
	}
	for _, object := range request.Objects {
		if code, ok := f.keyErrors[object.Key]; ok {
			fmt.Fprintf(&b, `<Error><Key>%s</Key><VersionId>%s</VersionId><Code>%s</Code><Message>the fake store answers %s</Message></Error>`, escaped(object.Key), object.VersionID, code, code)
			continue
		}
		if !request.Quiet {
			fmt.Fprintf(&b, `<Deleted><Key>%s</Key></Deleted>`, escaped(object.Key))
		}
		if f.sticky[object.Key] {
			continue
		}
		switch {
		case object.VersionID != "":
			f.entries = slices.DeleteFunc(f.entries, func(e entry) bool { return e.key == object.Key && e.versionID == object.VersionID })
		case f.versioning == "":
			f.entries = slices.DeleteFunc(f.entries, func(e entry) bool { return e.key == object.Key })
		default:
			f.entries = append(f.entries, entry{key: object.Key, versionID: f.version(), marker: true})
		}
	}
	b.WriteString(`</DeleteResult>`)
	reply(w, b.String())
}

func (f *fakeS3) abort(w http.ResponseWriter, key, id string) {
	i := slices.IndexFunc(f.uploads, func(u upload) bool { return u.key == key && u.id == id })
	if i < 0 {
		s3Error(w, http.StatusNotFound, "NoSuchUpload")
		return
	}
	f.uploads = slices.Delete(f.uploads, i, i+1)
	w.WriteHeader(http.StatusNoContent)
}
