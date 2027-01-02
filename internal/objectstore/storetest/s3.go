// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package storetest is an S3 store in memory, for the tests of internal/objectstore and of what calls it.
// It imports no SDK, so that depguard lets every test have it.
package storetest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// S3 is a store of one bucket.
// A test sets its fields before the calls that they are for.
type S3 struct {
	*httptest.Server
	Bucket     string
	Versioning string
	// Page is how many entries a page of a listing has.
	Page int
	// Now is the store's clock.
	Now func() time.Time
	// RefuseStatus and RefuseCode are the answer to every call, once set.
	RefuseStatus int
	RefuseCode   string
	// Gone says that the bucket is.
	Gone bool
	// Failing, Canned, Replace and Declared are by operation: an error, a whole answer, a listing's body put in place of the store's, its Content-Length.
	Failing  map[string]Failure
	Canned   map[string]Canned
	Replace  map[string]func(string) string
	Declared map[string]int
	// KeyErrors is the code with which a DeleteObjects refuses a key, and Sticky the keys that stay after one.
	KeyErrors map[string]string
	Sticky    map[string]bool
	// Backwards has a DeleteObjects answer for its keys from the last to the first.
	Backwards bool
	// IgnorePrefix has a listing show the whole bucket.
	IgnorePrefix bool
	// Finishing has each upload that a listing showed end by itself.
	Finishing bool
	// Block holds every GetBucketVersioning.
	Block chan struct{}

	mu       sync.Mutex
	entries  []*Entry
	uploads  []*Upload
	nextID   int
	faults   map[string][]Fault
	requests []Request
	closed   chan struct{}
	dialed   chan net.Conn
}

// Entry is one version of an object, or a delete marker.
type Entry struct {
	Key, VersionID string
	Marker         bool
	Body           []byte
	Modified       time.Time
}

// Upload is one in parts that was neither completed nor ended.
type Upload struct {
	Key, ID string
	Started time.Time

	algorithm string
	parts     map[int]part
	completed bool
}

type part struct {
	body           []byte
	etag, checksum string
}

type Failure struct {
	Status int
	Code   string
}

type Canned struct {
	Status int
	Body   string
}

// Request is a call that reached the store, whatever became of it.
type Request struct {
	Operation, Method, Query, Key string
	Header                        http.Header
}

// Fault is what befalls one call, and the zero Fault is nothing.
type Fault struct {
	// Answer has the fault befall the answer, after the store did what was asked, and not the request, before it does.
	Answer bool
	// Bytes of the request's body pass first, or of the answer's.
	Bytes int
	// Hold keeps the call until it is closed, or the store is, also when the client has gone: then the store goes on with what it was asked.
	Hold <-chan struct{}
	// Delay is how long the call waits.
	Delay time.Duration
	// Cut closes the connection, and Status and Code are an answer in place of the store's.
	Cut    bool
	Status int
	Code   string
	// Rate is how many bytes of the two bodies pass in a second.
	Rate int
}

const (
	Namespace = "http://s3.amazonaws.com/doc/2006-03-01/"
	// DeleteRequestID and DeleteHostID are the IDs of every answer to a DeleteObjects.
	DeleteRequestID = "delete-answer-request"
	DeleteHostID    = "delete-answer-host"

	// smallestPart is S3's own, for every part but the last.
	smallestPart = 5 << 20
	// pieces is how many in a second carry a body at a Rate, at the least.
	pieces = 20
)

// New starts a store that closes with the test, and lets go of every call that it holds then.
func New(t testing.TB, bucket string) *S3 {
	t.Helper()
	f := unstarted(t, bucket)
	f.Start()
	return f
}

// InMemory is New for a test in a bubble of testing/synctest, whose clock stands still while a socket is read.
// Only Dial reaches it, over connections that buffer nothing.
func InMemory(t testing.TB, bucket string) *S3 {
	t.Helper()
	f := unstarted(t, bucket)
	_ = f.Listener.Close()
	f.Listener = inMemory{f}
	f.Start()
	return f
}

// Dial connects to a store in memory, whatever the address.
func (f *S3) Dial(context.Context, string, string) (net.Conn, error) {
	ours, theirs := net.Pipe()
	select {
	case f.dialed <- theirs:
		return ours, nil
	case <-f.closed:
		return nil, net.ErrClosed
	}
}

type inMemory struct{ *S3 }

func (m inMemory) Accept() (net.Conn, error) {
	select {
	case c := <-m.dialed:
		return c, nil
	case <-m.closed:
		return nil, net.ErrClosed
	}
}

func (inMemory) Close() error   { return nil }
func (inMemory) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

func unstarted(t testing.TB, bucket string) *S3 {
	f := &S3{
		Bucket: bucket, Page: 1000, Now: time.Now,
		Failing: map[string]Failure{}, Canned: map[string]Canned{}, Replace: map[string]func(string) string{}, Declared: map[string]int{},
		KeyErrors: map[string]string{}, Sticky: map[string]bool{},
		faults: map[string][]Fault{}, closed: make(chan struct{}), dialed: make(chan net.Conn),
	}
	f.Server = httptest.NewUnstartedServer(f)
	f.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		if secured, ok := c.(*tls.Conn); ok {
			c = secured.NetConn()
		}
		if tcp, ok := c.(*net.TCPConn); ok {
			// Else the system takes megabytes of a part in the store's place, and a slow store looks fast and then dead.
			_ = tcp.SetReadBuffer(256 << 10)
		}
		return ctx
	}
	t.Cleanup(func() {
		close(f.closed)
		f.Close()
	})
	return f
}

// Put puts objects of one byte.
func (f *S3) Put(keys ...string) {
	for _, key := range keys {
		f.Write(key, []byte("x"))
	}
}

func (f *S3) Write(key string, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.add(&Entry{Key: key, Body: body})
}

func (f *S3) DeleteMarker(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.add(&Entry{Key: key, Marker: true})
}

// add replaces the version without an ID, which a bucket that keeps no versions has one of.
func (f *S3) add(e *Entry) {
	e.Modified = f.Now()
	e.VersionID = "null"
	if f.Versioning == "Enabled" {
		f.nextID++
		e.VersionID = "v" + strconv.Itoa(f.nextID)
	} else {
		f.entries = slices.DeleteFunc(f.entries, func(old *Entry) bool { return old.Key == e.Key && old.VersionID == "null" })
	}
	f.entries = append(f.entries, e)
}

func (f *S3) StartUpload(keys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, key := range keys {
		f.start(key)
	}
}

func (f *S3) start(key string) *Upload {
	f.nextID++
	u := &Upload{Key: key, ID: "upload-" + strconv.Itoa(f.nextID), Started: f.Now(), parts: map[int]part{}}
	f.uploads = append(f.uploads, u)
	return u
}

// Under is every version, delete marker and unfinished upload whose key begins with prefix.
func (f *S3) Under(prefix string) (entries []Entry, uploads []Upload) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.entries {
		if strings.HasPrefix(e.Key, prefix) {
			entries = append(entries, *e)
		}
	}
	for _, u := range f.uploads {
		if strings.HasPrefix(u.Key, prefix) {
			uploads = append(uploads, *u)
		}
	}
	return entries, uploads
}

// Object is the current version of a key.
func (f *S3) Object(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e := f.latest(key); e != nil && !e.Marker {
		return slices.Clone(e.Body), true
	}
	return nil, false
}

func (f *S3) latest(key string) *Entry {
	for _, e := range slices.Backward(f.entries) {
		if e.Key == key {
			return e
		}
	}
	return nil
}

// Next has the next calls of an operation meet a fault each, in turn.
func (f *S3) Next(operation string, faults ...Fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults[operation] = append(f.faults[operation], faults...)
}

func (f *S3) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

// Operations are the names of the calls that reached the store, in their order.
func (f *S3) Operations() []string {
	var names []string
	for _, request := range f.Requests() {
		names = append(names, request.Operation)
	}
	return names
}

// Await returns once so many calls of an operation have reached the store.
func (f *S3) Await(t testing.TB, operation string, calls int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		reached := 0
		for _, name := range f.Operations() {
			if name == operation {
				reached++
			}
		}
		if reached >= calls {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d calls of %s reached the store in 10 s, want %d", reached, operation, calls)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Calls are the method and the query of each request.
func (f *S3) Calls() []string {
	var calls []string
	for _, request := range f.Requests() {
		calls = append(calls, request.Method+" "+request.Query)
	}
	return calls
}

// Signatures are the access key and the region of each request that was signed.
func (f *S3) Signatures() []string {
	var signed []string
	for _, request := range f.Requests() {
		if credential, ok := strings.CutPrefix(request.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="); ok {
			parts := strings.Split(strings.SplitN(credential, ",", 2)[0], "/")
			if len(parts) >= 3 {
				signed = append(signed, parts[0]+" "+parts[2])
			}
		}
	}
	return signed
}

// Listed are the prefixes that were listed.
func (f *S3) Listed() []string {
	var prefixes []string
	for _, request := range f.Requests() {
		if query, err := url.ParseQuery(request.Query); err == nil && query.Has("prefix") {
			prefixes = append(prefixes, query.Get("prefix"))
		}
	}
	return prefixes
}

// call is a request on its way through the store.
type call struct {
	operation, key string
	query          url.Values
	header         http.Header
	body           []byte
	// upload is the one that the call names, taken when the call came: what the store then works on, an abort does not stop.
	upload *Upload
}

func (f *S3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	c := &call{key: key, query: r.URL.Query(), header: r.Header}
	c.operation = operation(r.Method, key, c.query)

	f.mu.Lock()
	f.requests = append(f.requests, Request{Operation: c.operation, Method: r.Method, Query: r.URL.RawQuery, Key: key, Header: r.Header.Clone()})
	var fault Fault
	if queued := f.faults[c.operation]; len(queued) > 0 {
		fault, f.faults[c.operation] = queued[0], queued[1:]
	}
	block := f.Block
	for _, u := range f.uploads {
		if u.Key == key && u.ID == c.query.Get("uploadId") {
			c.upload = u
		}
	}
	f.mu.Unlock()
	if c.operation == "GetBucketVersioning" && block != nil {
		<-block
	}

	in := io.Reader(r.Body)
	if fault.Rate > 0 {
		in = &slow{Reader: in, rate: fault.Rate}
	}
	var body bytes.Buffer
	if !fault.Answer {
		_, _ = io.CopyN(&body, in, int64(fault.Bytes))
		if f.befall(w, fault) {
			return
		}
	}
	if _, err := io.Copy(&body, in); err != nil {
		Error(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	c.body = body.Bytes()

	answer := httptest.NewRecorder()
	f.mu.Lock()
	f.answer(answer, bucket, c)
	f.mu.Unlock()

	out := answer.Body.Bytes()
	begin := func() {
		maps.Copy(w.Header(), answer.Header())
		w.WriteHeader(answer.Code)
	}
	if fault.Answer {
		if first := min(fault.Bytes, len(out)); first > 0 {
			begin()
			begin = func() {}
			send(w, out[:first], fault.Rate)
			_ = http.NewResponseController(w).Flush()
			out = out[first:]
		}
		if f.befall(w, fault) {
			return
		}
	}
	begin()
	send(w, out, fault.Rate)
}

// befall says whether the fault took the place of what is left of the call.
func (f *S3) befall(w http.ResponseWriter, fault Fault) bool {
	if fault.Hold != nil {
		select {
		case <-fault.Hold:
		case <-f.closed:
			return true
		}
	}
	time.Sleep(fault.Delay)
	if fault.Cut {
		panic(http.ErrAbortHandler)
	}
	if fault.Status != 0 {
		Error(w, fault.Status, fault.Code)
	}
	return fault.Status != 0
}

type slow struct {
	io.Reader
	rate int
}

func (s *slow) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p[:min(len(p), max(1, s.rate/pieces))])
	time.Sleep(time.Duration(n) * time.Second / time.Duration(s.rate))
	return n, err
}

func send(w http.ResponseWriter, body []byte, rate int) {
	if rate <= 0 {
		_, _ = w.Write(body)
		return
	}
	for piece := range slices.Chunk(body, max(1, rate/pieces)) {
		time.Sleep(time.Second / pieces)
		_, _ = w.Write(piece)
		_ = http.NewResponseController(w).Flush()
	}
}

func (f *S3) answer(w http.ResponseWriter, bucket string, c *call) {
	switch {
	case f.RefuseStatus != 0:
		Error(w, f.RefuseStatus, f.RefuseCode)
		return
	case f.Gone || bucket != f.Bucket:
		Error(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	if failure, ok := f.Failing[c.operation]; ok {
		Error(w, failure.Status, failure.Code)
		return
	}
	if answer, ok := f.Canned[c.operation]; ok {
		Identify(w)
		w.WriteHeader(answer.Status)
		_, _ = io.WriteString(w, answer.Body)
		return
	}
	switch c.operation {
	case "GetBucketVersioning":
		status := ""
		if f.Versioning != "" {
			status = "<Status>" + f.Versioning + "</Status>"
		}
		reply(w, `<VersioningConfiguration xmlns="`+Namespace+`">`+status+`</VersioningConfiguration>`)
	case "ListObjectsV2":
		f.listObjects(w, c)
	case "ListObjectVersions":
		f.listVersions(w, c)
	case "ListMultipartUploads":
		f.listUploads(w, c)
	case "DeleteObjects":
		f.deleteObjects(w, c)
	case "GetObject":
		f.getObject(w, c)
	case "CreateMultipartUpload":
		u := f.start(c.key)
		u.algorithm = c.header.Get("X-Amz-Checksum-Algorithm")
		reply(w, `<InitiateMultipartUploadResult xmlns="`+Namespace+`"><Bucket>`+f.Bucket+`</Bucket><Key>`+Escaped(c.key)+`</Key><UploadId>`+u.ID+`</UploadId></InitiateMultipartUploadResult>`)
	case "UploadPart":
		f.uploadPart(w, c)
	case "CompleteMultipartUpload":
		f.complete(w, c)
	case "AbortMultipartUpload":
		f.abort(w, c)
	default:
		Error(w, http.StatusNotImplemented, "NotImplemented")
	}
}

// operation is S3's name of a call.
func operation(method, key string, query url.Values) string {
	switch {
	case method == http.MethodGet && key != "":
		return "GetObject"
	case method == http.MethodGet && query.Has("versioning"):
		return "GetBucketVersioning"
	case method == http.MethodGet && query.Get("list-type") == "2":
		return "ListObjectsV2"
	case method == http.MethodGet && query.Has("versions"):
		return "ListObjectVersions"
	case method == http.MethodGet && query.Has("uploads"):
		return "ListMultipartUploads"
	case method == http.MethodPost && query.Has("delete"):
		return "DeleteObjects"
	case method == http.MethodPost && query.Has("uploads"):
		return "CreateMultipartUpload"
	case method == http.MethodPost && query.Get("uploadId") != "":
		return "CompleteMultipartUpload"
	case method == http.MethodPut && query.Get("uploadId") != "":
		return "UploadPart"
	case method == http.MethodPut:
		return "PutObject"
	case method == http.MethodDelete && query.Get("uploadId") != "":
		return "AbortMultipartUpload"
	case method == http.MethodDelete:
		return "DeleteObject"
	}
	return method
}

func reply(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>`+body)
}

func (f *S3) replyList(w http.ResponseWriter, operation, body string) {
	replace, ok := f.Replace[operation]
	if !ok {
		reply(w, body)
		return
	}
	Identify(w)
	w.Header().Set("Content-Type", "application/xml")
	if length, ok := f.Declared[operation]; ok {
		w.Header().Set("Content-Length", strconv.Itoa(length))
	}
	_, _ = io.WriteString(w, replace(body))
}

var answers atomic.Int64

// Error answers as S3 does.
func Error(w http.ResponseWriter, status int, code string) {
	Identify(w)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>the fake store answers %s</Message></Error>`, code, code)
}

// Identify gives an answer IDs of its own.
func Identify(w http.ResponseWriter) {
	n := answers.Add(1)
	w.Header().Set("X-Amz-Request-Id", "request-"+strconv.FormatInt(n, 10))
	w.Header().Set("X-Amz-Id-2", "host-"+strconv.FormatInt(n, 10))
}

func Escaped(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// page cuts a listing in its order behind the marker at which it begins.
func page[E any](f *S3, all []E, marker, id string, is func(E) (key, id string)) (shown []E, truncated bool) {
	if marker != "" {
		at := slices.IndexFunc(all, func(e E) bool {
			k, i := is(e)
			return k == marker && i == id
		})
		if at < 0 {
			at = slices.IndexFunc(all, func(e E) bool {
				k, _ := is(e)
				return k > marker
			}) - 1
			if at < -1 {
				at = len(all) - 1
			}
		}
		all = all[at+1:]
	}
	return all[:min(len(all), f.Page)], len(all) > f.Page
}

// asked is the prefix of a listing, and the one that the store lists.
func (f *S3) asked(c *call) (asked, listed string) {
	asked = c.query.Get("prefix")
	if f.IgnorePrefix {
		return asked, ""
	}
	return asked, asked
}

const tokenIs = "after:"

func (f *S3) listObjects(w http.ResponseWriter, c *call) {
	asked, prefix := f.asked(c)
	after, token := strings.CutPrefix(c.query.Get("continuation-token"), tokenIs)
	if c.query.Has("continuation-token") && !token {
		Error(w, http.StatusBadRequest, "InvalidArgument")
		return
	}
	latest := map[string]*Entry{}
	for _, e := range f.entries {
		if strings.HasPrefix(e.Key, prefix) {
			latest[e.Key] = e
		}
	}
	var current []*Entry
	for _, key := range slices.Sorted(maps.Keys(latest)) {
		if !latest[key].Marker {
			current = append(current, latest[key])
		}
	}
	shown, truncated := page(f, current, after, "", func(e *Entry) (string, string) { return e.Key, "" })
	var b strings.Builder
	fmt.Fprintf(&b, `<ListBucketResult xmlns="%s"><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>%t</IsTruncated>`, Namespace, f.Bucket, Escaped(asked), len(shown), truncated)
	for _, e := range shown {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>`, Escaped(e.Key), stamp(e.Modified), len(e.Body))
	}
	if truncated && len(shown) > 0 {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, Escaped(tokenIs+shown[len(shown)-1].Key))
	}
	b.WriteString(`</ListBucketResult>`)
	f.replyList(w, c.operation, b.String())
}

func stamp(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func (f *S3) listVersions(w http.ResponseWriter, c *call) {
	asked, prefix := f.asked(c)
	var under []*Entry
	latest := map[string]*Entry{}
	for _, e := range slices.Backward(f.entries) {
		if strings.HasPrefix(e.Key, prefix) {
			under = append(under, e)
			if latest[e.Key] == nil {
				latest[e.Key] = e
			}
		}
	}
	slices.SortStableFunc(under, func(a, b *Entry) int { return strings.Compare(a.Key, b.Key) })
	shown, truncated := page(f, under, c.query.Get("key-marker"), c.query.Get("version-id-marker"), func(e *Entry) (string, string) { return e.Key, e.VersionID })
	var b strings.Builder
	fmt.Fprintf(&b, `<ListVersionsResult xmlns="%s"><Name>%s</Name><Prefix>%s</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>%t</IsTruncated>`, Namespace, f.Bucket, Escaped(asked), truncated)
	for _, e := range shown {
		element := "Version"
		if e.Marker {
			element = "DeleteMarker"
		}
		fmt.Fprintf(&b, `<%s><Key>%s</Key><VersionId>%s</VersionId><IsLatest>%t</IsLatest><LastModified>%s</LastModified></%s>`, element, Escaped(e.Key), e.VersionID, latest[e.Key] == e, stamp(e.Modified), element)
	}
	if truncated && len(shown) > 0 {
		last := shown[len(shown)-1]
		fmt.Fprintf(&b, `<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>`, Escaped(last.Key), last.VersionID)
	}
	b.WriteString(`</ListVersionsResult>`)
	f.replyList(w, c.operation, b.String())
}

func (f *S3) listUploads(w http.ResponseWriter, c *call) {
	asked, prefix := f.asked(c)
	var under []*Upload
	for _, u := range f.uploads {
		if strings.HasPrefix(u.Key, prefix) {
			under = append(under, u)
		}
	}
	slices.SortStableFunc(under, func(a, b *Upload) int { return strings.Compare(a.Key, b.Key) })
	shown, truncated := page(f, under, c.query.Get("key-marker"), c.query.Get("upload-id-marker"), func(u *Upload) (string, string) { return u.Key, u.ID })
	var b strings.Builder
	fmt.Fprintf(&b, `<ListMultipartUploadsResult xmlns="%s"><Bucket>%s</Bucket><Prefix>%s</Prefix><MaxUploads>1000</MaxUploads><IsTruncated>%t</IsTruncated>`, Namespace, f.Bucket, Escaped(asked), truncated)
	for _, u := range shown {
		fmt.Fprintf(&b, `<Upload><Key>%s</Key><UploadId>%s</UploadId><Initiated>%s</Initiated></Upload>`, Escaped(u.Key), u.ID, stamp(u.Started))
	}
	if truncated && len(shown) > 0 {
		last := shown[len(shown)-1]
		fmt.Fprintf(&b, `<NextKeyMarker>%s</NextKeyMarker><NextUploadIdMarker>%s</NextUploadIdMarker>`, Escaped(last.Key), last.ID)
	}
	if f.Finishing {
		f.uploads = slices.DeleteFunc(f.uploads, func(u *Upload) bool { return slices.Contains(shown, u) })
	}
	b.WriteString(`</ListMultipartUploadsResult>`)
	f.replyList(w, c.operation, b.String())
}

type deleteRequest struct {
	Objects []struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId"`
	} `xml:"Object"`
	Quiet bool `xml:"Quiet"`
}

func (f *S3) deleteObjects(w http.ResponseWriter, c *call) {
	var request deleteRequest
	if err := xml.Unmarshal(c.body, &request); err != nil {
		Error(w, http.StatusBadRequest, "MalformedXML")
		return
	}
	w.Header().Set("X-Amz-Request-Id", DeleteRequestID)
	w.Header().Set("X-Amz-Id-2", DeleteHostID)
	var b strings.Builder
	fmt.Fprintf(&b, `<DeleteResult xmlns="%s">`, Namespace)
	if f.Backwards {
		slices.Reverse(request.Objects)
	}
	for _, object := range request.Objects {
		if code, ok := f.KeyErrors[object.Key]; ok {
			fmt.Fprintf(&b, `<Error><Key>%s</Key><VersionId>%s</VersionId><Code>%s</Code><Message>the fake store answers %s</Message></Error>`, Escaped(object.Key), object.VersionID, code, code)
			continue
		}
		if !request.Quiet {
			fmt.Fprintf(&b, `<Deleted><Key>%s</Key></Deleted>`, Escaped(object.Key))
		}
		if f.Sticky[object.Key] {
			continue
		}
		switch {
		case object.VersionID != "":
			f.entries = slices.DeleteFunc(f.entries, func(e *Entry) bool { return e.Key == object.Key && e.VersionID == object.VersionID })
		case f.Versioning == "":
			f.entries = slices.DeleteFunc(f.entries, func(e *Entry) bool { return e.Key == object.Key })
		default:
			f.add(&Entry{Key: object.Key, Marker: true})
		}
	}
	b.WriteString(`</DeleteResult>`)
	reply(w, b.String())
}

func (f *S3) getObject(w http.ResponseWriter, c *call) {
	e := f.latest(c.key)
	if e == nil || e.Marker {
		Error(w, http.StatusNotFound, "NoSuchKey")
		return
	}
	w.Header().Set("Content-Type", "binary/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(e.Body)))
	w.Header().Set("Last-Modified", e.Modified.UTC().Format(http.TimeFormat))
	_, _ = w.Write(e.Body)
}

func (f *S3) uploadPart(w http.ResponseWriter, c *call) {
	number, err := strconv.Atoi(c.query.Get("partNumber"))
	if err != nil || number < 1 || number > 10000 {
		Error(w, http.StatusBadRequest, "InvalidArgument")
		return
	}
	body, checksum, err := unframed(c)
	if err != nil {
		Error(w, http.StatusBadRequest, "BadDigest")
		return
	}
	u := c.upload
	if u == nil || u.completed {
		Error(w, http.StatusNotFound, "NoSuchUpload")
		return
	}
	// A part on its way while its upload is ended may succeed, and the upload has to be ended again
	// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).
	if !slices.Contains(f.uploads, u) {
		u.parts = map[int]part{}
		f.uploads = append(f.uploads, u)
	}
	etag := fmt.Sprintf(`"%d-%s"`, number, crc(body))
	u.parts[number] = part{body: body, etag: etag, checksum: checksum}
	w.Header().Set("ETag", etag)
	if checksum != "" {
		w.Header().Set("X-Amz-Checksum-Crc32", checksum)
	}
}

func crc(body []byte) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(body)))
}

// unframed returns a part without the chunks in which a client sends it with a checksum behind it
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html#trailing-checksums).
func unframed(c *call) (body []byte, checksum string, err error) {
	body, checksum = c.body, c.header.Get("X-Amz-Checksum-Crc32")
	if c.header.Get("X-Amz-Trailer") != "" {
		in := bufio.NewReader(bytes.NewReader(c.body))
		body = nil
		for {
			line, err := in.ReadString('\n')
			if err != nil {
				return nil, "", err
			}
			size, err := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
			if err != nil {
				return nil, "", err
			}
			if size == 0 {
				break
			}
			chunk := make([]byte, size+2)
			if _, err := io.ReadFull(in, chunk); err != nil {
				return nil, "", err
			}
			body = append(body, chunk[:size]...)
		}
		line, err := in.ReadString('\n')
		if err != nil {
			return nil, "", err
		}
		_, value, _ := strings.Cut(line, ":")
		checksum = strings.TrimSpace(value)
	}
	if checksum != "" && checksum != crc(body) {
		return nil, "", errors.New("another checksum")
	}
	return body, checksum, nil
}

type completeRequest struct {
	Parts []struct {
		Number   int    `xml:"PartNumber"`
		ETag     string `xml:"ETag"`
		Checksum string `xml:"ChecksumCRC32"`
	} `xml:"Part"`
}

// complete refuses what S3 refuses, so that no object is less than what was put
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html).
func (f *S3) complete(w http.ResponseWriter, c *call) {
	u := c.upload
	if u == nil || u.completed {
		Error(w, http.StatusNotFound, "NoSuchUpload")
		return
	}
	var request completeRequest
	if err := xml.Unmarshal(c.body, &request); err != nil || len(request.Parts) == 0 {
		Error(w, http.StatusBadRequest, "MalformedXML")
		return
	}
	for i, named := range request.Parts[1:] {
		if named.Number <= request.Parts[i].Number {
			Error(w, http.StatusBadRequest, "InvalidPartOrder")
			return
		}
	}
	body := []byte{}
	for i, named := range request.Parts {
		p, ok := u.parts[named.Number]
		switch {
		case !ok || p.etag != named.ETag:
			Error(w, http.StatusBadRequest, "InvalidPart")
			return
		case i < len(request.Parts)-1 && len(p.body) < smallestPart:
			Error(w, http.StatusBadRequest, "EntityTooSmall")
			return
		case u.algorithm != "" && named.Checksum != p.checksum:
			Error(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		body = append(body, p.body...)
	}
	u.completed = true
	f.uploads = slices.DeleteFunc(f.uploads, func(other *Upload) bool { return other == u })
	f.add(&Entry{Key: c.key, Body: body})
	reply(w, `<CompleteMultipartUploadResult xmlns="`+Namespace+`"><Bucket>`+f.Bucket+`</Bucket><Key>`+Escaped(c.key)+`</Key><ETag>"`+crc(body)+`"</ETag></CompleteMultipartUploadResult>`)
}

func (f *S3) abort(w http.ResponseWriter, c *call) {
	u := c.upload
	if u == nil || !slices.Contains(f.uploads, u) {
		Error(w, http.StatusNotFound, "NoSuchUpload")
		return
	}
	f.uploads = slices.DeleteFunc(f.uploads, func(other *Upload) bool { return other == u })
	w.WriteHeader(http.StatusNoContent)
}
