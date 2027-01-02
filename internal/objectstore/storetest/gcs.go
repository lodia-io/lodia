// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package storetest

import (
	"bytes"
	"cmp"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// GCS stands before a server of Google Cloud Storage's JSON API: it gives out the tokens and asks for them, and cuts the listings into pages.
// Its operations are Token, Begin, Chunk, Last, Get, List, ListVersions and Delete, where Last is the request after which an object may be there.
type GCS struct {
	front
	Bucket string
	// Page is how many objects a page of a listing holds at most.
	Page int
	// Lifetime is how long a token lives.
	Lifetime time.Duration
	// Replace edits the body of an operation's answer.
	Replace map[string]func(body string) string

	t      testing.TB
	server http.Handler
	tokens map[string]time.Time
}

const (
	accountEmail = "saves-of-a-tenant@a-project.iam.gserviceaccount.com"
	accountKeyID = "5f1d2c3b4a5968778695a4b3c2d1e0f102132435"
	accountID    = "104857600104857600104"
)

var accountKey = sync.OnceValue(func() *rsa.PrivateKey {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return key
})

// NewGCS starts a store in memory that closes with the test, and lets go of every call that it holds then.
func NewGCS(t testing.TB, bucket string) *GCS {
	t.Helper()
	return GCSOn(t, bucket, nil)
}

// GCSOn is NewGCS behind pipes, or behind a socket where there are none.
func GCSOn(t testing.TB, bucket string, p *Pipes) *GCS {
	t.Helper()
	return newGCS(t, bucket, &googleServer{bucket: bucket, sessions: map[string]*session{}}, p)
}

// GCSBefore starts one before a server that runs, with a new bucket of its own there.
func GCSBefore(t testing.TB, server *url.URL, bucket string) *GCS {
	t.Helper()
	f := newGCS(t, bucket, &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(server)
		// The server makes a session's URL of it, whose calls are to come by here.
		r.Out.Host = r.In.Host
	}}, nil)
	f.ask(http.MethodPost, "/storage/v1/b?project=a-project", `{"name":"`+bucket+`"}`)
	return f
}

func newGCS(t testing.TB, bucket string, server http.Handler, p *Pipes) *GCS {
	f := &GCS{Bucket: bucket, Page: 1000, Lifetime: time.Hour, Replace: map[string]func(string) string{}, t: t, server: server, tokens: map[string]time.Time{}}
	f.open(t, p, f, func(w http.ResponseWriter, operation string, status int, code, says string) {
		if operation == "Token" {
			replyJSON(w, status, map[string]string{"error": code, "error_description": cmp.Or(says, "the account "+accountEmail+" gets no token")})
			return
		}
		googleError(w, status, code, cmp.Or(says, accountEmail+" does not have access to the bucket "+bucket+"."))
	})
	return f
}

// Account is the data of a credentials Secret for the store.
func (f *GCS) Account() map[string][]byte {
	key, err := x509.MarshalPKCS8PrivateKey(accountKey())
	if err != nil {
		f.t.Fatal(err)
	}
	file, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "a-project", "client_email": accountEmail, "client_id": accountID, "private_key_id": accountKeyID,
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})), "token_uri": f.URL + "/token",
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return map[string][]byte{"serviceaccount.json": file}
}

// Put puts objects of one byte.
func (f *GCS) Put(keys ...string) {
	for _, key := range keys {
		f.Write(key, []byte("x"))
	}
}

func (f *GCS) Write(key string, body []byte) {
	f.ask(http.MethodPost, "/upload/storage/v1/b/"+f.Bucket+"/o?uploadType=media&name="+url.QueryEscape(key), string(body))
}

// Object is the current version of a key.
func (f *GCS) Object(key string) ([]byte, bool) {
	status, body := f.ask(http.MethodGet, f.object(key)+"?alt=media", "")
	return []byte(body), status == http.StatusOK
}

// Left is every version in the bucket.
func (f *GCS) Left() []string {
	_, body := f.ask(http.MethodGet, "/storage/v1/b/"+f.Bucket+"/o?versions=true", "")
	var page struct {
		Items []struct{ Name, Generation string }
	}
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		f.t.Errorf("the store's listing cannot be read: %v", err)
	}
	var left []string
	for _, o := range page.Items {
		left = append(left, "version "+o.Name+" "+o.Generation)
	}
	return left
}

// KeepVersions has the bucket keep what is replaced or deleted from now on.
func (f *GCS) KeepVersions() {
	f.ask(http.MethodPatch, "/storage/v1/b/"+f.Bucket, `{"versioning":{"enabled":true}}`)
}

// DropCurrent deletes an object as somebody does who names no version.
func (f *GCS) DropCurrent(key string) { f.ask(http.MethodDelete, f.object(key), "") }

// DropBucket deletes the bucket, which has to be empty.
func (f *GCS) DropBucket() { f.ask(http.MethodDelete, "/storage/v1/b/"+f.Bucket, "") }

func (f *GCS) object(key string) string {
	return "/storage/v1/b/" + f.Bucket + "/o/" + url.PathEscape(key)
}

// ask is a call that no fault befalls and that nobody counts.
func (f *GCS) ask(method, target, body string) (int, string) {
	f.t.Helper()
	answer := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(context.Background(), method, target, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	f.server.ServeHTTP(answer, request)
	if answer.Code >= 300 && answer.Code != http.StatusNotFound {
		f.t.Errorf("the server answered %s %s with %d: %s", method, target, answer.Code, answer.Body)
	}
	return answer.Code, answer.Body.String()
}

func (f *GCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	operation, key := googleOperation(r)
	f.serve(w, r, operation, key, func(answer http.ResponseWriter, body []byte) {
		if operation == "Token" {
			f.grant(answer, body)
			return
		}
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		f.mu.Lock()
		until, edit := f.tokens[token], f.Replace[operation]
		f.mu.Unlock()
		if time.Now().After(until) {
			googleError(answer, http.StatusUnauthorized, "authError", "Invalid Credentials")
			return
		}
		passed := r.Clone(context.WithoutCancel(r.Context()))
		passed.Body, passed.ContentLength, passed.TransferEncoding = io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil
		said := httptest.NewRecorder()
		f.server.ServeHTTP(said, passed)
		out := said.Body.Bytes()
		if strings.HasPrefix(operation, "List") && said.Code == http.StatusOK {
			out = f.cut(out, r.URL.Query().Get("pageToken"))
		}
		if edit != nil {
			out = []byte(edit(string(out)))
		}
		maps.Copy(answer.Header(), said.Header())
		answer.Header().Set("Content-Length", strconv.Itoa(len(out)))
		answer.WriteHeader(said.Code)
		_, _ = answer.Write(out)
	})
}

func googleOperation(r *http.Request) (operation, key string) {
	_, key, _ = strings.Cut(r.URL.Path, "/o/")
	query, part := r.URL.Query(), r.Header.Get("Content-Range")
	switch {
	case r.URL.Path == "/token":
		return "Token", ""
	case strings.HasPrefix(r.URL.Path, "/upload/") && query.Get("uploadType") == "resumable" && !query.Has("upload_id"):
		return "Begin", ""
	case strings.HasSuffix(part, "/*"):
		return "Chunk", ""
	case strings.HasPrefix(r.URL.Path, "/upload/"):
		return "Last", ""
	case r.Method == http.MethodDelete:
		return "Delete", key
	case key != "":
		return "Get", key
	case query.Get("versions") == "true":
		return "ListVersions", ""
	}
	return "List", ""
}

// grant gives a token for an assertion that the account signed (https://www.rfc-editor.org/rfc/rfc7523#section-2.1).
func (f *GCS) grant(w http.ResponseWriter, body []byte) {
	form, _ := url.ParseQuery(string(body))
	claims, signature, _ := strings.CutLast(form.Get("assertion"), ".")
	signed, _ := base64.RawURLEncoding.DecodeString(signature)
	digest := sha256.Sum256([]byte(claims))
	if err := rsa.VerifyPKCS1v15(&accountKey().PublicKey, crypto.SHA256, digest[:], signed); err != nil {
		replyJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_grant", "error_description": "Invalid JWT Signature."})
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	token := "token-" + strconv.Itoa(len(f.tokens)+1)
	f.tokens[token] = time.Now().Add(f.Lifetime)
	replyJSON(w, http.StatusOK, map[string]any{"access_token": token, "token_type": "Bearer", "expires_in": int(f.Lifetime.Seconds())})
}

// cut leaves one page of a whole listing.
func (f *GCS) cut(listing []byte, token string) []byte {
	page := map[string]any{}
	if err := json.Unmarshal(listing, &page); err != nil {
		f.t.Errorf("the store's listing cannot be read: %v", err)
	}
	items, _ := page["items"].([]any)
	from, _ := strconv.Atoi(strings.TrimPrefix(token, "from-"))
	items = items[min(from, len(items)):]
	if len(items) > f.Page {
		items = items[:f.Page]
		page["nextPageToken"] = "from-" + strconv.Itoa(from+f.Page)
	}
	page["items"] = items
	if len(items) == 0 {
		delete(page, "items")
	}
	out, err := json.Marshal(page)
	if err != nil {
		f.t.Error(err)
	}
	return out
}

func replyJSON(w http.ResponseWriter, status int, body any) {
	out, err := json.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	w.WriteHeader(status)
	_, _ = w.Write(out)
}

// googleError answers as the JSON API does (https://docs.cloud.google.com/storage/docs/json_api/v1/status-codes).
func googleError(w http.ResponseWriter, status int, reason, message string) {
	replyJSON(w, status, map[string]any{"error": map[string]any{
		"code": status, "message": message, "errors": []map[string]string{{"domain": "global", "reason": reason, "message": message}},
	}})
}

// googleServer is a bucket in memory.
type googleServer struct {
	bucket string

	mu       sync.Mutex
	gone     bool
	versions bool
	objects  []*googleObject
	sessions map[string]*session
	nextID   int
}

type googleObject struct {
	name       string
	generation string
	created    time.Time
	body       []byte
	current    bool
}

// session is an upload in chunks.
type session struct {
	name string
	body []byte
	made *googleObject
}

func (g *googleServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rest, ok := strings.CutPrefix(strings.TrimPrefix(r.URL.Path, "/upload"), "/storage/v1/b/"+g.bucket)
	collection, key, one := strings.Cut(rest, "/o/")
	switch {
	case !ok || !one && collection != "" && collection != "/o":
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "Not Found")
	case g.gone:
		googleError(w, http.StatusNotFound, "notFound", "The specified bucket does not exist.")
	case strings.HasPrefix(r.URL.Path, "/upload"):
		g.upload(w, r)
	case rest == "" && r.Method == http.MethodDelete:
		g.gone = true
		w.WriteHeader(http.StatusNoContent)
	case rest == "":
		g.versions = true
		replyJSON(w, http.StatusOK, map[string]string{"kind": "storage#bucket"})
	case rest == "/o":
		g.list(w, r.URL.Query())
	case r.Method == http.MethodDelete:
		g.remove(w, key, r.URL.Query().Get("generation"))
	default:
		for _, o := range g.objects {
			if o.name == key && o.current {
				_, _ = w.Write(o.body)
				return
			}
		}
		googleError(w, http.StatusNotFound, "notFound", "No such object: "+g.bucket+"/"+key)
	}
}

func (g *googleServer) upload(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	switch {
	case query.Get("uploadType") == "media":
		body, _ := io.ReadAll(r.Body)
		replyJSON(w, http.StatusOK, g.metadata(g.add(query.Get("name"), body)))
	case query.Get("uploadType") == "multipart":
		_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		parts := multipart.NewReader(r.Body, params["boundary"])
		name, err := named(parts.NextPart())
		if err != nil {
			googleError(w, http.StatusBadRequest, "invalid", err.Error())
			return
		}
		media, err := parts.NextPart()
		if err != nil {
			googleError(w, http.StatusBadRequest, "invalid", err.Error())
			return
		}
		body, _ := io.ReadAll(media)
		replyJSON(w, http.StatusOK, g.metadata(g.add(name, body)))
	case !query.Has("upload_id"):
		name, err := named(r.Body, nil)
		if err != nil {
			googleError(w, http.StatusBadRequest, "invalid", err.Error())
			return
		}
		g.nextID++
		id := "session-" + strconv.Itoa(g.nextID)
		g.sessions[id] = &session{name: name}
		w.Header().Set("Location", "http://"+r.Host+r.URL.Path+"?uploadType=resumable&upload_id="+id)
	default:
		g.chunk(w, r, g.sessions[query.Get("upload_id")])
	}
}

func named(r io.Reader, err error) (string, error) {
	if err != nil {
		return "", err
	}
	var metadata struct{ Name string }
	err = json.NewDecoder(r).Decode(&metadata)
	return metadata.Name, err
}

// chunk takes a range of a session's bytes, and passes over what it has of it. A request that names no range is the whole object
// (https://docs.cloud.google.com/storage/docs/performing-resumable-uploads#single-chunk-upload).
func (g *googleServer) chunk(w http.ResponseWriter, r *http.Request, s *session) {
	body, _ := io.ReadAll(r.Body)
	part := cmp.Or(r.Header.Get("Content-Range"), "bytes 0-/"+strconv.Itoa(len(body)))
	span, total, ok := strings.Cut(strings.TrimPrefix(part, "bytes "), "/")
	if s == nil {
		googleError(w, http.StatusNotFound, "notFound", "No such upload")
		return
	}
	if s.made != nil {
		replyJSON(w, http.StatusOK, g.metadata(s.made))
		return
	}
	first := len(s.body)
	if span != "*" {
		_, _ = fmt.Sscanf(span, "%d-", &first)
	}
	if !ok || first > len(s.body) || total == "*" && len(body)%(256<<10) != 0 {
		googleError(w, http.StatusBadRequest, "invalid", "Invalid request. The range is "+span+" and "+strconv.Itoa(len(s.body))+" bytes are here.")
		return
	}
	if has := len(s.body) - first; has < len(body) {
		s.body = append(s.body, body[has:]...)
	}
	if total == strconv.Itoa(len(s.body)) {
		s.made = g.add(s.name, s.body)
		replyJSON(w, http.StatusOK, g.metadata(s.made))
		return
	}
	w.Header().Set("X-Http-Status-Code-Override", "308")
	if len(s.body) > 0 {
		w.Header().Set("Range", "bytes=0-"+strconv.Itoa(len(s.body)-1))
	}
}

func (g *googleServer) add(name string, body []byte) *googleObject {
	g.supersede(name)
	g.nextID++
	o := &googleObject{name: name, generation: strconv.Itoa(1800000000000000 + g.nextID), created: time.Now(), body: body, current: true}
	g.objects = append(g.objects, o)
	return o
}

// supersede says whether there was a current object, which only a bucket with versions keeps.
func (g *googleServer) supersede(name string) bool {
	for i, o := range g.objects {
		if o.name == name && o.current {
			o.current = false
			if !g.versions {
				g.objects = append(g.objects[:i:i], g.objects[i+1:]...)
			}
			return true
		}
	}
	return false
}

func (g *googleServer) remove(w http.ResponseWriter, name, generation string) {
	found := false
	if generation == "" {
		found = g.supersede(name)
	}
	for i, o := range g.objects {
		if o.name == name && o.generation == generation {
			g.objects, found = append(g.objects[:i:i], g.objects[i+1:]...), true
			break
		}
	}
	if !found {
		googleError(w, http.StatusNotFound, "notFound", "No such object: "+g.bucket+"/"+name)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g *googleServer) list(w http.ResponseWriter, query url.Values) {
	var items []map[string]string
	for _, o := range g.objects {
		if strings.HasPrefix(o.name, query.Get("prefix")) && (o.current || query.Get("versions") == "true") {
			items = append(items, g.metadata(o))
		}
	}
	page := map[string]any{"kind": "storage#objects"}
	if len(items) > 0 {
		page["items"] = items
	}
	replyJSON(w, http.StatusOK, page)
}

func (g *googleServer) metadata(o *googleObject) map[string]string {
	return map[string]string{
		"kind": "storage#object", "bucket": g.bucket, "name": o.name, "generation": o.generation,
		"size": strconv.Itoa(len(o.body)), "timeCreated": o.created.UTC().Format(time.RFC3339Nano),
	}
}
