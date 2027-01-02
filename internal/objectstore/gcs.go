// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/googleapis/gax-go/v2"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"golang.org/x/oauth2/jwt"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	storage "google.golang.org/api/storage/v1"
)

// accountKey is where etcd-backup-restore has its users put the file of a service account
// (https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/example/storage-provider-secrets/02-gcs-secret.yaml).
const accountKey = "serviceaccount.json"

// account is what Lodia itself reads of the file.
type account struct {
	Type         string `json:"type"`
	PrivateKeyID string `json:"private_key_id"`
	PrivateKey   string `json:"private_key"`
	ClientEmail  string `json:"client_email"`
	ClientID     string `json:"client_id"`
}

// otherAccounts are the types of a credentials file that lead to a file, the environment or a metadata server, or to a person's own account
// (https://github.com/golang/oauth2/blob/v0.38.0/google/google.go#L99-L107).
var otherAccounts = []string{"authorized_user", "external_account", "external_account_authorized_user", "impersonated_service_account", "gdch_service_account"}

// gcsStore is a bucket of Google Cloud Storage.
type gcsStore struct {
	service *storage.ObjectsService
	bucket  string
	account *jwt.Config
	client  interface {
		Do(request *http.Request) (*http.Response, error)
	}

	mu    sync.Mutex
	token *oauth2.Token
}

func openGCS(location Location, credentials Credentials, watched bool) (backend, []string, error) {
	unusable := func(format string, a ...any) error {
		return &Refused{Code: "CredentialsUnusable", Message: fmt.Sprintf(format, a...)}
	}
	if _, ok := credentials[accountKey]; !ok {
		return nil, nil, unusable("the credentials have no %s", accountKey)
	}
	var read account
	if err := readJSON(credentials, accountKey, &read); err != nil {
		return nil, nil, unusable("%s", err)
	}
	switch {
	case slices.Contains(otherAccounts, read.Type):
		return nil, nil, unusable("%s is of the type %s, and Lodia takes a service_account alone", accountKey, read.Type)
	case read.Type != "service_account":
		return nil, nil, unusable("the type in %s is not service_account", accountKey)
	case read.ClientEmail == "" || read.PrivateKey == "":
		return nil, nil, unusable("%s has no client_email or no private_key", accountKey)
	}
	config, err := google.JWTConfigFromJSON(credentials[accountKey], storage.DevstorageReadWriteScope)
	if err != nil {
		return nil, nil, unusable("%s cannot be read as the file of a service account", accountKey)
	}
	// Else the library fails before its request, as it does with a private_key that it cannot read.
	if at, err := url.Parse(config.TokenURL); err != nil || at.Host == "" || at.Scheme != "https" && at.Scheme != "http" {
		return nil, nil, unusable("the token_uri of %s is not the address of a token server, such as https://oauth2.googleapis.com/token", accountKey)
	}
	endpoint, err := gcsEndpoint(location.Endpoint)
	if err != nil {
		return nil, nil, err
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	// A body that the transport inflates has no length.
	transport.DisableCompression = true
	if bundle, ok := credentials["trustedCaCert"]; ok {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(bundle) {
			return nil, nil, unusable("the key trustedCaCert holds no certificate in PEM")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	}
	// A redirect would carry the token to another host.
	stay := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client := &http.Client{Transport: transport, CheckRedirect: stay}
	g := &gcsStore{bucket: location.Bucket, account: config, client: client}
	if watched {
		g.client = newPatient(client, transport)
	}
	// Google's client keeps away from the identities of the machine where it is given both the HTTP client and the endpoint.
	// By the environment it would log whole requests.
	service, err := storage.NewService(context.Background(),
		option.WithHTTPClient(&http.Client{Transport: g, CheckRedirect: stay}), option.WithEndpoint(endpoint), option.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		return nil, nil, fmt.Errorf("make a client of Google Cloud Storage: %w", err)
	}
	g.service = service.Objects
	return g, []string{read.PrivateKey, read.PrivateKeyID, read.ClientEmail, read.ClientID}, nil
}

// gcsEndpoint takes no path but the API's own: the client sends uploads to /upload/storage/v1/ of the host, whatever the path, and everything else below it.
func gcsEndpoint(given string) (string, error) {
	at, err := url.Parse(cmp.Or(given, "https://storage.googleapis.com/storage/v1/"))
	if err != nil || at.Scheme == "" || at.Host == "" || !slices.Contains([]string{"", "/storage/v1"}, strings.TrimSuffix(at.Path, "/")) {
		return "", &Refused{Code: "EndpointUnusable", Message: fmt.Sprintf("the endpoint %q is not the root of Google's API, such as https://storage.googleapis.com/storage/v1/", given)}
	}
	return at.Scheme + "://" + at.Host + "/storage/v1/", nil
}

// tries is how often a request is sent, as by S3's SDK (https://github.com/aws/aws-sdk-go-v2/blob/v1.51.1/aws/retry/standard.go#L26-L28).
const tries = 3

// RoundTrip sends a request of Google's client with a token, and again where it may have met a passing fault.
// The client's own tries are off: they are for uploads alone, have no end but the context's, and take a stalled request for one to send again
// (https://github.com/googleapis/google-api-go-client/blob/v0.319.0/internal/gensupport/send.go#L140-L227).
func (g *gcsStore) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Body != nil {
		defer func() { _ = request.Body.Close() }()
	}
	pause := gax.Backoff{Initial: time.Second}
	for try := 1; ; try++ {
		response, err := g.try(request)
		if try == tries || !passing(response, err) || gax.Sleep(request.Context(), pause.Pause()) != nil {
			return response, err
		}
		if err == nil {
			_ = response.Body.Close()
		}
	}
}

func passing(response *http.Response, err error) bool {
	if err == nil {
		return unanswered(response.StatusCode)
	}
	_, refused := errors.AsType[*Refused](err)
	_, gaveUp := errors.AsType[*stalled](err)
	return !refused && !gaveUp
}

// unanswered says whether a status leaves open what became of the request
// (https://docs.cloud.google.com/storage/docs/retry-strategy#response).
func unanswered(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

// doubt is the key of an *int in the context of an upload: how many of its requests may have left an object.
type doubt struct{}

func (g *gcsStore) try(request *http.Request) (*http.Response, error) {
	ctx := request.Context()
	token, err := g.bearer(ctx)
	if err != nil {
		return nil, err
	}
	sent := request.Clone(ctx)
	if request.GetBody != nil {
		if sent.Body, err = request.GetBody(); err != nil {
			return nil, err
		}
	}
	token.SetAuthHeader(sent)
	response, err := g.client.Do(sent)
	if part, last := carries(request); part {
		more := err == nil && response.Header.Get("X-Http-Status-Code-Override") == "308"
		switch {
		case !last && (more || err != nil || response.StatusCode >= http.StatusMultipleChoices):
			// A part leaves an object only where it is answered with one.
		case err != nil || response.StatusCode < http.StatusMultipleChoices || unanswered(response.StatusCode):
			*ctx.Value(doubt{}).(*int)++
		}
		if last && more {
			// The client would ask for ever whether the store has the rest, and never send it.
			_ = response.Body.Close()
			return nil, errors.New("the store has less of the object than was sent")
		}
	}
	if failed, ok := errors.AsType[*url.Error](err); ok {
		// The outer client names the request again.
		return nil, failed.Err
	}
	return response, err
}

// carries says whether a request has a part of the object, and whether it is the last with one: it has the whole object, or names its size.
func carries(request *http.Request) (part, last bool) {
	span := request.Header.Get("Content-Range")
	if span == "" {
		whole := request.URL.Query().Get("uploadType") == "multipart"
		return whole, whole
	}
	return true, !strings.HasSuffix(span, "/*")
}

// bearer returns the token that it holds, or asks for another.
func (g *gcsStore) bearer(ctx context.Context) (*oauth2.Token, error) {
	g.mu.Lock()
	held := g.token
	g.mu.Unlock()
	if held.Valid() {
		return held, nil
	}
	// The library takes no context for its request, and keeps of a failure the text alone.
	var failed error
	asked := false
	client := &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		asked = true
		var response *http.Response
		response, failed = g.ask(request.WithContext(ctx))
		return response, failed
	})}
	token, err := g.account.TokenSource(context.WithValue(ctx, oauth2.HTTPClient, client)).Token()
	switch {
	case failed != nil:
		return nil, failed
	case !asked:
		return nil, &Refused{Code: "CredentialsUnusable", Message: "the private_key of " + accountKey + " cannot be read"}
	case err != nil || !token.Valid():
		return nil, errors.New("the token server answered with no token")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.token = token
	return token, nil
}

type roundTrip func(*http.Request) (*http.Response, error)

func (r roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return r(request) }

// ask reads the answer of a token server whole, so that no failure of its body is left to the library.
func (g *gcsStore) ask(request *http.Request) (*http.Response, error) {
	response, err := g.client.Do(request)
	if err != nil {
		return nil, bare(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read the token server's answer: %w", err)
	}
	if response.StatusCode < http.StatusMultipleChoices {
		response.Body = io.NopCloser(bytes.NewReader(body))
		return response, nil
	}
	var said struct {
		Error       string `json:"error"`
		Description string `json:"error_description"`
	}
	if json.Unmarshal(body, &said) != nil || said.Error == "" {
		said.Error, said.Description = strconv.Itoa(response.StatusCode), ""
	}
	message := "the token server answered " + cmp.Or(said.Description, http.StatusText(response.StatusCode), "HTTP status "+strconv.Itoa(response.StatusCode))
	if unanswered(response.StatusCode) {
		return nil, &answered{code: said.Error, message: message, text: said.Error + ": " + message}
	}
	return nil, &Refused{Code: said.Error, Message: message}
}

// put begins a session, whose chunks are no object before its last request, or sends a source of one part whole.
// Google drops a session that is not gone on with after a week
// (https://docs.cloud.google.com/storage/docs/resumable-uploads).
func (g *gcsStore) put(ctx context.Context, key string, r *source) error {
	// Media reads the first part.
	call := g.service.Insert(g.bucket, &storage.Object{Name: key}).Media(r, googleapi.ChunkSize(partSize), googleapi.ContentType("application/octet-stream"))
	if err := r.begun(); err != nil {
		return err
	}
	doubts := 0
	object, err := call.WithRetry(nil, func(error) bool { return false }).Context(context.WithValue(ctx, doubt{}, &doubts)).Do()
	switch {
	case r.failed != nil:
		return r.failed
	case err != nil:
	case !r.ended:
		// The client sends nothing after it, and the store may have taken the part for the whole
		// (https://github.com/googleapis/google-api-go-client/blob/v0.319.0/internal/gensupport/resumable.go#L362-L372).
		err = errors.New("the store answered a part with an object")
	case object == nil || object.Name != key || object.Size != uint64(r.read):
		err = errors.New("the store answered with no object of the name and the size that were sent")
	default:
		return nil
	}
	err = g.failure("objects.insert", err)
	if object != nil && object.Name == key && object.Generation != 0 {
		r.letGo()
		bounded, cancel := takingBack(ctx)
		defer cancel()
		id := strconv.FormatInt(object.Generation, 10)
		_, left := g.remove(bounded, []version{{key: key, id: &id}})
		if left == nil {
			doubts--
		} else {
			err = &unended{error: err, what: fmt.Sprintf("the object %s of %s was not deleted", id, r.key), plain: "the object that it left was not deleted", why: left}
		}
	}
	if doubts > 0 {
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
	}
	return err
}

func (g *gcsStore) get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	response, err := g.service.Get(g.bucket, key).Context(ctx).Download()
	if err != nil {
		return nil, 0, g.failure("objects.get", err)
	}
	return response.Body, response.ContentLength, nil
}

func (g *gcsStore) keepsVersions(context.Context) (bool, error) { return true, nil }

func (g *gcsStore) uploads(context.Context, string, marker) ([]Upload, position, error) {
	return nil, position{}, nil
}

func (g *gcsStore) end(context.Context, string, string) error { return nil }

func (g *gcsStore) objects(ctx context.Context, prefix string, from marker) ([]Object, position, error) {
	page, at, err := g.list(ctx, prefix, from, false)
	objects := make([]Object, 0, len(page))
	for _, o := range page {
		// A time that cannot be read is zero, as one that is not there.
		created, _ := time.Parse(time.RFC3339, o.TimeCreated)
		objects = append(objects, Object{Key: o.Name, Size: int64(o.Size), Modified: created})
	}
	return objects, at, err
}

func (g *gcsStore) versions(ctx context.Context, prefix string, from marker) ([]version, position, error) {
	page, at, err := g.list(ctx, prefix, from, true)
	objects := make([]version, 0, len(page))
	for _, o := range page {
		if o.Generation == 0 {
			// A deletion without one leaves the object in a bucket with versions.
			return nil, position{}, incomplete(prefix, fmt.Sprintf("names no generation of %q", o.Name))
		}
		objects = append(objects, version{key: o.Name, id: new(strconv.FormatInt(o.Generation, 10))})
	}
	return objects, at, err
}

func (g *gcsStore) list(ctx context.Context, prefix string, from marker, versions bool) ([]*storage.Object, position, error) {
	token := from.key
	for {
		call := g.service.List(g.bucket).Prefix(prefix).Context(ctx)
		if versions {
			call.Versions(true)
		}
		if token != "" {
			call.PageToken(token)
		}
		page, err := call.Do()
		_, unread := errors.AsType[*json.SyntaxError](err)
		_, other := errors.AsType[*json.UnmarshalTypeError](err)
		if unread || other || err == nil && (page == nil || page.Kind != "storage#objects") {
			return nil, position{}, &Refused{Code: "ListingNotAsked", Message: fmt.Sprintf("objects.list under %q was not answered with a storage#objects", prefix)}
		}
		if err != nil {
			failed := g.failure("objects.list", err)
			if r, ok := errors.AsType[*Refused](failed); ok {
				r.gone = absent(err)
			}
			return nil, position{}, failed
		}
		if slices.Contains(page.Items, nil) {
			return nil, position{}, incomplete(prefix, "holds an entry that is no object")
		}
		// An empty page may have others behind it
		// (https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list).
		if next := page.NextPageToken; len(page.Items) > 0 || next == "" || next == token {
			keys := make([]string, 0, len(page.Items))
			for _, o := range page.Items {
				keys = append(keys, o.Name)
			}
			at := position{more: next != "", next: marker{key: next}}
			return page.Items, at, checked(prefix, keys, at)
		}
		token = page.NextPageToken
	}
}

func (g *gcsStore) remove(ctx context.Context, objects []version) (int, error) {
	deleted := 0
	var first error
	for _, v := range objects {
		err := g.service.Delete(g.bucket, v.key).Context(ctx).Do(googleapi.QueryParameter("generation", *v.id))
		if err == nil || absent(err) {
			deleted++
			continue
		}
		failed := g.failure("objects.delete", err)
		first = cmp.Or(first, failed)
		// What refused the token, or gave no answer, would fail the next object, too.
		_, said := errors.AsType[*googleapi.Error](err)
		if _, refused := errors.AsType[*Refused](failed); !said || !refused {
			break
		}
	}
	return deleted, first
}

// absent says whether Google says that there is no such object or bucket, and not a server that knows nothing of its API.
func absent(err error) bool {
	said, ok := errors.AsType[*googleapi.Error](err)
	return ok && said.Code == http.StatusNotFound && said.Message != ""
}

// failure leaves out the URL of a request, since a session's stands for its credentials
// (https://docs.cloud.google.com/storage/docs/resumable-uploads#session-uris).
func (g *gcsStore) failure(call string, err error) error {
	if err == nil {
		return nil
	}
	if r, ok := errors.AsType[*Refused](err); ok {
		return r
	}
	if a, ok := errors.AsType[*answered](err); ok {
		return a
	}
	said, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		return fmt.Errorf("%s: %w", call, bare(err))
	}
	if read, ok := errors.AsType[*googleapi.Error](googleapi.CheckResponseWithBody(&http.Response{StatusCode: said.Code}, []byte(said.Body))); ok {
		// A download leaves the body of its error unread.
		said = read
	}
	code, message := strconv.Itoa(said.Code), cmp.Or(said.Message, http.StatusText(said.Code), "HTTP status "+strconv.Itoa(said.Code))
	if len(said.Errors) > 0 && said.Errors[0].Reason != "" {
		code = said.Errors[0].Reason
	}
	// Lodia sends no precondition, so a 412 is a policy's
	// (https://docs.cloud.google.com/storage/docs/json_api/v1/status-codes#412_Precondition_Failed).
	if refusal("", said.Code) || slices.Contains([]int{http.StatusBadRequest, http.StatusNotFound, http.StatusPreconditionFailed}, said.Code) {
		return &Refused{Code: code, Message: message}
	}
	return &answered{code: code, message: message, text: call + " was answered " + code + ": " + message}
}
