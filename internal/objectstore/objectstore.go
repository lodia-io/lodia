// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package objectstore is the one client of an object store, and works under an object's own prefix alone: Delete takes all of it, a Handle what its caller names
// (docs/decisions/one-client-for-a-store.md).
package objectstore

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Location is a prefix in a bucket of a store.
type Location struct {
	// Provider is the store's kind, as a DatastoreClass names it.
	Provider string
	// Endpoint is empty for the provider's own.
	Endpoint string
	Bucket   string
	Prefix   string
}

// Credentials are the data of the store's credentials Secret.
type Credentials map[string][]byte

// Secrets returns the values of a store's credentials that no word may hold, also not in the store's own.
func Secrets(provider string, credentials Credentials) []string {
	store, known := stores[provider]
	if !known {
		return nil
	}
	return store.secrets(credentials)
}

// filled leaves out what is blank and would be found in any words.
func filled(values ...string) []string {
	return slices.DeleteFunc(values, func(value string) bool { return strings.TrimSpace(value) == "" })
}

// Progress is what one call did.
type Progress struct {
	// Empty says that a listing found nothing, old versions and unfinished uploads included, or that the bucket is gone.
	Empty   bool
	Deleted int
}

// Refused is a failure that holds until a person mends the store, its credentials or its policy.
type Refused struct {
	Code    string
	Message string
	// Err has the IDs of the request in its text, which Error leaves out.
	Err error
	// gone says that the bucket is.
	gone bool
}

func (r *Refused) Error() string {
	return r.Code + ": " + r.Message
}

func (r *Refused) Unwrap() error {
	return r.Err
}

// What Quote reads of the SDK's errors, so that a test of a controller, which may not import the SDK, can build one.
type (
	apiError interface {
		error
		ErrorCode() string
		ErrorMessage() string
	}
	responseError interface {
		error
		HTTPStatusCode() int
	}
)

// answered is what a store says of a key or a call, for Quote to read as it does the SDK's errors.
type answered struct {
	code, message, text string
}

func (a *answered) Error() string        { return a.text }
func (a *answered) ErrorCode() string    { return a.code }
func (a *answered) ErrorMessage() string { return a.message }

// Quote is a failed call as a condition quotes it, without what changes from try to try: the IDs of the request, the ports, the current time.
// A request without an answer is quoted without its path and query, which may hold a save's time, an upload's ID and a part's number.
func Quote(err error) string {
	if u, ok := errors.AsType[*unended](err); ok {
		return Quote(u.error) + "; its upload was not ended: " + Quote(u.left)
	}
	if s, ok := errors.AsType[*stalled](err); ok {
		return s.said
	}
	if api, ok := errors.AsType[apiError](err); ok {
		return api.ErrorCode() + ": " + api.ErrorMessage()
	}
	if invalid, ok := errors.AsType[x509.CertificateInvalidError](err); ok && invalid.Reason == x509.Expired && invalid.Cert != nil {
		return "x509: certificate has expired or is not yet valid: valid from " + invalid.Cert.NotBefore.UTC().Format(time.RFC3339) + " to " + invalid.Cert.NotAfter.UTC().Format(time.RFC3339)
	}
	response, called := errors.AsType[responseError](err)
	if called && response.HTTPStatusCode() >= http.StatusMultipleChoices {
		return "HTTP status " + strconv.Itoa(response.HTTPStatusCode())
	}
	if op, ok := errors.AsType[*net.OpError](err); ok {
		bare := *op
		bare.Source, bare.Addr = nil, nil
		// A lookup without an answer holds the port that asked, as text.
		if lookup, ok := errors.AsType[*net.DNSError](bare.Err); ok && lookup.Temporary() {
			unanswered := *lookup
			unanswered.Err = "temporary failure in name resolution"
			bare.Err = &unanswered
		}
		return bare.Error()
	}
	if !called {
		return err.Error()
	}
	if cause := errors.Unwrap(response); response.HTTPStatusCode() != 0 && cause != nil {
		return cause.Error()
	}
	return bare(err).Error()
}

// bare leaves of the URL of a request that got no answer the host alone.
func bare(err error) error {
	request, ok := errors.AsType[*url.Error](err)
	if !ok {
		return err
	}
	host := ""
	if sent, err := url.Parse(request.URL); err == nil {
		host = sent.Scheme + "://" + sent.Host
	}
	return &url.Error{Op: request.Op, URL: host, Err: request.Err}
}

// stalled is a call that was given up, since the store did too little for too long.
type stalled struct {
	said  string
	cause error
}

func (s *stalled) Error() string {
	return s.said + ": " + s.cause.Error()
}

func (s *stalled) Unwrap() error {
	return s.cause
}

// RetryableError keeps the SDK from sending the request again.
func (*stalled) RetryableError() bool {
	return false
}

var ErrBusy = errors.New("every store call slot is taken")

// budget leaves the pass time to report what a call did.
var budget = 30 * time.Second

// Store deletes prefixes, a fixed number at once in the process.
// A call that finds no slot does not wait, so that a store that hangs cannot take every worker.
type Store struct {
	slots chan struct{}
}

func New(calls int) *Store {
	return &Store{slots: make(chan struct{}, calls)}
}

func (s *Store) Delete(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	select {
	case s.slots <- struct{}{}:
	default:
		return Progress{}, ErrBusy
	}
	defer func() { <-s.slots }()
	return Delete(ctx, location, credentials)
}

var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// control is what the class's CEL rule refuses in a prefix, too.
var control = regexp.MustCompile(`[\p{Cc}\x{FFFE}\x{FFFF}]`)

// CleanPrefix says whether a listing under prefix shows what the sidecar wrote there, so that an empty one is the truth.
// The sidecar writes under path.Join(prefix, "v2"), so a prefix in another spelling lists nothing.
// A store may drop a leading slash from a key and not from a listing. S3 takes no key whose first segment is "..".
// Under a control character, U+FFFE or U+FFFF a listing can fail for good: rustfs answers 500, or XML that nobody can read.
func CleanPrefix(prefix string) bool {
	first, _, _ := strings.Cut(prefix, "/")
	return path.Clean(prefix) == prefix && !strings.HasPrefix(prefix, "/") && first != ".." && !control.MatchString(prefix)
}

// OwnPrefix returns the two UIDs of a prefix that ends in <namespace UID>/controlplanes/<UID> or <namespace UID>/backups/<UID>.
func OwnPrefix(prefix string) (namespace, object string, ok bool) {
	segments := strings.Split(prefix, "/")
	if len(segments) < 3 || !CleanPrefix(prefix) {
		return "", "", false
	}
	namespace, kind, object := segments[len(segments)-3], segments[len(segments)-2], segments[len(segments)-1]
	if kind != "controlplanes" && kind != "backups" || !uuid.MatchString(namespace) || !uuid.MatchString(object) {
		return "", "", false
	}
	return namespace, object, true
}

// accepted refuses a location in which Lodia does nothing, by the word for what it would do.
func accepted(location Location, does string) error {
	if _, _, ok := OwnPrefix(location.Prefix); !ok {
		return &Refused{Code: "NotAnObjectsPrefix", Message: fmt.Sprintf("prefix %q is not <path>/<namespace UID>/controlplanes/<UID> or <path>/<namespace UID>/backups/<UID>", location.Prefix)}
	}
	if _, known := stores[location.Provider]; !known {
		return &Refused{Code: "ProviderUnsupported", Message: fmt.Sprintf("Lodia %s on S3, on stores that speak its API and on Google Cloud Storage, not on %q", does, location.Provider)}
	}
	return nil
}

// Delete deletes what lies under location.Prefix, as far as one call's budget goes.
func Delete(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	if err := accepted(location, "deletes"); err != nil {
		return Progress{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	store, err := stores[location.Provider].open(location, credentials, false)
	if err != nil {
		return Progress{}, err
	}
	prefix := location.Prefix + "/"
	versioned, err := store.keepsVersions(ctx)
	if err != nil {
		return done(ctx, Progress{}, err)
	}
	var progress Progress
	for {
		// The first page alone: the next round lists from the start again, so that a call deletes what it has time for.
		objects, err := firstPage(ctx, store, prefix, versioned)
		if err != nil {
			return done(ctx, progress, err)
		}
		deleted, err := store.remove(ctx, objects)
		progress.Deleted += deleted
		if err != nil {
			return done(ctx, progress, err)
		}
		uploads, _, err := store.uploads(ctx, prefix, marker{})
		if err != nil {
			return done(ctx, progress, err)
		}
		for _, upload := range uploads {
			if err := store.end(ctx, upload.Key, upload.ID); err != nil {
				return done(ctx, progress, err)
			}
			progress.Deleted++
		}
		if len(objects) == 0 && len(uploads) == 0 {
			progress.Empty = true
			return progress, nil
		}
		select {
		case <-ctx.Done():
			return progress, nil
		default:
		}
	}
}

func firstPage(ctx context.Context, store backend, prefix string, versioned bool) ([]version, error) {
	if versioned {
		objects, _, err := store.versions(ctx, prefix, marker{})
		return objects, err
	}
	page, _, err := store.objects(ctx, prefix, marker{})
	var objects []version
	for _, object := range page {
		objects = append(objects, version{key: object.Key})
	}
	return objects, err
}

// done is what a deletion returns once a request failed.
func done(ctx context.Context, progress Progress, err error) (Progress, error) {
	select {
	case <-ctx.Done():
		if errors.Is(err, context.DeadlineExceeded) {
			// A store that never answers would read as a deletion in progress.
			if progress.Deleted == 0 {
				return progress, &stalled{said: "the store deleted nothing within " + budget.String(), cause: err}
			}
			return progress, nil
		}
	default:
	}
	// As Gardener's providers take it (gardener-extension-provider-aws@v1.76.2 pkg/aws/client/client.go#L354-L366).
	if r, ok := errors.AsType[*Refused](err); ok && r.gone {
		return Progress{Empty: true, Deleted: progress.Deleted}, nil
	}
	return progress, err
}
