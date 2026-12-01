// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package objectstore deletes what lies under an object's own prefix in an
// object store, with the credentials the backup-restore sidecar writes there
// with, and is the only package of Lodia's production code that builds a
// store client (docs/decisions/one-client-for-a-store.md). It deletes
// on S3 and S3-compatible stores; another provider is refused.
package objectstore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Location is where the snapshots are: the provider and the endpoint as
// recorded, the bucket, and the prefix whose objects Delete deletes.
type Location = lodiav1alpha1.SnapshotLocation

// Credentials are the data of the store's credentials Secret as the sidecar
// mounts it.
type Credentials map[string][]byte

// Progress is what one call did: Empty once a listing found nothing under
// the prefix, every version, delete marker and incomplete upload included,
// and Deleted, how many objects, versions, markers and uploads it deleted.
type Progress struct {
	Empty   bool
	Deleted int
}

// Refused is a store that refuses the call, or credentials the client cannot
// use: it holds until a person sets the store, its credentials or its policy
// right. Code is the provider's error code, or Lodia's own for credentials it
// refuses before any call.
type Refused struct {
	Code    string
	Message string
}

func (r *Refused) Error() string {
	return r.Code + ": " + r.Message
}

// ErrBusy is a call that found every slot of the Store taken.
var ErrBusy = errors.New("every store call slot is taken")

// budget bounds one call, so that it ends within the reconcile's minute
// with time left to report what it did.
var budget = 30 * time.Second

// Store deletes prefixes, at most a fixed number of calls at once in the
// process: a call takes a slot without waiting, and returns ErrBusy when it
// finds none, so that a hanging store cannot take every worker.
type Store struct {
	slots chan struct{}
}

// New is a Store of calls slots.
func New(calls int) *Store {
	return &Store{slots: make(chan struct{}, calls)}
}

// Delete is the package's Delete within a slot.
func (s *Store) Delete(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	select {
	case s.slots <- struct{}{}:
	default:
		return Progress{}, ErrBusy
	}
	defer func() { <-s.slots }()
	return Delete(ctx, location, credentials)
}

// uuid is a UID the API server gives.
var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// control is a character the class's CEL rule refuses in a prefix: a control
// character, ASCII or not, U+FFFE or U+FFFF.
var control = regexp.MustCompile(`[\p{Cc}\x{FFFE}\x{FFFF}]`)

// CleanPrefix says whether prefix begins with neither a slash nor a ..
// segment, holds no control character, U+FFFE or U+FFFF, and path.Clean
// leaves it as it is.
// The sidecar writes under path.Join(prefix, "v2"), which is that spelling,
// so a listing under any other, with an empty, . or .. segment or a
// trailing slash, would find nothing it wrote. A key that begins with a
// slash reaches the store as a doubled slash in the request path, which a
// store may normalise, keeping the key without its leading slash while it
// lists a prefix as given: a listing under such a prefix would find nothing
// either, and the prefix would be taken for empty while its snapshots stay.
// A clean prefix holds a .. segment only at its start, which climbs above
// the bucket's root: S3 takes such a key for invalid, and a store may
// refuse it in a write and in a listing alike, so nothing is written there
// and a listing under it may be refused for good. An ASCII control
// character is one S3 says needs special handling: a store may refuse it in
// a write, and rustfs answers a listing under it with 500, a failure that
// would be retried for good without naming the way out. U+FFFE and U+FFFF
// are no characters of XML, in which S3 answers a listing: rustfs answers
// one under them with a body the SDK cannot decode, such a failure too. The
// other control characters are the class's rule's as well, since the API
// server refuses an apply that carries most of them.
func CleanPrefix(prefix string) bool {
	first, _, _ := strings.Cut(prefix, "/")
	return path.Clean(prefix) == prefix && !strings.HasPrefix(prefix, "/") && first != ".." && !control.MatchString(prefix)
}

// OwnPrefix says whether prefix is clean and ends in an object's own prefix,
// <namespace UID>/controlplanes/<UID> or <namespace UID>/backups/<UID>, and
// returns the two UIDs.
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

// Delete deletes what lies under location.Prefix + "/" within one call's
// budget and says whether the prefix was found empty. It refuses a prefix
// that is not an object's own, a provider other than S3, a listed key outside
// the prefix, and credentials that would need anything but the Secret: it
// never takes a default credential chain, which would reach the operator's
// own identity.
func Delete(ctx context.Context, location Location, credentials Credentials) (Progress, error) {
	if _, _, ok := OwnPrefix(location.Prefix); !ok {
		return Progress{}, &Refused{Code: "NotAnObjectsPrefix", Message: fmt.Sprintf("prefix %q begins with / or a .. segment, or holds a control character, U+FFFE or U+FFFF, or is not spelled as path.Clean spells it, or does not end in <namespace UID>/controlplanes/<UID> or <namespace UID>/backups/<UID>", location.Prefix)}
	}
	if location.Provider != "S3" {
		return Progress{}, &Refused{Code: "ProviderUnsupported", Message: fmt.Sprintf("Lodia deletes on S3 and S3-compatible stores, not on %s", location.Provider)}
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	return deleteS3(ctx, location, credentials)
}
