// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"
)

// backend is a bucket of one provider. It takes whole keys, and returns a Refused for a failure that no retry would help.
type backend interface {
	// put returns nil only once the store has all that r gives until io.EOF.
	// It returns ErrOutcomeUnknown only where the last request got no answer that tells, and it took no object back.
	put(ctx context.Context, key string, r *source) error
	// get returns a length below zero where the store does not say it.
	get(ctx context.Context, key string) (io.ReadCloser, int64, error)

	// objects, versions and uploads return one page of a listing, once it is checked.
	// On S3 an object whose size is not named has one below zero; Google's client reads that as 0.
	objects(ctx context.Context, prefix string, from marker) ([]Object, position, error)
	versions(ctx context.Context, prefix string, from marker) ([]version, position, error)
	uploads(ctx context.Context, prefix string, from marker) ([]Upload, position, error)

	// keepsVersions says whether the bucket may keep what is deleted without its version.
	keepsVersions(ctx context.Context) (bool, error)
	// remove says how many it deleted, also when it fails.
	remove(ctx context.Context, objects []version) (int, error)
	// end takes an upload that the store does not know for one that has ended.
	end(ctx context.Context, key, id string) error
}

// stores are the providers that a location may name.
// Each makes a client, of which a watched one gives up a request that moves no byte, and says which values of the credentials no word may hold.
var stores = map[string]func(location Location, credentials Credentials, watched bool) (store backend, secrets []string, err error){
	"S3":  openS3,
	"GCS": openGCS,
}

func open(location Location, credentials Credentials, watched bool) (*hiding, error) {
	store, secrets, err := stores[location.Provider](location, credentials, watched)
	if err != nil {
		return nil, err
	}
	return hide(store, secrets), nil
}

// ending is how long a failed put may take to take back what it left, and leaving how long it may go on with that once its context has ended.
var ending, leaving = 30 * time.Second, 5 * time.Second

func takingBack(ctx context.Context) (context.Context, context.CancelFunc) {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), ending)
	soon := leaving
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(soon, cancel) })
	return bounded, func() {
		stop()
		cancel()
	}
}

// unended is a failed put that left something in the store.
type unended struct {
	error
	// what names it by its ID, and plain, for a quote, without, since the ID differs with each try.
	what, plain string
	why         error
}

func (u *unended) Error() string { return fmt.Sprintf("%s; %s: %s", u.error, u.what, u.why) }

func (u *unended) Unwrap() error { return u.error }

// version is an object to delete, or without an ID the one that is current.
type version struct {
	key string
	id  *string
}

// source is what a Put reads, and is closed as soon as it is read no more.
type source struct {
	io.Reader
	// key is the one that the caller gave.
	key    string
	read   int64
	ended  bool
	failed error
}

// Read wraps a failure, so that no client takes it for an end: a reader whose own source broke off may answer io.ErrUnexpectedEOF.
func (s *source) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	s.read += int64(n)
	if err == io.EOF {
		s.ended = true
		s.letGo()
	} else if err != nil {
		s.failed = fmt.Errorf("read what is put to %s: %w", s.key, err)
		err = s.failed
	}
	return n, err
}

// begun is asked once the first part is read and before the first request.
func (s *source) begun() error {
	if s.failed == nil && s.read == 0 {
		return fmt.Errorf("put %s: its reader gave no byte", s.key)
	}
	return s.failed
}

// letGo closes the reader, once.
func (s *source) letGo() {
	if r, ok := s.Reader.(io.Closer); ok {
		_ = r.Close()
	}
	s.Reader = nil
}

// marker is where a page of a listing begins: a token, or a key with the ID of a version or an upload.
type marker struct{ key, id string }

func (m marker) sent() (key, id *string) {
	if m.key != "" {
		key = &m.key
	}
	if m.id != "" {
		id = &m.id
	}
	return key, id
}

// position says whether more pages follow, and from where.
type position struct {
	more bool
	next marker
}

// toItsEnd reads a listing page by page.
// The paginators of S3's SDK (service/s3 v1.119.2) end without an error where a store says that more follow and not from where.
func toItsEnd(prefix string, page func(from marker) (position, error)) error {
	var from marker
	for {
		at, err := page(from)
		if err != nil || !at.more {
			return err
		}
		if at.next == (marker{}) || at.next == from {
			return incomplete(prefix, "says that more follow and not from where")
		}
		from = at.next
	}
}

// checked is for a store or a gateway that ignores the prefix of a listing, and for one that answers with an empty page and says that more follow
// (https://github.com/gaul/s3proxy/issues/329).
func checked(prefix string, keys []string, at position) error {
	if len(keys) == 0 && at.more {
		return incomplete(prefix, "was answered with an empty page that says that more follow")
	}
	for _, key := range keys {
		if !strings.HasPrefix(key, prefix) {
			return &Refused{Code: "KeyOutsideThePrefix", Message: fmt.Sprintf("a listing under %q returned the key %q", prefix, key)}
		}
	}
	return nil
}

func incomplete(prefix, how string) error {
	return &Refused{Code: "ListingIncomplete", Message: fmt.Sprintf("a listing under %q %s", prefix, how)}
}
