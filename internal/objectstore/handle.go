// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// Handle reads, writes and deletes under an object's own prefix, with the credentials that it was made with.
// Each key and directory that its calls take and return is relative to that prefix.
// A call is bounded by its context alone, and given up once it moves no byte for patience.
type Handle struct {
	store *hiding
	// prefix ends in a slash.
	prefix string
}

// Object is an object of a listing, with the store's time of its last change.
type Object struct {
	Key      string
	Size     int64
	Modified time.Time
}

// Upload is one in parts that was begun and neither completed nor ended, with the store's time of its start.
type Upload struct {
	Key     string
	ID      string
	Started time.Time
}

// ErrOutcomeUnknown is of a Put whose last request got no answer that tells, and which took no object back.
// The object may be in the store, or come to be there later: it is whole where a listing shows all that was sent.
var ErrOutcomeUnknown = errors.New("nobody can tell whether the object arrived")

const partSize = 16 << 20

// Open calls no store.
func Open(location Location, credentials Credentials) (*Handle, error) {
	if err := accepted(location, "saves"); err != nil {
		return nil, err
	}
	store, err := open(location, credentials, true)
	if err != nil {
		return nil, err
	}
	return &Handle{store: store, prefix: location.Prefix + "/"}, nil
}

// full is a key in the bucket, for one that stays under the handle's prefix.
func (h *Handle) full(key string) (string, error) {
	full := h.prefix + key
	if !CleanPrefix(full) {
		return "", &Refused{Code: "NotACleanKey", Message: fmt.Sprintf("%q is not a clean path under an object's prefix", key)}
	}
	return full, nil
}

// Put puts what r gives until io.EOF, in parts of 16 MiB held in memory.
// It returns nil only once the store has the whole object, else leaves nothing or says what.
// Untold stay an upload whose beginning got no answer, and an unanswered part that Google took for the whole.
// A late part can bring back an ended upload: list them again
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).
// It closes an io.Closer once it reads no more. A read that blocks holds it past ctx.
func (h *Handle) Put(ctx context.Context, key string, r io.Reader) error {
	from := &source{Reader: r, key: key}
	defer from.letGo()
	full, err := h.full(key)
	if err != nil {
		return err
	}
	return h.store.put(ctx, full, from)
}

// Get returns an object's bytes and how many they are.
// A body that ends early fails its reader, and never ends with io.EOF.
func (h *Handle) Get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	full, err := h.full(key)
	if err != nil {
		return nil, 0, err
	}
	body, length, err := h.store.get(ctx, full)
	if err != nil {
		return nil, 0, err
	}
	if length < 0 {
		_ = body.Close()
		return nil, 0, fmt.Errorf("get %s: the store does not say how long it is", key)
	}
	return body, length, nil
}

// List returns every object under a directory.
func (h *Handle) List(ctx context.Context, directory string) ([]Object, error) {
	prefix, err := h.full(directory)
	if err != nil {
		return nil, err
	}
	prefix += "/"
	var all []Object
	err = toItsEnd(prefix, func(from marker) (position, error) {
		objects, at, err := h.store.objects(ctx, prefix, from)
		if err != nil {
			return at, err
		}
		for _, object := range objects {
			if object.Size < 0 || object.Modified.IsZero() {
				return at, without(h.store.values, incomplete(prefix, fmt.Sprintf("names no size or no time of %q", object.Key)))
			}
			object.Key = strings.TrimPrefix(object.Key, h.prefix)
			all = append(all, object)
		}
		return at, nil
	})
	if err != nil {
		return nil, err
	}
	return all, nil
}

// Unfinished returns every upload under a directory that is neither completed nor ended.
// MinIO lists the uploads of one whole key alone, so that a directory there shows none, and removes each itself a day after its start
// (https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/erasure-multipart.go#L254-L260).
func (h *Handle) Unfinished(ctx context.Context, directory string) ([]Upload, error) {
	prefix, err := h.full(directory)
	if err != nil {
		return nil, err
	}
	prefix += "/"
	var all []Upload
	err = toItsEnd(prefix, func(from marker) (position, error) {
		uploads, at, err := h.store.uploads(ctx, prefix, from)
		if err != nil {
			return at, err
		}
		for _, upload := range uploads {
			if upload.Started.IsZero() {
				// Without a time it would look old to whoever ends the old ones.
				return at, without(h.store.values, incomplete(prefix, fmt.Sprintf("names no time of an upload of %q", upload.Key)))
			}
			upload.Key = strings.TrimPrefix(upload.Key, h.prefix)
			all = append(all, upload)
		}
		return at, nil
	})
	if err != nil {
		return nil, err
	}
	return all, nil
}

// End ends an upload, also one that the store does not know any more.
func (h *Handle) End(ctx context.Context, upload Upload) error {
	full, err := h.full(upload.Key)
	if err != nil {
		return err
	}
	if upload.ID == "" {
		// A client would send it, and a store may take a DELETE without an ID for the object's.
		return &Refused{Code: "NoUploadID", Message: fmt.Sprintf("the upload of %q has no ID", upload.Key)}
	}
	return h.store.end(ctx, full, upload.ID)
}

// DeleteSave deletes one save, with every version and delete marker of it.
func (h *Handle) DeleteSave(ctx context.Context, save Save) error {
	key := save.Key()
	if _, err := ParseSave(key); err != nil {
		return &Refused{Code: "NotASave", Message: err.Error()}
	}
	key = h.prefix + key
	versioned, err := h.store.keepsVersions(ctx)
	if err != nil {
		return err
	}
	objects := []version{{key: key}}
	if versioned {
		objects = nil
		err := toItsEnd(key, func(from marker) (position, error) {
			versions, at, err := h.store.versions(ctx, key, from)
			if err != nil {
				return at, err
			}
			for _, v := range versions {
				// The key is the prefix of the listing, and another key may begin with it.
				if v.key == key {
					objects = append(objects, v)
				}
			}
			return at, nil
		})
		if err != nil {
			return err
		}
	}
	_, err = h.store.remove(ctx, objects)
	return err
}
