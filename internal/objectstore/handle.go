// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// Handle reads, writes and deletes under an object's own prefix, with the credentials that it was made with.
// Each key and directory that its calls take and return is relative to that prefix.
// A call is bounded by its context alone, and given up once it moves no byte for patience.
type Handle struct {
	client *s3.Client
	bucket string
	// prefix ends in a slash.
	prefix string
	// checksum is the algorithm of an upload's parts, and empty unless the credentials ask for one.
	checksum s3types.ChecksumAlgorithm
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

// ErrOutcomeUnknown is of a Put whose last call got no answer: the object may be in the store, or come to be there later.
// A listing says whether it is.
var ErrOutcomeUnknown = errors.New("nobody can tell whether the object arrived")

const partSize = 16 << 20

// ending is how long a failed Put may take to end its upload, and leaving how long it may go on with that once its context has ended.
var ending, leaving = 30 * time.Second, 5 * time.Second

// Open calls no store.
func Open(location Location, credentials Credentials) (*Handle, error) {
	if err := accepted(location, "saves"); err != nil {
		return nil, err
	}
	client, err := s3Client(location, credentials, true)
	if err != nil {
		return nil, err
	}
	h := &Handle{client: client, bucket: location.Bucket, prefix: location.Prefix + "/"}
	if client.Options().RequestChecksumCalculation == aws.RequestChecksumCalculationWhenSupported {
		h.checksum = s3types.ChecksumAlgorithmCrc32
	}
	return h, nil
}

// full is a key in the bucket, for one that stays under the handle's prefix.
func (h *Handle) full(key string) (string, error) {
	full := h.prefix + key
	if !CleanPrefix(full) {
		return "", &Refused{Code: "NotACleanKey", Message: fmt.Sprintf("%q is not a clean path under an object's prefix", key)}
	}
	return full, nil
}

// Put puts what r gives until io.EOF, in parts of 16 MiB, each held in memory to be sent again.
// It returns nil only once the store has the whole object, and else leaves neither an object nor an upload, or says which.
// An upload whose beginning got no answer stays, and a part on its way can bring back an ended one: whoever ends uploads lists them again
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).
// It closes r, where that can be closed, as soon as it reads no more, and before it ends an upload that failed.
// A reader that blocks holds Put past its context: close it.
func (h *Handle) Put(ctx context.Context, key string, r io.Reader) error {
	u := &upload{Handle: h, r: r}
	defer u.letGo()
	full, err := h.full(key)
	if err != nil {
		return err
	}
	u.key, u.buffer = full, make([]byte, partSize)
	if err := u.fill(); err != nil {
		return err
	}
	if u.filled == 0 {
		return fmt.Errorf("put %s: its reader gave no byte", key)
	}
	// Also for a few bytes: only an upload in parts can be listed and ended.
	begun, err := h.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &h.bucket, Key: &full, ChecksumAlgorithm: h.checksum})
	if err != nil {
		return refused(err)
	}
	u.id = aws.ToString(begun.UploadId)
	if u.id == "" {
		// The SDK would send a part without an ID as an object of its own.
		return fmt.Errorf("put %s: the store began an upload without an ID", key)
	}
	err = u.send(ctx)
	if err == nil {
		err = u.complete(ctx)
	}
	if err == nil {
		return nil
	}
	u.letGo()
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), ending)
	defer cancel()
	soon := leaving
	defer context.AfterFunc(ctx, func() { time.AfterFunc(soon, cancel) })()
	if left := endUpload(bounded, h.client, h.bucket, &full, &u.id); left != nil {
		return &unended{error: err, upload: u.id, key: key, left: left}
	}
	return err
}

// unended is a failed Put whose upload stays in the store.
type unended struct {
	error
	upload, key string
	left        error
}

func (u *unended) Error() string {
	return fmt.Sprintf("%s; the upload %s of %s was not ended: %s", u.error, u.upload, u.key, u.left)
}

func (u *unended) Unwrap() error { return u.error }

// upload is a Put on its way.
type upload struct {
	*Handle
	r       io.Reader
	key, id string
	// buffer holds the next part, filled says how far, and ended that r has no more.
	buffer []byte
	filled int
	ended  bool
	parts  []s3types.CompletedPart
}

// letGo closes the reader, once.
func (u *upload) letGo() {
	if r, ok := u.r.(io.Closer); ok {
		_ = r.Close()
	}
	u.r = nil
}

// fill does not use io.ReadFull, whose io.ErrUnexpectedEOF for a last part is also what a reader answers whose source broke off.
func (u *upload) fill() error {
	u.filled = 0
	for u.filled < len(u.buffer) && !u.ended {
		n, err := u.r.Read(u.buffer[u.filled:])
		u.filled += n
		if err != nil && err != io.EOF {
			return fmt.Errorf("read what is put to %s: %w", strings.TrimPrefix(u.key, u.prefix), err)
		}
		if err == io.EOF {
			u.ended = true
			u.letGo()
		}
	}
	return nil
}

func (u *upload) send(ctx context.Context) error {
	for u.filled > 0 {
		number := new(int32(len(u.parts) + 1))
		sent, err := u.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: &u.bucket, Key: &u.key, UploadId: &u.id, PartNumber: number,
			Body: bytes.NewReader(u.buffer[:u.filled]), ChecksumAlgorithm: u.checksum,
		})
		if err != nil {
			return refused(err)
		}
		u.parts = append(u.parts, s3types.CompletedPart{PartNumber: number, ETag: sent.ETag, ChecksumCRC32: sent.ChecksumCRC32})
		if err := u.fill(); err != nil {
			return err
		}
	}
	return nil
}

// complete leaves no doubt only where every try was answered with a refusal: a store that answers nothing, or a 5xx, may still make the object.
func (u *upload) complete(ctx context.Context) error {
	doubt := false
	done, err := u.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: &u.bucket, Key: &u.key, UploadId: &u.id, MultipartUpload: &s3types.CompletedMultipartUpload{Parts: u.parts},
	}, func(options *s3.Options) {
		options.APIOptions = append(options.APIOptions, func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("LeavesDoubt", func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
				out, metadata, err := next.HandleDeserialize(ctx, in)
				response, ok := out.RawResponse.(*smithyhttp.Response)
				doubt = doubt || err != nil || !ok || response.StatusCode < 300 || response.StatusCode >= 500
				return out, metadata, err
			}), middleware.After)
		})
	})
	if err == nil && done.ETag == nil && done.Key == nil {
		// The SDK takes an answer of 200 with any body, or none, for a success.
		err = errors.New("the store answered CompleteMultipartUpload with no object")
	}
	if err != nil && doubt {
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, refused(err))
	}
	return refused(err)
}

// Get returns an object's bytes and how many they are.
// A body that ends early fails its reader, and never ends with io.EOF.
func (h *Handle) Get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	full, err := h.full(key)
	if err != nil {
		return nil, 0, err
	}
	object, err := h.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &h.bucket, Key: &full})
	if err != nil {
		return nil, 0, refused(err)
	}
	if object.ContentLength == nil {
		_ = object.Body.Close()
		return nil, 0, fmt.Errorf("get %s: the store does not say how long it is", key)
	}
	return object.Body, *object.ContentLength, nil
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
		objects, at, err := objectsPage(ctx, h.client, h.bucket, prefix, from)
		if err != nil {
			return at, err
		}
		for _, object := range objects {
			if object.Size == nil || object.LastModified == nil {
				return at, incomplete(prefix, fmt.Sprintf("names no size or no time of %q", *object.Key))
			}
			all = append(all, Object{Key: strings.TrimPrefix(*object.Key, h.prefix), Size: *object.Size, Modified: *object.LastModified})
		}
		return at, nil
	})
	if err != nil {
		return nil, refused(err)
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
		uploads, at, err := uploadsPage(ctx, h.client, h.bucket, prefix, from)
		if err != nil {
			return at, err
		}
		for _, upload := range uploads {
			if aws.ToString(upload.UploadId) == "" || upload.Initiated == nil {
				// Without a time it would look old to whoever ends the old ones.
				return at, incomplete(prefix, fmt.Sprintf("names no ID or no time of an upload of %q", *upload.Key))
			}
			all = append(all, Upload{Key: strings.TrimPrefix(*upload.Key, h.prefix), ID: *upload.UploadId, Started: *upload.Initiated})
		}
		return at, nil
	})
	if err != nil {
		return nil, refused(err)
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
		// The SDK would send it, and a store may take a DELETE without an ID for the object's.
		return &Refused{Code: "NoUploadID", Message: fmt.Sprintf("the upload of %q has no ID", upload.Key)}
	}
	return refused(endUpload(ctx, h.client, h.bucket, &full, &upload.ID))
}

// DeleteSave deletes one save, with every version and delete marker of it.
func (h *Handle) DeleteSave(ctx context.Context, save Save) error {
	key := save.Key()
	if _, err := ParseSave(key); err != nil {
		return &Refused{Code: "NotASave", Message: err.Error()}
	}
	key = h.prefix + key
	versioned, err := keepsVersions(ctx, h.client, h.bucket)
	if err != nil {
		return refused(err)
	}
	objects := []s3types.ObjectIdentifier{{Key: &key}}
	if versioned {
		objects = nil
		err := toItsEnd(key, func(from marker) (position, error) {
			versions, at, err := versionsPage(ctx, h.client, h.bucket, key, from)
			if err != nil {
				return at, err
			}
			for _, version := range versions {
				// The key is the prefix of the listing, and another key may begin with it.
				if *version.Key == key {
					objects = append(objects, version)
				}
			}
			return at, nil
		})
		if err != nil {
			return refused(err)
		}
	}
	_, err = deleteObjects(ctx, h.client, h.bucket, objects)
	return refused(err)
}
