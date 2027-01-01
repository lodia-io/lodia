// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
)

type Store struct {
	// Class is the location that the DatastoreClass names.
	Class objectstore.Location
	// Namespace and ControlPlane are UIDs.
	Namespace, ControlPlane string
	// Credentials is the directory of the Secret's volume.
	Credentials string
}

// own is put together and not cleaned, so that a prefix in another spelling is refused and not rewritten.
func (s Store) own() objectstore.Location {
	location := s.Class
	location.Prefix = s.Namespace + "/controlplanes/" + s.ControlPlane
	if s.Class.Prefix != "" {
		location.Prefix = s.Class.Prefix + "/" + location.Prefix
	}
	return location
}

// bucket is a handle with the credentials of one generation, and what of them no word may hold.
type bucket struct {
	*objectstore.Handle
	secrets []string
}

type worded struct {
	words string
	cause error
}

func (w *worded) Error() string { return w.words }
func (w *worded) Unwrap() error { return w.cause }

func says(words string) error {
	return &worded{words: words}
}

func (s Store) open() (*bucket, error) {
	files, err := generation(s.Credentials)
	if err != nil {
		return nil, err
	}
	b := &bucket{}
	// What cannot be read is refused below.
	if read, err := objectstore.ParseS3(files); err == nil {
		b.secrets = []string{read.SecretAccessKey, read.AccessKeyID}
	}
	if b.Handle, err = objectstore.Open(s.own(), files); err != nil {
		return nil, b.says(err)
	}
	return b, nil
}

// says puts a failure of the store into words, unless it has its own.
func (b *bucket) says(err error) error {
	if err == nil {
		return nil
	}
	if own, ok := errors.AsType[*worded](err); ok {
		return own
	}
	words := strings.Join(strings.Fields(objectstore.Quote(err)), " ")
	for _, secret := range b.secrets {
		if secret != "" {
			words = strings.ReplaceAll(words, secret, "…")
		}
	}
	return &worded{words: words, cause: err}
}

// saves lists the saves of one cluster, the newest last, with their sizes by their keys.
func (b *bucket) saves(ctx context.Context, cluster etcdpage.ID) ([]objectstore.Save, map[string]int64, error) {
	objects, err := b.List(ctx, saveDirectory(cluster))
	if err != nil {
		return nil, nil, b.says(err)
	}
	saves, sizes := make([]objectstore.Save, 0, len(objects)), make(map[string]int64, len(objects))
	for _, object := range objects {
		if save, err := objectstore.ParseSave(object.Key); err == nil {
			saves = append(saves, save)
			sizes[object.Key] = object.Size
		}
	}
	slices.SortFunc(saves, func(a, b objectstore.Save) int { return strings.Compare(a.Key(), b.Key()) })
	return saves, sizes, nil
}

func saveDirectory(cluster etcdpage.ID) string {
	return "snapshots/" + cluster.String()
}

// generation reads the files of a Secret's volume as one state of the Secret.
// The kubelet puts each state into a directory of its own, points ..data at it and then deletes the one before
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/volume/util/atomic_writer.go#L95-L140).
func generation(volume string) (objectstore.Credentials, error) {
	for range 3 {
		link := filepath.Join(volume, "..data")
		state, err := os.Readlink(link)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return nil, says("the store's credentials cannot be read: " + reason(err))
		}
		files, err := readAll(filepath.Join(volume, state))
		if again, _ := os.Readlink(link); again != state {
			continue
		}
		if err != nil {
			return nil, says("the store's credentials cannot be read: " + reason(err))
		}
		if len(files) == 0 {
			break
		}
		return files, nil
	}
	return nil, says("the Secret with the store's credentials is not in the pod")
}

func readAll(directory string) (objectstore.Credentials, error) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, err
	}
	files := objectstore.Credentials{}
	for _, entry := range entries {
		if files[entry.Name()], err = os.ReadFile(filepath.Join(directory, entry.Name())); err != nil {
			return nil, err
		}
	}
	return files, nil
}

// reason leaves out the path, which differs with each state of the volume.
func reason(err error) string {
	if failed, ok := errors.AsType[*os.PathError](err); ok {
		return failed.Err.Error()
	}
	return err.Error()
}
