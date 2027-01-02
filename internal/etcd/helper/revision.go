// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime/debug"

	"go.etcd.io/bbolt"
)

type database struct {
	Revision int64 `json:"revision"`
}

// Revision prints the revision of the last key that the database in file has.
// A broken page can end whoever reads it, so the helper runs it as a program of its own.
func Revision(to io.Writer, file string) (err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if broken := recover(); broken != nil {
			err = fmt.Errorf("%s: %v", file, broken)
		}
	}()
	db, err := bbolt.Open(file, 0, &bbolt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	defer func() { _ = db.Close() }()
	var found database
	err = db.View(func(tx *bbolt.Tx) error {
		// https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/schema/bucket.go#L24-L26
		keys, meta := tx.Bucket([]byte("key")), tx.Bucket([]byte("meta"))
		if keys == nil || meta == nil {
			return errors.New("it is no database of etcd's")
		}
		// A key is a revision, whose first eight bytes order all keys
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/mvcc/revision.go#L83-L96).
		last, _ := keys.Cursor().Last()
		if len(last) < 8 {
			return errors.New("it holds no key")
		}
		found.Revision = int64(binary.BigEndian.Uint64(last))
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	return json.NewEncoder(to).Encode(found)
}
