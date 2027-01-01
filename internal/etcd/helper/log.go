// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"google.golang.org/protobuf/proto"

	"go.lodia.io/lodia/internal/etcdpage"
)

// readLog returns the cluster that etcd's log in dir names, nil where there is no log, and whether the log holds data of it.
//
// @todo: after a write that failed, memory can still hold a log that the disk does not, until etcd-io/etcd#23144 is mended.
func readLog(dir string) (cluster *etcdpage.ID, data bool, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, false, err
	}
	var files []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".wal") {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	for i, file := range files {
		// etcd begins a new file with a head alone, so the last one can lack what an earlier one has
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/wal.go#L770-L805).
		cluster, data, err = readFile(file, i == len(files)-1)
		if err != nil {
			return nil, false, fmt.Errorf("%s: %w", file, err)
		}
		if data {
			break
		}
	}
	return cluster, data, nil
}

func readFile(file string, last bool) (cluster *etcdpage.ID, data bool, err error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()
	log, record := wal.NewDecoder(fileutil.NewFileReader(f)), &walpb.Record{}
	for {
		err := log.Decode(record)
		// A crash can leave the last record half written, which etcd cuts off.
		torn := last && errors.Is(err, io.ErrUnexpectedEOF)
		switch {
		case (errors.Is(err, io.EOF) || torn) && cluster == nil:
			return nil, false, errors.New("it has no head")
		case errors.Is(err, io.EOF) || torn:
			return cluster, false, nil
		case err != nil:
			return nil, false, err
		}
		switch record.GetType() {
		case wal.CrcType:
			log.UpdateCRC(record.GetCrc())
		case wal.MetadataType:
			var head etcdserverpb.Metadata
			if err := proto.Unmarshal(record.GetData(), &head); err != nil {
				return nil, false, err
			}
			cluster = new(etcdpage.ID(head.GetClusterID()))
		case wal.SnapshotType:
			// The head has one of index 0, and a database that a leader sent has one of its own.
			var database walpb.Snapshot
			if err := proto.Unmarshal(record.GetData(), &database); err != nil {
				return nil, false, err
			}
			if database.GetIndex() > 0 {
				return cluster, true, nil
			}
		case wal.EntryType:
			return cluster, true, nil
		}
	}
}
