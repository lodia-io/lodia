// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
)

const noteFile = "member.json"

// note lies beside etcd's directory and again in the pod's own, and is first written once there is data.
type note struct {
	ControlPlane string `json:"controlPlane"`
	Member       string `json:"member"`
	// Words are the IDs of the words that the clusters here have come of.
	Words []string `json:"words"`
	// Begun stands on the claim from before the helper takes the data there away for a word until a cluster's data is noted again.
	// What is no data is then the helper's own doing, and not what is left of a cluster that has lived here.
	Begun bool `json:"begun,omitzero"`
}

// readNote returns nil where there is none.
func readNote(dir string) (*note, error) {
	file := filepath.Join(dir, noteFile)
	raw, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var n note
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return &n, nil
}

// keep makes the note in dir say what n says, and writes nothing where it does.
func (n note) keep(dir string) error {
	if there, err := readNote(dir); err == nil && there != nil && there.ControlPlane == n.ControlPlane && there.Member == n.Member && there.Begun == n.Begun && slices.Equal(there.Words, n.Words) {
		return nil
	}
	return write(dir, noteFile, n)
}

// write puts what into the file name of dir, which has the whole of it or what it had before, whatever ends the helper or the node.
func write(dir, name string, what any) error {
	raw, err := json.Marshal(what)
	if err != nil {
		return err
	}
	made := filepath.Join(dir, name+".new")
	f, err := os.OpenFile(made, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := os.Rename(made, filepath.Join(dir, name)); err != nil {
		return err
	}
	return flush(dir)
}

// flush puts a file's content, or the names in a directory, on the disk.
func flush(file string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
