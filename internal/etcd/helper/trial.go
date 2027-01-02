// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	// trialOf stands between the name of etcd's directory and the word's ID, which has no dot, so it is never the name of the data set aside.
	trialOf = ".trial-"
	// In a trial's directory restored is what becomes etcd's directory, and factsFile lies there once that is on the disk.
	restored  = "restored"
	factsFile = "trial.json"
)

// facts are what a finished trial has found.
type facts struct {
	ID    string         `json:"id"`
	Tried etcdpage.Trial `json:"tried"`
	// Go says that the word's go has been read.
	Go bool `json:"go,omitzero"`
}

func (h *Helper) trial(id string) string { return h.data + trialOf + id }

// readFacts returns nil where a trial is not finished, and there says whether what it restored lies in dir.
func readFacts(dir string) (found *facts, there bool, err error) {
	raw, err := os.ReadFile(filepath.Join(dir, factsFile))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, false, err
	}
	if _, err := os.Lstat(filepath.Join(dir, restored)); err == nil {
		there = true
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, false, err
	}
	var f facts
	if whole := json.Unmarshal(raw, &f) == nil; !whole || f.ID == "" {
		return nil, there, nil
	}
	return &f, there, nil
}

// leftovers finishes, keeps or deletes what trials have left, and gives the page a state where it cannot.
// It returns the finished trial of the pod's word, or that the volume is another now.
func (h *Helper) leftovers(v *volume, page *etcdpage.Page) (tried *facts, again bool) {
	type left struct {
		*facts
		there bool
	}
	found := map[string]left{}
	for _, id := range v.trials {
		f, there, err := readFacts(h.trial(id))
		if err != nil {
			page.State, page.Failed, page.Waits = etcdpage.StateUnreadable, err.Error(), person
			return nil, false
		}
		found[id] = left{f, there}
	}
	_, err := os.Lstat(h.data)
	vacant := errors.Is(err, fs.ErrNotExist)
	for _, id := range v.trials {
		var err error
		switch l := found[id]; {
		case l.facts != nil && l.Go && l.there && vacant:
			err, again = h.place(id), true
		case l.facts != nil && l.Go && !l.there && v.data != nil && v.data.cluster == l.Tried.Cluster:
			err = h.placed(v, id)
		case l.facts != nil && l.there && id == h.seen.id:
			tried, err = l.facts, h.fetchedNoMore(id)
		default:
			err = h.discard(id)
		}
		if err != nil {
			page.State, page.Failed, page.Waits = etcdpage.StateFailed, err.Error(), writable
			return nil, false
		}
		if again {
			return nil, true
		}
	}
	return tried, false
}

// place gives what was tried the name of etcd's directory, at which Go's rename takes no directory, not even an empty one.
func (h *Helper) place(id string) error {
	// The helper that wrote go can have ended before the name of its facts was on the disk.
	if err := flush(h.trial(id)); err != nil {
		return err
	}
	h.log.Info("what was tried becomes etcd's directory", "path", h.trial(id))
	return os.Rename(filepath.Join(h.trial(id), restored), h.data)
}

// placed notes the word of a swap that went through, before the facts go that alone name it then, and its file can have another by now.
func (h *Helper) placed(v *volume, id string) error {
	if err := errors.Join(flush(h.claim()), flush(h.trial(id))); err != nil {
		return err
	}
	h.silent, h.said = 0, etcdpage.Page{}
	if !slices.Contains(v.words, id) {
		v.words = append(v.words, id)
	}
	if err := h.note(v.words); err != nil {
		return err
	}
	return h.discard(id)
}

// discard deletes a trial's directory, the facts first, so that one that a deletion began on is no finished trial.
func (h *Helper) discard(id string) error {
	dir := h.trial(id)
	if err := os.Remove(filepath.Join(dir, factsFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := flush(dir); err != nil {
		return err
	}
	return h.remove("what a trial made is deleted", dir)
}

func (h *Helper) fetchedNoMore(id string) error {
	dir := filepath.Join(h.claim(), etcdpage.FetchDir)
	err := os.Remove(filepath.Join(dir, id+etcdpage.SaveSuffix))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return errors.Join(err, flush(dir))
}
