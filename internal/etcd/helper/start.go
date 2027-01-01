// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"golang.org/x/sys/unix"

	"go.lodia.io/lodia/internal/etcdpage"
)

// launch is an etcd that is to start, or runs.
type launch struct {
	flags []string
	// words are what the notes have to say once there is data.
	words []string
	// cluster is that of the data, and nil as long as there is none.
	cluster *etcdpage.ID
	noted   bool
}

// seen is what the word's file said when it was last read.
type seen struct {
	id   string
	word *etcdpage.Word
	// wrong says why a word cannot be understood, and word is nil then.
	wrong error
}

func (h *Helper) readWord() error {
	raw, err := os.ReadFile(h.cfg.Word)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	word, wrong := etcdpage.ReadWord(raw)
	h.seen = seen{word: word, wrong: wrong}
	refused, _ := errors.AsType[*etcdpage.WordError](wrong)
	switch {
	case word != nil:
		h.seen.id = word.ID
	case refused != nil:
		h.seen.id = refused.ID
	default:
		return nil
	}
	h.last = h.seen.id
	return nil
}

// judge says whether the word holds on a volume with the data of cluster, or why it does not.
// Neither is so where there is no word, or one that has been obeyed.
// But an obeyed word for an empty volume fails beside data whose own word is in no note: on an emptied volume that one would begin its cluster again.
func (h *Helper) judge(words []string, cluster *etcdpage.ID) (holds bool, failed error) {
	word := h.seen.word
	unnoted := word != nil && word.From == etcdpage.FromEmpty && cluster != nil && !slices.ContainsFunc(words, func(id string) bool {
		return etcdpage.Word{ID: id}.Cluster(h.cfg.ControlPlane, h.peer) == *cluster
	})
	switch {
	case h.seen.id != "" && slices.Contains(words, h.seen.id) && !unnoted:
		return false, nil
	case h.seen.wrong != nil:
		return false, h.seen.wrong
	case word == nil || h.made(cluster):
		return false, nil
	case word.From != etcdpage.FromEmpty:
		return false, fmt.Errorf("this helper does not start from %q", word.From)
	case cluster != nil:
		return false, fmt.Errorf("the volume holds the data of the cluster %s, and the word is for an empty one", cluster)
	}
	return true, nil
}

// made says whether the data is of the cluster that the word starts, which an end before the first note leaves.
func (h *Helper) made(cluster *etcdpage.ID) bool {
	word := h.seen.word
	return cluster != nil && word != nil && *cluster == word.Cluster(h.cfg.ControlPlane, h.peer)
}

// look decides by what lies there now whether etcd starts, and nil is to wait.
func (h *Helper) look() *launch {
	unread := h.readWord()
	v, page := h.volume()
	page.Word = h.last
	if page.State != "" {
		h.say(page)
		return nil
	}
	if unread != nil {
		page = h.current()
		page.Waits = fmt.Sprintf("the word's file, which cannot be read: %v", unread)
		h.say(page)
		return nil
	}
	page.Cluster = v.cluster
	holds, failed := h.judge(v.words, v.cluster)
	switch {
	case failed != nil:
		page.State, page.Failed, page.Waits = etcdpage.StateFailed, failed.Error(), "another word, or none"
	case v.cluster != nil:
		// The notes name the word, and by then its file can have another.
		if h.made(v.cluster) && !slices.Contains(v.words, h.seen.id) {
			v.words = append(v.words, h.seen.id)
		}
		return &launch{flags: []string{"--initial-cluster-state=existing"}, words: v.words, cluster: v.cluster}
	case !holds && h.seen.id != "":
		page.State, page.Waits = etcdpage.StateNoData, "another word, since this one has been obeyed and its cluster's data is not here"
	case !holds:
		page.State, page.Waits = etcdpage.StateNoData, "a word"
	case v.remains && v.lived:
		page.State, page.Failed = etcdpage.StateFailed, h.member()+" is of a cluster that has lived here, and the entries of its log are gone"
		page.Waits = person
	case !h.seen.word.Go:
		page.State, page.Waits = etcdpage.StateTried, "go"
		page.Tried = &etcdpage.Trial{Cluster: h.seen.word.Cluster(h.cfg.ControlPlane, h.peer)}
	default:
		// A start that broke off before its first entry leaves a database, and with it perhaps the head of a log.
		// On that head etcd would wait for ever for a leader
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L494-L502).
		if v.remains {
			h.log.Info("what is no data is deleted", "path", h.member())
			if err := os.RemoveAll(h.member()); err != nil {
				page.State, page.Failed, page.Waits = etcdpage.StateFailed, err.Error(), "the volume to be writable"
				break
			}
		}
		return &launch{words: append(v.words, h.seen.id), flags: []string{
			"--initial-cluster=" + h.name + "=" + h.peer,
			"--initial-cluster-state=new",
			"--initial-cluster-token=" + h.seen.word.Token(h.cfg.ControlPlane),
		}}
	}
	h.say(page)
	return nil
}

const person = "a person who looks at the volume"

type volume struct {
	// words are those of both notes, and lived says that the claim has one.
	words []string
	lived bool
	// cluster is that of the data, and remains says that etcd has left something that is none.
	cluster *etcdpage.ID
	remains bool
}

func (h *Helper) member() string { return filepath.Join(h.data, "member") }

func (h *Helper) claim() string { return filepath.Dir(h.data) }

// volume returns a page with a state where nobody starts whatever the word says.
func (h *Helper) volume() (v volume, page etcdpage.Page) {
	page = etcdpage.Page{State: etcdpage.StateUnreadable, Waits: person}
	unreadable := func(err error) (volume, etcdpage.Page) {
		page.Failed = err.Error()
		return v, page
	}
	files, err := os.ReadDir(h.claim())
	if err != nil {
		return unreadable(err)
	}
	onClaim, err := readNote(h.claim())
	if err != nil {
		return unreadable(err)
	}
	if onClaim != nil && (onClaim.ControlPlane != h.cfg.ControlPlane || onClaim.Member != h.name) {
		page.State = etcdpage.StateForeign
		page.Failed = fmt.Sprintf("the volume is of the member %s of the ControlPlane with the UID %s", onClaim.Member, onClaim.ControlPlane)
		return v, page
	}
	inPod, err := readNote(h.cfg.Own)
	if err != nil {
		return unreadable(err)
	}
	v.lived, v.words = onClaim != nil, []string{}
	for _, n := range []*note{onClaim, inPod} {
		if n == nil {
			continue
		}
		for _, id := range n.Words {
			if !slices.Contains(v.words, id) {
				v.words = append(v.words, id)
			}
		}
	}
	if v.cluster, err = clusterOf(filepath.Join(h.member(), "wal")); err != nil {
		return unreadable(err)
	}
	if v.cluster != nil {
		return v, etcdpage.Page{}
	}
	if _, err := os.Lstat(h.member()); err == nil {
		v.remains = true
	} else if !errors.Is(err, fs.ErrNotExist) {
		return unreadable(err)
	}
	if err := unix.Access(h.claim(), unix.W_OK); err != nil {
		err = fmt.Errorf("%s cannot be written: %w", h.claim(), err)
		if i := slices.IndexFunc(files, func(f fs.DirEntry) bool { return f.Name() != "lost+found" }); i >= 0 {
			return unreadable(fmt.Errorf("%w, and it holds %s", err, files[i].Name()))
		}
		page.State, page.Failed = etcdpage.StateUnwritable, err.Error()
		return v, page
	}
	return v, etcdpage.Page{}
}
