// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sys/unix"

	"go.lodia.io/lodia/internal/etcdpage"
)

// launch is an etcd that is to start, or runs.
type launch struct {
	flags []string
	// words are what the notes have to say once there is data.
	words []string
	// data is nil as long as there is none.
	data  *identity
	noted bool
	// joins is the learner that the word names, where etcd starts as it for the first time.
	joins etcdpage.ID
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

// judge says whether the word holds on a volume with data, or why it does not, and of the word to join only the cluster can say the latter.
// Neither is so where there is no word, or one that has been obeyed.
// But an obeyed word for an empty volume fails beside data whose own word is in no note: on an emptied volume that one would begin its cluster again.
func (h *Helper) judge(words []string, data *identity) (holds bool, failed error) {
	word := h.seen.word
	unnoted := word != nil && word.From == etcdpage.FromEmpty && data != nil && !slices.ContainsFunc(words, func(id string) bool {
		return etcdpage.Word{ID: id}.Cluster(h.cfg.ControlPlane, h.peer) == data.cluster
	})
	switch {
	case h.seen.id != "" && slices.Contains(words, h.seen.id) && !unnoted:
		return false, nil
	case h.seen.wrong != nil:
		return false, h.seen.wrong
	case word == nil || h.made(data):
		return false, nil
	case word.From == etcdpage.FromCluster:
		return true, nil
	case word.From != etcdpage.FromEmpty:
		return false, fmt.Errorf("this helper does not start from %q", word.From)
	case data != nil:
		return false, fmt.Errorf("the volume holds the data of the cluster %s, and the word is for an empty one", data.cluster)
	}
	return true, nil
}

// made says whether the data has come of the word, which an end before the first note leaves.
func (h *Helper) made(data *identity) bool {
	word := h.seen.word
	if data == nil || word == nil {
		return false
	}
	if word.From == etcdpage.FromCluster {
		return data.member.String() == word.Source
	}
	return data.cluster == word.Cluster(h.cfg.ControlPlane, h.peer)
}

const existing = "--initial-cluster-state=existing"

// look decides by what lies there now and by what the other members say whether etcd starts, and nil is to wait.
func (h *Helper) look(ctx context.Context) *launch {
	unread := h.readWord()
	v, page := h.volume()
	page.Word = h.last
	if v.data != nil {
		page.Cluster = &v.data.cluster
	}
	var holds bool
	var failed error
	if unread == nil {
		holds, failed = h.judge(v.words, v.data)
	}
	joins := holds && h.seen.word.From == etcdpage.FromCluster
	switch {
	case page.State != "" && (!v.broken || !joins):
		h.say(page)
		return nil
	case unread != nil:
		page = h.current()
		page.Waits = fmt.Sprintf("the word's file, which cannot be read: %v", unread)
		h.say(page)
		return nil
	case failed != nil:
		page.State, page.Failed, page.Waits = etcdpage.StateFailed, failed.Error(), otherWord
		h.say(page)
		return nil
	}
	if h.made(v.data) && !slices.Contains(v.words, h.seen.id) {
		// The notes name the word, and by then its file can have another.
		v.words = append(v.words, h.seen.id)
	}
	list, none := h.ask(ctx)
	switch {
	case ctx.Err() != nil:
		return nil
	case list != nil:
		return h.listed(list, v, page, joins)
	case v.broken:
	case none && holds && !joins:
		return h.begin(v, page)
	case none && v.data == nil:
		page.State, page.Waits = etcdpage.StateNoData, "a word"
		if joins {
			page.Waits = "an answer of the cluster that the word is to join"
		} else if h.seen.id != "" {
			page.Waits = "another word, since this one has been obeyed and its cluster's data is not here"
		}
	case none && !joins && h.said.State == "":
		return &launch{flags: []string{existing}, words: v.words, data: v.data}
	default:
		page.Waits = "an answer of the other members"
		// Silence takes back nothing that an answer has made of the data here, and a word fails only as long as it lies there.
		last := h.current()
		switch {
		case last.State == etcdpage.StateFailed && holds && last.Word == page.Word:
			page.State, page.Failed = last.State, last.Failed
		case h.said.State != "":
			page.State, page.Failed = h.said.State, h.said.Failed
		case last.State == etcdpage.StateNoData, last.State == etcdpage.StateTried && last.Word == page.Word:
			page.State, page.Tried = last.State, last.Tried
		}
	}
	h.say(page)
	return nil
}

// begin carries out the word that starts a cluster from nothing.
func (h *Helper) begin(v volume, page etcdpage.Page) *launch {
	switch {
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
				page.State, page.Failed, page.Waits = etcdpage.StateFailed, err.Error(), writable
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

// listed decides by the list that the cluster has given, and joins says that the pod has a word to join it that has not been obeyed.
func (h *Helper) listed(list *clientv3.MemberListResponse, v volume, page etcdpage.Page, joins bool) *launch {
	me, cluster := h.at(list.Members), etcdpage.ID(list.Header.GetClusterId())
	id := etcdpage.ID(me.GetID())
	named := joins && me != nil && h.seen.word.Source == id.String()
	neverRan := me.GetIsLearner() && me.GetName() == ""
	ours := v.data != nil && *v.data == identity{member: id, cluster: cluster}
	h.said = etcdpage.Page{}
	switch {
	case ours || v.broken:
	case me == nil:
		h.said = etcdpage.Page{State: etcdpage.StateNotListed, Waits: fmt.Sprintf("the cluster %s to list a member at %s", cluster, h.peer)}
	case neverRan:
		h.said = etcdpage.Page{State: etcdpage.StateNotListed, Waits: fmt.Sprintf("a word to join the cluster %s as the learner %s", cluster, id)}
	default:
		h.said = etcdpage.Page{
			State: etcdpage.StateDataLost, Waits: "a place in the cluster under another ID",
			Failed: fmt.Sprintf("the member %s of the cluster %s has run, and its data is not here", id, cluster),
		}
	}
	switch {
	case named && neverRan:
		if err := errors.Join(h.remove(h.data+aside), h.remove(h.data)); err != nil {
			page.State, page.Failed, page.Waits = etcdpage.StateFailed, err.Error(), writable
			break
		}
		return &launch{words: append(v.words, h.seen.id), joins: id, flags: []string{existing, "--initial-cluster=" + h.initialCluster(list.Members, me)}}
	case v.broken:
	case joins:
		page.State, page.Waits = etcdpage.StateFailed, otherWord
		page.Failed = fmt.Sprintf("the cluster %s lists no member %s at %s", cluster, h.seen.word.Source, h.peer)
		if named {
			page.Failed = h.said.Failed
		}
	case ours:
		return &launch{flags: []string{existing}, words: v.words, data: v.data}
	default:
		if v.data != nil && !neverRan {
			if err := h.setAside(); err != nil {
				h.said = etcdpage.Page{State: etcdpage.StateFailed, Failed: err.Error(), Waits: writable}
			} else {
				page.Cluster = nil
			}
		}
		page.State, page.Failed, page.Waits = h.said.State, h.said.Failed, h.said.Waits
	}
	h.say(page)
	return nil
}

// aside is the end of the name that etcd's directory gets when its data is set aside.
const aside = ".aside"

// setAside keeps one set of former data, the newest.
func (h *Helper) setAside() error {
	if err := h.remove(h.data + aside); err != nil {
		return err
	}
	h.log.Info("data is set aside", "path", h.data+aside)
	if err := os.Rename(h.data, h.data+aside); err != nil {
		return err
	}
	return flush(h.claim())
}

func (h *Helper) remove(dir string) error {
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	h.log.Info("data is deleted", "path", dir)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return flush(h.claim())
}

const (
	person    = "a person who looks at the volume"
	writable  = "the volume to be writable"
	otherWord = "another word, or none"
)

type volume struct {
	// words are those of both notes, and lived says that the claim has one.
	words []string
	lived bool
	// data is whose the log's is, and remains says that etcd has left something that is none.
	data    *identity
	remains bool
	// broken says that data follows the place where the log ends, so that nobody can tell what it holds.
	broken bool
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
	if v.data, err = ownerOf(filepath.Join(h.member(), "wal")); err != nil {
		v.broken = errors.Is(err, errBehind)
		return unreadable(err)
	}
	if v.data != nil {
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
