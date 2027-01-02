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
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sys/unix"

	"go.lodia.io/lodia/internal/etcdpage"
)

// launch is an etcd that is to start, or runs, and with a trial that trial alone.
type launch struct {
	trial *etcdpage.Word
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
	defer func() {
		if h.failed.id != h.seen.id {
			h.failed = failure{}
		}
	}()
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
// But an obeyed word for a new cluster fails beside data whose own word is in no note: on an emptied volume that one would begin its cluster again.
func (h *Helper) judge(words []string, data *identity) (holds bool, failed error) {
	word := h.seen.word
	obeyed := h.seen.id != "" && slices.Contains(words, h.seen.id)
	unnoted := word != nil && begins(word.From) && data != nil && !slices.ContainsFunc(words, func(id string) bool {
		return etcdpage.Word{ID: id}.Cluster(h.cfg.ControlPlane, h.peer) == data.cluster
	})
	switch {
	case obeyed && unnoted:
		return false, fmt.Errorf("the word has been obeyed, and the volume holds the data of the cluster %s, whose own word is in no note", data.cluster)
	case obeyed:
		return false, nil
	case h.seen.wrong != nil:
		return false, h.seen.wrong
	case word == nil || h.made(data):
		return false, nil
	case word.From == etcdpage.FromCluster:
		return true, nil
	case !begins(word.From):
		return false, fmt.Errorf("this helper does not start from %q", word.From)
	case data != nil && !h.givesUp(data.cluster):
		gives := "none"
		if word.GiveUp != nil {
			gives = word.GiveUp.String()
		}
		return false, fmt.Errorf("the volume holds the data of the cluster %s, and the word gives up %s", data.cluster, gives)
	}
	return true, nil
}

func begins(from etcdpage.From) bool {
	return from == etcdpage.FromEmpty || from == etcdpage.FromSnapshot
}

func (h *Helper) givesUp(cluster etcdpage.ID) bool {
	word := h.seen.word
	return word != nil && word.GiveUp != nil && *word.GiveUp == cluster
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
	var tried *facts
	if unread == nil && page.State == "" {
		var again bool
		if tried, again = h.leftovers(&v, &page); again {
			return h.look(ctx)
		}
	}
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
	case holds && !joins && v.data != nil:
		return h.begin(v, page, tried)
	}
	if h.made(v.data) && !slices.Contains(v.words, h.seen.id) {
		// The notes name the word, and by then its file can have another.
		v.words = append(v.words, h.seen.id)
	}
	list, none := h.ask(ctx)
	if list != nil && h.givesUp(etcdpage.ID(list.Header.GetClusterId())) {
		// The word is for the time after this cluster, whoever of it still runs.
		list, none = nil, true
	}
	switch {
	case ctx.Err() != nil:
		return nil
	case list != nil:
		return h.listed(list, v, page, joins)
	case v.broken:
	case none && holds && !joins:
		return h.begin(v, page, tried)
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
		case last.State == etcdpage.StateNoData, underWay(last.State) && last.Word == page.Word:
			page.State, page.Tried = last.State, last.Tried
		}
	}
	h.say(page)
	return nil
}

// underWay says whether the word is being carried out, and no etcd runs.
func underWay(state etcdpage.State) bool {
	return state == etcdpage.StateTrying || state == etcdpage.StateTried
}

// begin carries out the word that starts a new cluster, and tried is its finished trial.
func (h *Helper) begin(v volume, page etcdpage.Page, tried *facts) *launch {
	word := h.seen.word
	switch {
	case v.remains && v.lived:
		page.State, page.Failed = etcdpage.StateFailed, h.member()+" is of a cluster that has lived here, and the entries of its log are gone"
		page.Waits = person
	case word.From == etcdpage.FromSnapshot && tried == nil:
		if h.fetched(&page) {
			h.say(page)
			return &launch{trial: word}
		}
	case !word.Go:
		page.State, page.Waits = etcdpage.StateTried, "go"
		page.Tried = &etcdpage.Trial{Cluster: word.Cluster(h.cfg.ControlPlane, h.peer)}
		if tried != nil {
			page.Tried = &tried.Tried
		}
	default:
		l, err := h.goes(v, tried)
		if err == nil {
			return l
		}
		page.State, page.Failed, page.Waits, page.Cluster = etcdpage.StateFailed, err.Error(), writable, h.cluster()
	}
	h.say(page)
	return nil
}

func (h *Helper) goes(v volume, tried *facts) (*launch, error) {
	id := h.seen.word.ID
	if err := h.clear(v); err != nil {
		return nil, err
	}
	if tried != nil {
		// From here on a crash leaves a swap that goes through, whatever the word's file says then.
		tried.Go = true
		if err := write(h.trial(id), factsFile, tried); err != nil {
			return nil, err
		}
	}
	if v.data != nil {
		if err := h.setAside(); err != nil {
			return nil, err
		}
	}
	if tried == nil {
		if err := h.begun(); err != nil {
			return nil, err
		}
		return &launch{words: append(v.words, id), flags: []string{
			"--initial-cluster=" + h.name + "=" + h.peer,
			"--initial-cluster-state=new",
			"--initial-cluster-token=" + h.seen.word.Token(h.cfg.ControlPlane),
		}}, nil
	}
	if err := h.place(id); err != nil {
		return nil, err
	}
	if err := h.placed(&v, id); err != nil {
		return nil, err
	}
	data, err := ownerOf(filepath.Join(h.member(), "wal"))
	if err != nil {
		return nil, err
	}
	return &launch{flags: []string{existing}, words: v.words, data: data}, nil
}

// clear deletes what go takes away, and comes before every write, since a full volume gets no other room.
func (h *Helper) clear(v volume) error {
	if v.data != nil {
		return h.remove(asideGoes, h.data+aside)
	}
	// A start that broke off before its first entry leaves a database, and with it perhaps the head of a log.
	// On that head etcd would wait for ever for a leader
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L494-L502).
	// It is deleted in its place, since what lies aside is former data and stays, and the half of what is no data is none.
	return h.remove("what is no data is deleted", h.data)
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
		// The record comes after the deletion, since a full volume gets no other room.
		err := h.setAside()
		if err == nil {
			err = h.remove(asideGoes, h.data+aside)
		}
		if err == nil {
			err = h.begun()
		}
		if err != nil {
			page.State, page.Failed, page.Waits, page.Cluster = etcdpage.StateFailed, err.Error(), writable, h.cluster()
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
			}
			page.Cluster = h.cluster()
		}
		page.State, page.Failed, page.Waits = h.said.State, h.said.Failed, h.said.Waits
	}
	h.say(page)
	return nil
}

const (
	// aside is the end of the name that etcd's directory gets when its data is set aside.
	aside     = ".aside"
	asideGoes = "data that was set aside is deleted"
)

// setAside keeps one set of former data, the newest.
func (h *Helper) setAside() error {
	if err := h.remove(asideGoes, h.data+aside); err != nil {
		return err
	}
	if _, err := os.Lstat(h.data); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	h.log.Info("data is set aside", "path", h.data+aside)
	if err := os.Rename(h.data, h.data+aside); err != nil {
		return err
	}
	return flush(h.claim())
}

func (h *Helper) remove(says, dir string) error {
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	// A deletion that outlasts a power loss without the rename before it would leave half of the data in its place.
	if err := flush(h.claim()); err != nil {
		return err
	}
	h.log.Info(says, "path", dir)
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
	// words are those of both notes, and lived says that the claim has one without Begun.
	words []string
	lived bool
	// trials are the IDs of the words that have a trial's directory here.
	trials []string
	// data is whose the log's is, and remains says that etcd has left something that is none.
	data    *identity
	remains bool
	// broken says that data follows the place where the log ends, so that nobody can tell what it holds.
	broken bool
}

func (h *Helper) member() string { return filepath.Join(h.data, "member") }

func (h *Helper) claim() string { return filepath.Dir(h.data) }

// cluster is the one whose data lies here after a change of the volume, also one that broke off.
func (h *Helper) cluster() *etcdpage.ID {
	data, _ := ownerOf(filepath.Join(h.member(), "wal"))
	if data == nil {
		return nil
	}
	return &data.cluster
}

// shows says whether a file of the claim is more than what every new volume holds.
// The kubelet makes the directory that the agent's subPath names, also where the helper cannot write
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/kubelet/kubelet_pods.go#L361-L382).
func (h *Helper) shows(f fs.DirEntry) bool {
	if f.Name() != etcdpage.FetchDir {
		return f.Name() != "lost+found"
	}
	saves, err := os.ReadDir(filepath.Join(h.claim(), etcdpage.FetchDir))
	return err != nil || len(saves) > 0
}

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
	for _, f := range files {
		if id, is := strings.CutPrefix(f.Name(), filepath.Base(h.data)+trialOf); is {
			v.trials = append(v.trials, id)
		}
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
	v.lived, v.words = onClaim != nil && !onClaim.Begun, []string{}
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
		if i := slices.IndexFunc(files, h.shows); i >= 0 {
			return unreadable(fmt.Errorf("%w, and it holds %s", err, files[i].Name()))
		}
		page.State, page.Failed = etcdpage.StateUnwritable, err.Error()
		return v, page
	}
	return v, etcdpage.Page{}
}
