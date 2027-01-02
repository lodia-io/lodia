// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package agent saves the etcd of the member beside it, while that member leads, and downloads a save.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
)

const (
	ExitUsage = 64
	ExitFault = 70
)

type Config struct {
	// Member is the https URL at which the agent's own member serves its clients.
	Member string
	Files  Files
	// Page is the address that the agent listens on.
	Page string
	// Pod is a UID.
	Pod   string
	Store Store
	// Schedule is a DatastoreClass' cron, in UTC.
	Schedule string
	// Period is zero for no saves by period.
	Period time.Duration
	// Keep is how many scheduled saves the retention leaves, beside the three newest of any cause.
	Keep int
}

type Agent struct {
	cfg    Config
	log    *slog.Logger
	member *member
	plan   plan
	every  time.Duration
	// now only goes on, and wall is the node's clock, which a person can put right at any moment.
	now, wall func() time.Time

	end    context.CancelFunc
	broken atomic.Bool

	mu    sync.Mutex
	state state

	// What follows belongs to the passes alone.

	left []leftover
	// unmade are the saves whose Put failed, by their keys, with the size that makes one a save after all, or nowhere.
	unmade map[string]int64
	// tidied is when the retention went through, for the era that it was in.
	tidied    time.Time
	tidiedEra int
	// late says that the uploads of earlier agents wait to be ended.
	late bool
}

type state struct {
	view     view
	answered bool
	silent   time.Time
	// known is nil until the cluster's directory has been read in this era.
	known *directory
	// last is the last save of the agent's own, and took how long it was under way.
	last     etcdpage.Saved
	took     time.Duration
	saving   *etcdpage.Saving
	failed   struct{ store, save, retention, uploads failure }
	requests []*request
	waits    string
}

type view struct {
	leads           bool
	member, cluster etcdpage.ID
	// era rises with each change of the two, and what was known of the bucket ends with it.
	era int
}

func New(cfg Config, log *slog.Logger) (*Agent, error) {
	at, err := url.Parse(cfg.Member)
	if err != nil || at.Scheme != "https" || at.Hostname() == "" || at.Port() == "" || at.Path != "" {
		return nil, fmt.Errorf("--member is to be https://<host>:<port>, and is %q", cfg.Member)
	}
	if _, _, err := net.SplitHostPort(cfg.Page); err != nil {
		return nil, fmt.Errorf("--page: %w", err)
	}
	schedule, err := cron.ParseStandard(cfg.Schedule)
	if err != nil {
		return nil, fmt.Errorf("--schedule: %w", err)
	}
	if cfg.Keep < 0 {
		return nil, fmt.Errorf("--keep: %d is negative", cfg.Keep)
	}
	return &Agent{
		cfg: cfg, log: log, member: &member{host: at.Host, files: cfg.Files},
		plan:  plan{schedule: schedule, shift: shift(cfg.Store.ControlPlane), period: cfg.Period},
		every: time.Second, now: time.Now, wall: func() time.Time { return time.Now().UTC().Round(0) },
		unmade: map[string]int64{},
	}, nil
}

func (a *Agent) Run(told context.Context) int {
	ctx, end := context.WithCancel(told)
	defer end()
	a.end = end
	var crew sync.WaitGroup
	for _, work := range []func(context.Context){a.serve, a.ask, a.work} {
		crew.Go(a.guarded(func() { work(ctx) }))
	}
	crew.Wait()
	a.leave(context.WithoutCancel(told))
	if a.broken.Load() {
		return ExitFault
	}
	return 0
}

// guarded has a panic end the whole program in order, where Go's own way would leave an upload behind.
func (a *Agent) guarded(work func()) func() {
	return func() {
		defer func() {
			if fault := recover(); fault != nil {
				a.log.Error("the agent has a fault of its own", "fault", fmt.Sprint(fault), "stack", string(debug.Stack()))
				a.broken.Store(true)
				a.end()
			}
		}()
		work()
	}
}

func each(ctx context.Context, every time.Duration, do func()) {
	ticks := time.NewTicker(every)
	defer ticks.Stop()
	for ctx.Err() == nil {
		do()
		select {
		case <-ctx.Done():
		case <-ticks.C:
		}
	}
}

func (a *Agent) ask(ctx context.Context) {
	each(ctx, a.every, func() {
		asked := a.wall()
		answer, err := a.member.status(ctx)
		if ctx.Err() != nil {
			return
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		a.state.requests = slices.DeleteFunc(a.state.requests, func(r *request) bool { return !r.open() && a.now().Sub(r.ended) >= askedKept })
		if err != nil {
			if a.state.silent.IsZero() {
				a.state.silent = asked
				a.log.InfoContext(ctx, "the member does not answer", "error", etcdSays(err))
			}
			return
		}
		if !a.state.silent.IsZero() {
			a.state.silent = time.Time{}
			a.log.InfoContext(ctx, "the member answers again")
		}
		a.see(view{
			leads:  answer.GetLeader() == answer.GetHeader().GetMemberId() && !answer.GetIsLearner(),
			member: etcdpage.ID(answer.GetHeader().GetMemberId()), cluster: etcdpage.ID(answer.GetHeader().GetClusterId()),
		})
	})
}

// see forgets the bucket when the leadership or the cluster changes, since others have saved and deleted there meanwhile.
// A request that waits goes with the leadership: who wants the save asks the member that leads.
// The pauses after failures stay, or a leadership that comes and goes would try a broken store each second.
func (a *Agent) see(next view) {
	s := &a.state
	next.era = s.view.era
	if s.answered && next == s.view {
		return
	}
	another := next.cluster != s.view.cluster
	s.requests = slices.DeleteFunc(s.requests, func(r *request) bool { return !r.saving && (another || r.open() && !next.leads) })
	next.era++
	s.view, s.answered, s.known, s.waits = next, true, nil, ""
	a.log.Info("the member answers", "leads", next.leads, "member", next.member, "cluster", next.cluster)
}

func (a *Agent) stands(v view) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return v.leads && a.state.view == v
}

func (a *Agent) work(ctx context.Context) {
	each(ctx, a.every, func() { a.pass(ctx) })
}

func (a *Agent) pass(ctx context.Context) {
	if len(a.left) > 0 {
		a.round(ctx, &a.state.failed.uploads, "uploads", a.sweep)
	}
	a.mu.Lock()
	v := a.state.view
	a.mu.Unlock()
	if !v.leads || !a.read(ctx, v) {
		return
	}
	for _, r := range a.waiting() {
		cause := objectstore.CauseAsked
		if r.scheduled {
			cause = objectstore.CauseScheduled
		}
		a.try(ctx, &a.state.failed.save, "save", func() error { return a.save(ctx, v, cause, r) })
	}
	if cause := a.due(v); cause != "" {
		a.try(ctx, &a.state.failed.save, "save", func() error { return a.save(ctx, v, cause, nil) })
	}
	a.tidy(ctx, v)
}

// read has the directory read once in an era.
func (a *Agent) read(ctx context.Context, v view) bool {
	a.mu.Lock()
	known := a.state.known != nil
	a.mu.Unlock()
	return known || a.round(ctx, &a.state.failed.store, "store", func(ctx context.Context) error { return a.list(ctx, v) })
}

func (a *Agent) due(v view) objectstore.Cause {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view != v || a.state.known == nil {
		return ""
	}
	now := a.wall()
	cause, at := a.plan.next(a.state.known, a.state.took, now)
	if at.IsZero() || at.After(now) {
		// What failed is owed no more: a listing has shown the save, or another one, after all.
		// Its pause still holds, or who asks for a save once more would have it at once.
		if !a.now().Before(a.state.failed.save.until) && !slices.ContainsFunc(a.state.requests, (*request).open) {
			a.state.failed.save = failure{}
		}
		return ""
	}
	return cause
}

// errAside ends a try that neither succeeded nor failed.
var errAside = errors.New("set aside")

func (a *Agent) try(ctx context.Context, f *failure, what string, do func() error) bool {
	a.mu.Lock()
	rests := a.now().Before(f.until)
	a.mu.Unlock()
	if rests {
		return false
	}
	begun := a.now()
	err := do()
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case err == nil:
		*f = failure{}
	case ctx.Err() == nil && !errors.Is(err, errAside):
		if f.words != err.Error() {
			a.log.WarnContext(ctx, "failed", "what", what, "error", err)
		}
		f.say(err.Error(), a.wall())
		f.rest(begun, a.now())
	}
	return err == nil
}

// roundLimit bounds what is asked of the store for no save.
// A store that sends its answer a few bytes at a time would else hold back every save.
const roundLimit = 5 * time.Minute

var errSlow = says("the store was given up: it took longer than five minutes")

func (a *Agent) round(ctx context.Context, f *failure, what string, do func(context.Context) error) bool {
	return a.try(ctx, f, what, func() error {
		return a.within(ctx, roundLimit, errSlow, func(ctx context.Context, _ context.CancelCauseFunc) error { return do(ctx) })
	})
}

// within runs do for no longer than bound by the agent's clock, and the failure of what is given up is the reason for that.
func (a *Agent) within(ctx context.Context, bound time.Duration, late error, do func(context.Context, context.CancelCauseFunc) error) error {
	var beside sync.WaitGroup
	defer beside.Wait()
	ctx, giveUp := context.WithCancelCause(ctx)
	defer giveUp(nil)
	begun := a.now()
	beside.Go(a.guarded(func() {
		each(ctx, watchEvery, func() {
			if a.now().Sub(begun) >= bound {
				giveUp(late)
			}
		})
	}))
	err := do(ctx, giveUp)
	if reason := context.Cause(ctx); err != nil && reason != nil {
		return reason
	}
	return err
}

type failure struct {
	words string
	since time.Time
	count int
	// lost is how long the tries took together, and the next waits as long: a slow store stays slow, and each save costs etcd.
	lost  time.Duration
	until time.Time
}

func (f *failure) say(words string, at time.Time) {
	if f.count == 0 {
		f.since = at
	}
	f.words = words
	f.count++
}

func (f *failure) rest(begun, now time.Time) {
	f.lost = min(f.lost+max(now.Sub(begun), time.Second), time.Hour)
	f.until = now.Add(f.lost)
}

func (f *failure) page() *etcdpage.Failure {
	if f.count == 0 {
		return nil
	}
	return &etcdpage.Failure{Words: f.words, Since: f.since.Truncate(time.Second), Count: f.count}
}

// leave has eight seconds: the store's handle may have taken five to end a save, and the program is to be gone within fifteen.
func (a *Agent) leave(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	// A part that was on its way can bring an upload back behind the first look.
	for range 2 {
		if len(a.left) > 0 {
			_ = a.sweep(ctx)
		}
	}
	left := 0
	for _, l := range a.left {
		if l.stands {
			left++
		}
	}
	a.log.InfoContext(ctx, "the agent ends", "uploadsLeft", left)
}
