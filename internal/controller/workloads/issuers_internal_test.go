// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const (
	defaultURL = "https://kubernetes.default.svc.cluster.local"
	running    = "v1.0.0+running"
	older      = "v0.9.0+older"
)

var start = time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

func apiServerAt(issuers []string, revision string) *appsv1.Deployment {
	command := []string{apiServer}
	for _, url := range issuers {
		command = append(command, "--"+issuerFlag+"="+url)
	}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: 1, Annotations: map[string]string{lodiav1alpha1.OperatorRevisionAnnotation: revision}},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(2)),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: apiServer, Command: command}}}},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2},
	}
}

type tenant struct {
	t        *testing.T
	status   []lodiav1alpha1.ServiceAccountIssuer
	stored   *appsv1.Deployment
	wanted   string
	jwt      []string
	revision string
	now      time.Time
}

func newTenant(t *testing.T) *tenant {
	s := &tenant{t: t, wanted: sURL, revision: running, now: start}
	s.pass(grantedPass)
	s.rollOut()
	s.pass(grantedPass)
	return s
}

type passKind int

const (
	grantedPass passKind = iota
	heldPass
	refusedPass
	lostStatusPass
)

func (s *tenant) plan(kind passKind) *issuers {
	return planIssuers(issuerInputs{status: s.status, stored: s.stored, wanted: s.wanted, unset: defaultURL, jwt: s.jwt, held: kind == heldPass, revision: s.revision, now: s.now})
}

func (s *tenant) pass(kind passKind) *issuers {
	s.t.Helper()
	p := s.plan(kind)
	left := s.stored
	if kind == grantedPass || kind == lostStatusPass || kind == heldPass && s.stored == nil {
		left = s.write(p.render)
	}
	if kind != lostStatusPass {
		s.status = p.left(left)
	}
	return p
}

func (s *tenant) write(render []string) *appsv1.Deployment {
	d := apiServerAt(render, s.revision)
	switch {
	case s.stored == nil:
		d.Status = appsv1.DeploymentStatus{}
	case slices.Equal(templateIssuers(s.stored), render):
		d.Generation, d.Status = s.stored.Generation, s.stored.Status
	default:
		d.Generation, d.Status = s.stored.Generation+1, s.stored.Status
	}
	s.stored = d
	return d
}

func (s *tenant) rollOut() {
	s.stored.Status = appsv1.DeploymentStatus{ObservedGeneration: s.stored.Generation, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
}

func (s *tenant) later(d time.Duration) { s.now = s.now.Add(d) }

func (s *tenant) template() string { return strings.Join(templateIssuers(s.stored), " ") }

func issuersListed(list []lodiav1alpha1.ServiceAccountIssuer) string {
	var out []string
	for _, e := range list {
		entry := e.URL
		if e.StoppedSigningTime != nil {
			entry += "@" + e.StoppedSigningTime.UTC().Format(time.RFC3339)
		}
		out = append(out, entry)
	}
	return strings.Join(out, " ")
}

func (s *tenant) expect(template, status string) {
	s.t.Helper()
	if got := s.template(); got != template {
		s.t.Errorf("the template accepts %q, want %q", got, template)
	}
	if got := issuersListed(s.status); got != status {
		s.t.Errorf("status lists %q, want %q", got, status)
	}
}

func stampAt(t time.Time) string { return t.UTC().Format(time.RFC3339) }

const (
	sURL = "https://s.example.com"
	wURL = "https://w.example.com"
	xURL = "https://x.example.com"
)

func TestAChangeOfIssuerTakesTwoRolloutsAndStampsTheIssuerItReplaces(t *testing.T) {
	s := newTenant(t)
	s.expect(sURL, sURL)
	s.wanted = wURL
	s.pass(grantedPass)
	s.expect(sURL+" "+wURL, sURL+" "+wURL)
	if len(contract.SteppingIssuers(s.status)) == 0 {
		t.Error("an issuer accepted after the signing one is no step under way")
	}
	s.pass(grantedPass)
	s.expect(sURL+" "+wURL, sURL+" "+wURL)
	s.rollOut()
	s.later(time.Minute)
	s.pass(grantedPass)
	s.expect(wURL+" "+sURL, wURL+" "+sURL)
	if len(contract.SteppingIssuers(s.status)) == 0 {
		t.Error("the issuer step 2 replaces carries a time before the rollout is done")
	}
	s.rollOut()
	s.later(time.Minute)
	s.pass(grantedPass)
	s.expect(wURL+" "+sURL, wURL+" "+sURL+"@"+stampAt(s.now))
	if len(contract.SteppingIssuers(s.status)) > 0 {
		t.Error("a step is under way once every entry after the first is stamped")
	}
}

func TestTheSecondStepWaitsForEveryOlderReplica(t *testing.T) {
	for name, status := range map[string]func(*appsv1.DeploymentStatus, int64){
		"not observed":             func(s *appsv1.DeploymentStatus, g int64) { s.ObservedGeneration = g - 1 },
		"an old replica runs":      func(s *appsv1.DeploymentStatus, _ int64) { s.Replicas = 3 },
		"a replica terminates":     func(s *appsv1.DeploymentStatus, _ int64) { s.TerminatingReplicas = new(int32(1)) },
		"a replica is unavailable": func(s *appsv1.DeploymentStatus, _ int64) { s.AvailableReplicas = 1 },
		"a replica is not updated": func(s *appsv1.DeploymentStatus, _ int64) { s.UpdatedReplicas, s.Replicas = 1, 1 },
	} {
		t.Run(name, func(t *testing.T) {
			s := newTenant(t)
			s.wanted = wURL
			s.pass(grantedPass)
			s.rollOut()
			status(&s.stored.Status, s.stored.Generation)
			s.pass(grantedPass)
			s.expect(sURL+" "+wURL, sURL+" "+wURL)
			s.rollOut()
			s.pass(grantedPass)
			s.expect(wURL+" "+sURL, wURL+" "+sURL)
			s.later(time.Minute)
			status(&s.stored.Status, s.stored.Generation)
			s.pass(grantedPass)
			s.expect(wURL+" "+sURL, wURL+" "+sURL)
		})
	}
}

func TestAChangeDuringEachStepDropsNoIssuer(t *testing.T) {
	t.Run("during the first", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.wanted = xURL
		s.pass(grantedPass)
		s.expect(sURL+" "+xURL+" "+wURL, sURL+" "+xURL+" "+wURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(xURL+" "+sURL+" "+wURL, xURL+" "+sURL+" "+wURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(xURL+" "+sURL+" "+wURL, xURL+" "+sURL+"@"+stampAt(s.now)+" "+wURL+"@"+stampAt(s.now))
	})
	t.Run("during the second", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.rollOut()
		s.pass(grantedPass)
		s.wanted = xURL
		s.pass(grantedPass)
		s.expect(wURL+" "+xURL+" "+sURL, wURL+" "+xURL+" "+sURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(xURL+" "+wURL+" "+sURL, xURL+" "+wURL+" "+sURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(xURL+" "+wURL+" "+sURL, xURL+" "+wURL+"@"+stampAt(s.now)+" "+sURL+"@"+stampAt(s.now))
	})
}

func TestAChangeBackKeepsTheIssuerItBroughtInAsOneThatStopped(t *testing.T) {
	t.Run("during the first step", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.wanted = sURL
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL+"@"+stampAt(s.now))
	})
	t.Run("during the second step", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.rollOut()
		s.pass(grantedPass)
		s.wanted = sURL
		s.pass(grantedPass)
		s.expect(wURL+" "+sURL, wURL+" "+sURL)
		s.rollOut()
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL+"@"+stampAt(s.now))
	})
}

func TestAnIssuerChosenAgainLosesItsTimeAndTakesTheSecondStepAlone(t *testing.T) {
	s := newTenant(t)
	s.wanted = wURL
	s.pass(grantedPass)
	s.rollOut()
	s.pass(grantedPass)
	s.rollOut()
	s.later(time.Hour)
	s.pass(grantedPass)
	stamped := stampAt(s.now)
	s.expect(wURL+" "+sURL, wURL+" "+sURL+"@"+stamped)
	s.later(time.Hour)
	s.wanted = sURL
	p := s.pass(grantedPass)
	if p.list[1].StoppedSigningTime != nil {
		t.Errorf("the issuer chosen again keeps its time %s in the list the pass works from", p.list[1].StoppedSigningTime)
	}
	s.expect(sURL+" "+wURL, sURL+" "+wURL)
	if len(contract.SteppingIssuers(s.status)) == 0 {
		t.Error("Lifecycle sees no step while the issuer chosen again does not sign")
	}
}

func TestALostStatusApplyIsMendedOnTheNextPass(t *testing.T) {
	s := newTenant(t)
	s.wanted = wURL
	s.pass(lostStatusPass)
	s.expect(sURL+" "+wURL, sURL)
	s.pass(grantedPass)
	s.expect(sURL+" "+wURL, sURL+" "+wURL)
	s.rollOut()
	s.pass(lostStatusPass)
	s.expect(wURL+" "+sURL, sURL+" "+wURL)
	s.pass(grantedPass)
	s.expect(wURL+" "+sURL, wURL+" "+sURL)
	s.rollOut()
	s.later(time.Minute)
	s.pass(lostStatusPass)
	s.pass(grantedPass)
	s.expect(wURL+" "+sURL, wURL+" "+sURL+"@"+stampAt(s.now))
}

func TestAPreviousLeadersLateWriteOfAnOlderTemplateIsWrittenAgain(t *testing.T) {
	t.Run("before the first step lands", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		late := apiServerAt([]string{sURL}, running)
		late.Generation, late.Status = s.stored.Generation+1, s.stored.Status
		s.stored = late
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL)
	})
	t.Run("after the second step", func(t *testing.T) {
		s := newTenant(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.rollOut()
		s.pass(grantedPass)
		s.rollOut()
		s.later(time.Minute)
		s.pass(grantedPass)
		s.expect(wURL+" "+sURL, wURL+" "+sURL+"@"+stampAt(s.now))
		late := apiServerAt([]string{sURL, wURL}, running)
		late.Generation, late.Status = s.stored.Generation+1, s.stored.Status
		s.stored = late
		s.later(time.Minute)
		p := s.pass(grantedPass)
		if p.list[0].URL != sURL || p.list[0].StoppedSigningTime != nil {
			t.Errorf("the list starts with %+v, want %s signing again without a time", p.list[0], sURL)
		}
		s.expect(sURL+" "+wURL, sURL+" "+wURL)
		s.rollOut()
		s.pass(grantedPass)
		s.expect(wURL+" "+sURL, wURL+" "+sURL)
	})
}

func TestADeletedDeploymentIsWrittenAgainFromStatus(t *testing.T) {
	for _, c := range []struct {
		name     string
		steps    int
		template string
	}{
		{"during the first step", 1, sURL + " " + wURL},
		{"during the second step", 2, wURL + " " + sURL},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newTenant(t)
			s.wanted = wURL
			s.pass(grantedPass)
			if c.steps == 2 {
				s.rollOut()
				s.pass(grantedPass)
			}
			before := issuersListed(s.status)
			s.stored = nil
			s.pass(grantedPass)
			s.expect(c.template, before)
		})
	}
	t.Run("an entry that may leave stays out", func(t *testing.T) {
		s := newTenant(t)
		s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: new(metav1.NewTime(start.Add(-issuerKept)))})
		s.stored = nil
		s.pass(grantedPass)
		s.expect(sURL, sURL+" "+xURL+"@"+stampAt(start.Add(-issuerKept)))
		s.rollOut()
		s.pass(grantedPass)
		s.expect(sURL, sURL)
	})
}

func TestAHeldPassTakesNoStepPrunesNothingAndStamps(t *testing.T) {
	s := newTenant(t)
	old := lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: new(metav1.NewTime(start.Add(-issuerKept - time.Hour)))}
	s.status = append(s.status, old)
	s.stored = apiServerAt([]string{sURL, xURL}, older)
	s.revision = running
	s.wanted = wURL
	p := s.pass(heldPass)
	s.expect(sURL+" "+xURL, sURL+" "+xURL+"@"+stampAt(old.StoppedSigningTime.Time))
	if strings.Join(p.render, " ") != sURL+" "+xURL {
		t.Errorf("a held pass renders %v, want the stored template's", p.render)
	}
	if strings.Join(p.checked, " ") != sURL+" "+wURL {
		t.Errorf("a held pass checks %v, want what the grant's first pass renders, pruned and with the incoming issuer", p.checked)
	}
	s.status = []lodiav1alpha1.ServiceAccountIssuer{{URL: sURL}, {URL: wURL}}
	s.stored = apiServerAt([]string{sURL, wURL}, older)
	s.wanted = sURL
	s.pass(heldPass)
	s.expect(sURL+" "+wURL, sURL+" "+wURL+"@"+stampAt(s.now))
}

func TestARefusedWriteChangesNoMembership(t *testing.T) {
	s := newTenant(t)
	s.wanted = wURL
	s.pass(refusedPass)
	s.expect(sURL, sURL)
	if len(contract.SteppingIssuers(s.status)) > 0 {
		t.Error("a refused first step starts a step")
	}
}

func TestAReleaseBetweenStepsPrunesWithTheSecond(t *testing.T) {
	for _, release := range []bool{false, true} {
		t.Run(fmt.Sprintf("a release %v", release), func(t *testing.T) {
			s := newTenant(t)
			gone := metav1.NewTime(start.Add(-issuerKept + time.Hour))
			s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: &gone})
			s.stored = apiServerAt([]string{sURL, xURL}, running)
			s.wanted = wURL
			s.pass(grantedPass)
			s.expect(sURL+" "+wURL+" "+xURL, sURL+" "+wURL+" "+xURL+"@"+stampAt(gone.Time))
			s.rollOut()
			s.later(time.Hour)
			if release {
				s.revision = "v1.0.1+next"
				s.pass(grantedPass)
				s.expect(wURL+" "+sURL, wURL+" "+sURL+" "+xURL+"@"+stampAt(gone.Time))
				s.rollOut()
				s.pass(grantedPass)
				s.expect(wURL+" "+sURL, wURL+" "+sURL+"@"+stampAt(s.now))
				return
			}
			s.pass(grantedPass)
			s.expect(wURL+" "+sURL+" "+xURL, wURL+" "+sURL+" "+xURL+"@"+stampAt(gone.Time))
		})
	}
}

func TestAnEntryThatMayLeaveLeavesTheRenderOnlyOnAWriteOfItsOwn(t *testing.T) {
	gone := metav1.NewTime(start.Add(-issuerKept))
	setUp := func(t *testing.T) *tenant {
		s := newTenant(t)
		s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: &gone})
		s.stored = apiServerAt([]string{sURL, xURL}, running)
		return s
	}
	t.Run("no occasion", func(t *testing.T) {
		s := setUp(t)
		s.pass(grantedPass)
		s.expect(sURL+" "+xURL, sURL+" "+xURL+"@"+stampAt(gone.Time))
	})
	t.Run("a render that differs from the stored template for another reason", func(t *testing.T) {
		s := setUp(t)
		s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: wURL})
		p := s.pass(grantedPass)
		if strings.Join(p.render, " ") != sURL+" "+xURL+" "+wURL {
			t.Errorf("the pass renders %v, want the entry that may leave kept without an occasion", p.render)
		}
	})
	t.Run("a new revision", func(t *testing.T) {
		s := setUp(t)
		s.stored.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] = older
		s.pass(grantedPass)
		s.expect(sURL, sURL+" "+xURL+"@"+stampAt(gone.Time))
		s.rollOut()
		s.pass(grantedPass)
		s.expect(sURL, sURL)
	})
	t.Run("the first step", func(t *testing.T) {
		s := setUp(t)
		s.wanted = wURL
		s.pass(grantedPass)
		s.expect(sURL+" "+wURL, sURL+" "+wURL+" "+xURL+"@"+stampAt(gone.Time))
	})
	t.Run("a JWT authenticator naming it", func(t *testing.T) {
		s := setUp(t)
		s.jwt = []string{xURL}
		s.pass(grantedPass)
		s.expect(sURL, sURL+" "+xURL+"@"+stampAt(gone.Time))
	})
	t.Run("a JWT authenticator naming one the stored template no longer accepts", func(t *testing.T) {
		s := setUp(t)
		s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: wURL, StoppedSigningTime: &gone})
		s.stored = apiServerAt([]string{sURL, wURL}, running)
		s.jwt = []string{xURL}
		p := s.pass(grantedPass)
		if strings.Join(p.render, " ") != sURL+" "+wURL {
			t.Errorf("the pass renders %v, want the entry the stored template accepts kept without an occasion", p.render)
		}
	})
	t.Run("the stored template lacks it", func(t *testing.T) {
		s := setUp(t)
		s.stored = apiServerAt([]string{sURL}, running)
		p := s.pass(grantedPass)
		if strings.Join(p.render, " ") != sURL {
			t.Errorf("the pass renders %v, want the entry that may leave kept out", p.render)
		}
	})
	t.Run("the wanted issuer never leaves", func(t *testing.T) {
		s := setUp(t)
		s.stored.Annotations[lodiav1alpha1.OperatorRevisionAnnotation] = older
		s.wanted = xURL
		p := s.pass(grantedPass)
		if !slices.Contains(p.render, xURL) {
			t.Errorf("the pass renders %v without the wanted issuer", p.render)
		}
	})
}

func TestAPruneWhoseStatusApplyIsLostDoesNotBringTheEntryBack(t *testing.T) {
	s := newTenant(t)
	gone := metav1.NewTime(start.Add(-issuerKept))
	s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: &gone})
	s.stored = apiServerAt([]string{sURL, xURL}, older)
	s.pass(lostStatusPass)
	s.expect(sURL, sURL+" "+xURL+"@"+stampAt(gone.Time))
	p := s.pass(grantedPass)
	if strings.Join(p.render, " ") != sURL {
		t.Errorf("the pass after a lost apply renders %v, want the entry that left kept out", p.render)
	}
	s.expect(sURL, sURL+" "+xURL+"@"+stampAt(gone.Time))
	s.rollOut()
	s.pass(grantedPass)
	s.expect(sURL, sURL)
}

func fullList(t *testing.T, stopped time.Time) *tenant {
	s := newTenant(t)
	urls := []string{sURL}
	for i := range maxIssuers - 1 {
		url := fmt.Sprintf("https://old-%d.example.com", i)
		urls = append(urls, url)
		s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: url, StoppedSigningTime: new(metav1.NewTime(stopped.Add(time.Duration(i) * time.Hour)))})
	}
	s.stored = apiServerAt(urls, running)
	return s
}

func TestAChangeThatNeedsAnEleventhKeepsTheSigningIssuerUntilAnEntryMayLeave(t *testing.T) {
	s := fullList(t, start.Add(-issuerKept+time.Hour))
	s.wanted = wURL
	p := s.pass(grantedPass)
	if !p.full || p.requeue != time.Hour || !p.leaves.Equal(start.Add(time.Hour)) {
		t.Errorf("a change at a full list is full %v, requeues after %s and names %s, want full, an hour and %s", p.full, p.requeue, p.leaves, start.Add(time.Hour))
	}
	if s.template() != strings.Join(p.render, " ") || slices.Contains(p.render, wURL) {
		t.Errorf("a full list renders %v", p.render)
	}
	if heldPlan := s.plan(heldPass); !heldPlan.full {
		t.Error("a held pass does not count the change as full")
	}
	s.later(time.Hour)
	p = s.pass(grantedPass)
	if p.full || len(p.render) != maxIssuers || p.render[1] != wURL || slices.Contains(p.render, "https://old-0.example.com") {
		t.Errorf("once an entry may leave the pass renders %v, full %v, want the first step with that entry pruned", p.render, p.full)
	}
}

func TestTheCountTowardTheBoundIsTakenAfterThePrune(t *testing.T) {
	s := fullList(t, start.Add(-issuerKept))
	s.wanted = wURL
	for _, kind := range []passKind{heldPass, grantedPass} {
		if p := s.plan(kind); p.full {
			t.Errorf("a pass %d counts an entry that may leave toward the bound", kind)
		}
	}
}

func TestAJWTAuthenticatorNamingAKeptIssuerRequeuesForItsLeave(t *testing.T) {
	s := newTenant(t)
	stopped := metav1.NewTime(start.Add(-issuerKept + 3*time.Hour))
	s.status = append(s.status, lodiav1alpha1.ServiceAccountIssuer{URL: xURL, StoppedSigningTime: &stopped})
	s.stored = apiServerAt([]string{sURL, xURL}, running)
	s.jwt = []string{xURL}
	p := s.pass(grantedPass)
	if p.requeue != 3*time.Hour || !slices.Contains(p.checked, xURL) {
		t.Errorf("the pass requeues after %s and checks %v, want 3h and the kept issuer checked", p.requeue, p.checked)
	}
	s.later(3 * time.Hour)
	p = s.pass(grantedPass)
	if slices.Contains(p.checked, xURL) || !slices.Contains(p.accepted(), xURL) {
		t.Errorf("once it may leave the pass checks %v and counts as accepted %v, want it pruned and still accepted", p.checked, p.accepted())
	}
	if got := pendingIssuers(p, ""); !slices.Equal(got, []string{xURL}) {
		t.Errorf("pending is %v, want %s", got, xURL)
	}
	s.rollOut()
	p = s.pass(grantedPass)
	if got := pendingIssuers(p, ""); !slices.Equal(got, []string{xURL}) {
		t.Errorf("pending is %v on the pass that finds the template that dropped it rolled out, want %s until status drops it", got, xURL)
	}
	s.expect(sURL, sURL)
	p = s.pass(grantedPass)
	if got := pendingIssuers(p, ""); len(got) != 0 || slices.Contains(p.accepted(), xURL) {
		t.Errorf("pending is %v and accepted %v once status dropped it", got, p.accepted())
	}
}

func TestANewControlPlaneSignsWithTheWantedIssuerAtOnce(t *testing.T) {
	for wanted, signs := range map[string]string{wURL: wURL, "": defaultURL} {
		p := planIssuers(issuerInputs{wanted: wanted, unset: defaultURL, revision: running, now: start})
		if strings.Join(p.render, " ") != signs || len(contract.SteppingIssuers(p.left(nil))) > 0 {
			t.Errorf("a new ControlPlane wanting %q renders %v", wanted, p.render)
		}
		if got := issuersListed(p.left(apiServerAt(p.render, running))); got != signs {
			t.Errorf("a new ControlPlane wanting %q lists %q once its Deployment is written, want %s", wanted, got, signs)
		}
	}
}

func TestStatusFollowsTheTemplateAsThePassLeavesIt(t *testing.T) {
	p := planIssuers(issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: sURL}}, stored: apiServerAt([]string{sURL}, running), wanted: wURL, unset: defaultURL, revision: running, now: start})
	if got := issuersListed(p.left(nil)); got != sURL {
		t.Errorf("status without a template is %q, want it as read", got)
	}
	if got := issuersListed(p.left(apiServerAt([]string{sURL}, running))); got != sURL {
		t.Errorf("status lists %q while the template lacks the incoming issuer, want it to enter once the template carries it", got)
	}
}

func TestTheTemplateIssuersLeaveOutWhatStatusCannotHold(t *testing.T) {
	long := "https://" + strings.Repeat("a", maxIssuerLength) + ".example.com"
	d := apiServerAt([]string{sURL, long, wURL, sURL, ""}, running)
	if got := templateIssuers(d); !slices.Equal(got, []string{sURL, wURL}) {
		t.Errorf("the template's issuers are %v", got)
	}
}

func TestWantedIssuer(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{UID: "3f0c2d1e-0000-4000-8000-000000000001"}, Spec: lodiav1alpha1.ControlPlaneSpec{Networking: lodiav1alpha1.Networking{ClusterDomain: "tenant.example"}}}
	for _, c := range []struct {
		sa   *lodiav1alpha1.ServiceAccount
		url  string
		want string
	}{
		{nil, "https://oidc.example.com", "https://kubernetes.default.svc.tenant.example"},
		{&lodiav1alpha1.ServiceAccount{Issuer: "https://issuer.example.com"}, "https://oidc.example.com", "https://issuer.example.com"},
		{&lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}, "https://oidc.example.com/lodia", "https://oidc.example.com/lodia/3f0c2d1e-0000-4000-8000-000000000001"},
		{&lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}, "", ""},
	} {
		cp.Spec.ServiceAccount = c.sa
		if got := wantedIssuer(cp, c.url); got != c.want {
			t.Errorf("serviceAccount %+v under %q wants %q, want %q", c.sa, c.url, got, c.want)
		}
	}
}

func publicTenant(generation int64, described int64) *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{UID: "3f0c2d1e-0000-4000-8000-000000000001", Generation: generation},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Networking:     lodiav1alpha1.Networking{ClusterDomain: "cluster.local"},
			ServiceAccount: &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic},
		},
	}
	cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, Message: allReplicas, ObservedGeneration: described}}
	return cp
}

func TestTheIssuersReasonsHoldNothingAndAreAddedInOnePlace(t *testing.T) {
	const (
		oldURL = "https://old.example.com/lodia"
		newURL = "https://oidc.example.com/lodia"
	)
	cp := publicTenant(3, 3)
	old := oldURL + "/" + string(cp.UID)
	unsupported := issuerNote + " stays " + defaultURL + ": spec.serviceAccount.discovery is Public, and the operator has no discovery.url"
	moved := issuerNote + " " + old + " is under the discovery URL " + oldURL + ", not the operator's " + newURL + ", which serves no document for it, until " + newURL + "/" + string(cp.UID) + " signs"
	for _, c := range []struct {
		name    string
		in      issuerInputs
		c       metav1.Condition
		reason  string
		message string
	}{
		{"no URL over Ready", issuerInputs{unset: defaultURL}, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas),
			lodiav1alpha1.ReasonDiscoveryUnsupported, allReplicas + "; " + unsupported},
		{"no URL over Unavailable", issuerInputs{unset: defaultURL}, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"),
			lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready; " + unsupported},
		{"no URL over a refusal", issuerInputs{unset: defaultURL}, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReplicas+"; "+invalid),
			lodiav1alpha1.ReasonAuthenticationInvalid, allReplicas + "; " + invalid + "; " + unsupported},
		{"no URL over a wait", issuerInputs{unset: defaultURL}, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 3"),
			lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady is not True for generation 3; " + unsupported},
		{"no URL over a held wait for the grant", issuerInputs{unset: defaultURL, held: true}, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, "waiting for Lifecycle"),
			lodiav1alpha1.ReasonWaitingForTarget, "waiting for Lifecycle; " + unsupported},
		{"another URL's issuer signs", issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: old}}, stored: apiServerAt([]string{old}, running), wanted: newURL + "/" + string(cp.UID), url: newURL, held: true},
			newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), lodiav1alpha1.ReasonDiscoveryUnsupported, allReplicas + "; " + moved},
		{"the operator's URL's issuer signs", issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: newURL + "/" + string(cp.UID)}}, stored: apiServerAt([]string{newURL + "/" + string(cp.UID)}, running), wanted: newURL + "/" + string(cp.UID), url: newURL},
			newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), lodiav1alpha1.ReasonReady, allReplicas},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.in.revision, c.in.now = running, start
			p := planIssuers(c.in)
			got := p.notes(cp, c.c, p.left(c.in.stored), c.in.stored, nil, true)
			if got.Reason != c.reason || got.Message != c.message {
				t.Errorf("APIServerReady is %s %q, want %s %q", got.Reason, got.Message, c.reason, c.message)
			}
			if again := p.notes(cp, got, p.left(c.in.stored), c.in.stored, nil, true); again != got {
				t.Errorf("the notes added to a condition kept as it is give %+v, want %+v", again, got)
			}
			if !reportsAvailability(got) && got.Status == metav1.ConditionTrue {
				t.Errorf("%s over True reports no availability", got.Reason)
			}
		})
	}
}

func TestAFullListThatAlsoMovedItsURLNamesBothDiscoveryUnsupportedFirst(t *testing.T) {
	cp := publicTenant(3, 3)
	oldURL, newURL := "https://old.example.com", "https://oidc.example.com"
	s := fullList(t, start.Add(-issuerKept+time.Hour))
	old := oldURL + "/" + string(cp.UID)
	s.stored = apiServerAt(append([]string{old}, templateIssuers(s.stored)[1:]...), running)
	s.status[0].URL = old
	p := planIssuers(issuerInputs{status: s.status, stored: s.stored, wanted: newURL + "/" + string(cp.UID), url: newURL, unset: defaultURL, revision: running, now: start})
	got := p.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), p.left(s.stored), s.stored, nil, true)
	full := issuerNote + " stays " + old + ", not " + newURL + "/" + string(cp.UID) + ": the API server accepts 10, and a change of issuer adds none past 10, until the first that stopped signing may leave at " + stampAt(start.Add(time.Hour))
	if got.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasSuffix(got.Message, "; "+full) {
		t.Errorf("APIServerReady is %s %q, want DiscoveryUnsupported ending with %q", got.Reason, got.Message, full)
	}
}

func TestAnIssuerStepKeepsAPIServerReadyAtTheGenerationItDescribes(t *testing.T) {
	cp := publicTenant(4, 3)
	cp.Spec.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: wURL}
	stored := apiServerAt([]string{wURL, sURL}, running)
	stored.Status.TerminatingReplicas = new(int32(2))
	p := planIssuers(issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: wURL}, {URL: sURL}}, stored: stored, wanted: wURL, unset: defaultURL, revision: running, now: start})
	got := p.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), p.left(stored), stored, nil, true)
	want := allReplicas + "; " + issuerNote + " " + wURL + " signs once kube-apiserver has rolled out on every replica, and 2 replicas of an older template terminate"
	if got.ObservedGeneration != 3 || got.Reason != lodiav1alpha1.ReasonReady || got.Message != want {
		t.Errorf("APIServerReady is %+v, want Ready %q at generation 3", got, want)
	}
	stored.Status.TerminatingReplicas = nil
	settled := p.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), p.left(stored), stored, nil, true)
	if settled.ObservedGeneration != 0 || settled.Message != allReplicas {
		t.Errorf("once the step is done APIServerReady is %+v, want the pass's own", settled)
	}
	incoming := planIssuers(issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: sURL}}, stored: apiServerAt([]string{sURL}, running), wanted: wURL, unset: defaultURL, revision: running, now: start})
	written := apiServerAt(incoming.render, running)
	written.Generation = 2
	first := incoming.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), incoming.left(written), written, nil, true)
	if want := allReplicas + "; " + issuerNote + " " + wURL + " signs after two rollouts of kube-apiserver, the first to accept it on every replica"; first.ObservedGeneration != 3 || first.Message != want {
		t.Errorf("on the first step APIServerReady is %+v, want %q at generation 3", first, want)
	}
}

func TestTheNoteOfJWTAuthenticatorsKeptOutHoldsTheConditionAndLeavesOneKeptAsItIs(t *testing.T) {
	cp := publicTenant(5, 4)
	cp.Spec.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: sURL}
	stored := apiServerAt([]string{sURL}, running)
	stored.Status.TerminatingReplicas = new(int32(1))
	status := []lodiav1alpha1.ServiceAccountIssuer{{URL: sURL}, {URL: wURL, StoppedSigningTime: new(metav1.NewTime(start.Add(-time.Hour)))}}
	p := planIssuers(issuerInputs{status: status, stored: stored, wanted: sURL, unset: defaultURL, jwt: []string{wURL}, revision: running, now: start})
	got := p.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), p.left(stored), stored, []string{wURL}, true)
	want := allReplicas + "; " + issuerNote + " " + wURL + " keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it, and 1 replicas of an older template terminate"
	if got.ObservedGeneration != 4 || got.Reason != lodiav1alpha1.ReasonReady || got.Message != want {
		t.Errorf("APIServerReady is %+v, want Ready %q at generation 4", got, want)
	}
	if kept := p.notes(cp, got, p.left(stored), stored, nil, true); kept.Message != allReplicas {
		t.Errorf("a condition kept as it is by a pass that keeps no authenticator out says %q, want %q", kept.Message, allReplicas)
	}
	if kept := p.notes(cp, got, p.left(stored), stored, nil, false); kept != got {
		t.Errorf("a condition kept as it is by a wait that decides nothing is %+v, want %+v", kept, got)
	}
}

func TestTheIssuersReasonsReportAvailability(t *testing.T) {
	r := &Reconciler{Revision: "v0.0.1+running"}
	for _, reason := range []string{lodiav1alpha1.ReasonDiscoveryUnsupported, lodiav1alpha1.ReasonTooManyIssuers} {
		previous := reporting(metav1.ConditionTrue, reason, allReplicas+"; "+issuerNote+" stays")
		if !reportsAvailability(previous.Status.Conditions[0]) {
			t.Errorf("%s True reports no availability", reason)
		}
		got, asIs, err := r.heldAvailability(previous, counting, false)
		if err != nil {
			t.Fatal(err)
		}
		if asIs || got.Reason != lodiav1alpha1.ReasonReady || got.ObservedGeneration != 1 {
			t.Errorf("a held pass over %s writes %+v, kept %v, want the count at generation 1", reason, got, asIs)
		}
		kept, _, err := keep(previous, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "waits"), false, counting)
		if err != nil {
			t.Fatal(err)
		}
		if kept.Reason != lodiav1alpha1.ReasonReady || kept.ObservedGeneration != 1 {
			t.Errorf("a wait over %s writes %+v, want the count at generation 1", reason, kept)
		}
	}
}

func TestTheIssuerFlagRepeatsInOrderAndTheAudienceIsFixed(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{Spec: lodiav1alpha1.ControlPlaneSpec{
		Networking: lodiav1alpha1.Networking{ClusterDomain: "tenant.example", ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}},
		APIServer:  &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "api-audiences", Value: new(lodiav1alpha1.FlagValue("sts.amazonaws.com,https://kubernetes.default.svc.tenant.example"))}, {Name: issuerFlag, Value: new(lodiav1alpha1.FlagValue("https://hand.example.com"))}}},
	}}
	r := rendering{cp: cp, endpoint: &lodiav1alpha1.EndpointStatus{}, issuers: []string{"https://z.example.com/", "https://a.example.com"}}
	command := r.apiServer().Spec.Template.Spec.Containers[0].Command
	flagged := func(command []string) []string {
		var urls []string
		for _, arg := range command {
			if url, ok := strings.CutPrefix(arg, "--"+issuerFlag+"="); ok {
				urls = append(urls, url)
			}
		}
		return urls
	}
	if issuers := flagged(command); !slices.Equal(issuers, r.issuers) {
		t.Errorf("the API server accepts %v, want %v in that order", issuers, r.issuers)
	}
	for _, flag := range []string{"--api-audiences=https://kubernetes.default.svc.tenant.example,sts.amazonaws.com", "--service-account-jwks-uri=https://z.example.com/openid/v1/jwks"} {
		if !slices.Contains(command, flag) {
			t.Errorf("%s is not in %v", flag, command)
		}
	}
	if !slices.IsSortedFunc(command[1:], func(a, b string) int {
		return strings.Compare(strings.SplitN(a, "=", 2)[0], strings.SplitN(b, "=", 2)[0])
	}) {
		t.Errorf("the flags are not in the order of their names: %v", command)
	}
	if issuers := flagged(copyCommand(command)); !slices.Equal(issuers, r.issuers) {
		t.Errorf("the copy accepts %v, want %v in that order", issuers, r.issuers)
	}
}

func TestTheValidationsAreKeptByTheIssuersAsAList(t *testing.T) {
	r := &Reconciler{}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	egress, err := egressSelector()
	if err != nil {
		t.Fatal(err)
	}
	jwt := acceptance()
	jwt[0].Issuer.URL = "https://a.example.com,https://b.example.com"
	cp.Spec.APIServer = &lodiav1alpha1.APIServer{Authentication: &lodiav1alpha1.Authentication{JWT: jwt}}
	config, _, err := configMaps(cp)
	if err != nil {
		t.Fatal(err)
	}
	file := config[1].Data[authenticationFile]
	if err := r.validate(cp, file, []string{"https://a.example.com", "https://b.example.com"}, string(egress)); err != nil {
		t.Fatalf("the file is refused under two other issuers: %v", err)
	}
	if err := r.validate(cp, file, []string{"https://a.example.com,https://b.example.com"}, string(egress)); err == nil {
		t.Error("the file naming the one issuer is admitted from the validation of two issuers whose join is its URL")
	}
}

func TestAHeldPassListsTheIssuersOfTheTemplateTheAPIServerHolds(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, lodiav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "team", Namespace: "ns", UID: "uid-1"},
		Status:     lodiav1alpha1.ControlPlaneStatus{Target: &lodiav1alpha1.Target{OperatorRevision: older}},
	}
	at := func(issuers []string) *appsv1.Deployment {
		d := apiServerAt(issuers, older)
		meta := objectMeta(cp, deploymentName(cp.Name, apiServer))
		meta.Labels[lodiav1alpha1.ComponentLabel] = apiServer
		meta.Generation, meta.Annotations = d.Generation, d.Annotations
		d.ObjectMeta = meta
		return d
	}
	stored := at([]string{wURL, sURL})
	r := &Reconciler{
		Client:   fake.NewClientBuilder().WithScheme(scheme).WithObjects(at([]string{sURL, wURL})).Build(),
		Reader:   fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).Build(),
		Revision: running,
	}
	plan := planIssuers(issuerInputs{status: []lodiav1alpha1.ServiceAccountIssuer{{URL: sURL}, {URL: wURL}}, stored: stored, wanted: wURL, unset: defaultURL, held: true, revision: running, now: start})
	render := at(plan.render)
	_, template, err := r.writeObjects(t.Context(), cp, nil, []client.Object{render}, nil, &trial{}, true)
	if err != nil {
		t.Fatal(err)
	}
	if template != nil {
		t.Errorf("a held pass over a stored Deployment returns the template %v, want none, since it sent none", templateIssuers(template))
	}
	if got, want := issuersListed(plan.left(cmp.Or(template, plan.in.stored))), wURL+" "+sURL+"@"+stampAt(start); got != want {
		t.Errorf("status lists %q, want %q, the template the API server holds, not the cache's", got, want)
	}
}

func TestAConditionAPassKeepsSaysTheTwoNotesOfTheIssuerOnce(t *testing.T) {
	const url = "https://oidc.example.com"
	cp := publicTenant(3, 3)
	full := fullList(t, start.Add(-issuerKept+time.Hour))
	moved := "https://old.example.com/" + string(cp.UID)
	full.status[0].URL = moved
	stored := apiServerAt(append([]string{moved}, templateIssuers(full.stored)[1:]...), running)
	p := planIssuers(issuerInputs{status: full.status, stored: stored, wanted: url + "/" + string(cp.UID), url: url, unset: defaultURL, revision: running, now: start})
	list := p.left(stored)
	first := p.notes(cp, newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReplicas), list, stored, nil, true)
	if n := strings.Count(first.Message, "; "+issuerNote); n != 2 {
		t.Fatalf("APIServerReady says %q, with %d notes of the issuer, want 2", first.Message, n)
	}
	if again := p.notes(cp, first, list, stored, nil, true); again.Message != first.Message {
		t.Errorf("a pass that keeps %q says %q", first.Message, again.Message)
	}
}
