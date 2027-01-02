// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/etcd"
)

func (n *tenant) makesTheClaimAnew(i int) types.UID {
	n.t.Helper()
	claim := n.claimOf(i)
	if err := env.Client.Delete(n.t.Context(), claim); err != nil {
		n.t.Fatal(err)
	}
	if claim = n.claimOf(i); claim.UID != "" {
		claim.Finalizers = nil
		if err := env.Client.Update(n.t.Context(), claim); err != nil {
			n.t.Fatal(err)
		}
	}
	anew := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: claim.Name, Namespace: claim.Namespace, Labels: claim.Labels}, Spec: n.claimOf(0).Spec}
	if i == 0 {
		anew.Spec = claim.Spec
	}
	anew.Spec.VolumeName = ""
	if err := env.Client.Create(n.t.Context(), anew); err != nil {
		n.t.Fatal(err)
	}
	return anew.UID
}

func TestAClaimMadeAnewUnderTheOldNameIsNeitherMarkedNorDeleted(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	var anew types.UID
	n.sent.Answer = func(request string) error {
		if anew == "" && request == "patch PersistentVolumeClaim data-dev-etcd-0" {
			anew = n.makesTheClaimAnew(0)
		}
		return nil
	}
	n.until("the claim is made anew", func() bool { return anew != "" })
	if claim := n.claim(); claim.UID != anew || n.marked(0) {
		t.Errorf("the claim %s, made anew as %s, has the annotations %v", claim.UID, anew, claim.Annotations)
	}
	n.bears()

	left := n.claim().DeepCopy()
	left.ObjectMeta = metav1.ObjectMeta{Name: "data-dev-etcd-1", Namespace: left.Namespace, Labels: left.Labels}
	left.Spec.VolumeName = ""
	if err := env.Client.Create(t.Context(), left); err != nil {
		t.Fatal(err)
	}
	anew = ""
	n.sent.Answer = func(request string) error {
		if anew == "" && request == "delete PersistentVolumeClaim data-dev-etcd-1" {
			anew = n.makesTheClaimAnew(1)
		}
		return nil
	}
	n.until("the claim is made anew", func() bool { return anew != "" })
	if claim := n.claimOf(1); claim.UID != anew || !claim.DeletionTimestamp.IsZero() {
		t.Errorf("the claim %s, made anew as %s, ends at %v", claim.UID, anew, claim.DeletionTimestamp)
	}
	changed := false
	n.sent.Answer = func(request string) error {
		if !changed && request == "delete PersistentVolumeClaim data-dev-etcd-1" {
			n.holdsTheClaim(1)
			changed = true
		}
		return nil
	}
	n.until("the claim changes", func() bool { return changed })
	if claim := n.claimOf(1); !claim.DeletionTimestamp.IsZero() {
		t.Errorf("the claim %s changed since it was judged, and ends at %v", claim.UID, claim.DeletionTimestamp)
	}
}

func forbids(resource, name string) error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: resource}, name, errors.New("a policy of the platform says no"))
}

func TestADeletionThatIsRefusedIsToldAtOnceAndHoldsNoOther(t *testing.T) {
	t.Parallel()
	n := newTenantOfThree(t)
	n.leads(0)
	answer := apierrors.NewInternalError(errors.New("the API server is away"))
	var refused error = answer
	tries := 0
	n.sent.Answer = func(request string) error {
		if request != "delete PersistentVolumeClaim data-dev-etcd-2" {
			return nil
		}
		tries++
		return refused
	}
	n.fails = func(err error) bool { return errors.Is(err, answer) }
	n.wants(1)
	n.until("the deletion fails", func() bool { return tries == 3 })
	if waits := n.waits(); waits != "PersistentVolumeClaim data-dev-etcd-2 is to be deleted" || len(n.records().Formed.Voters) != 2 {
		t.Errorf("beside an error it waits for %q, and the record is %+v", waits, n.records().Formed)
	}
	refused = forbids("persistentvolumeclaims", "data-dev-etcd-2")
	const told = `PersistentVolumeClaim data-dev-etcd-2 is to be deleted, and the API server refuses it: persistentvolumeclaims "data-dev-etcd-2" is forbidden: a policy of the platform says no`
	n.until("the second has left with its claim, and the refusal is told", func() bool {
		return len(n.records().Formed.Voters) == 1 && n.claimOf(1).UID == "" && n.waits() == told
	})
	refused = nil
	n.until("one votes", func() bool { return n.vote(1) })
}

func (n *tenant) budget(change func(*policyv1.PodDisruptionBudget)) {
	n.t.Helper()
	budget := &policyv1.PodDisruptionBudget{}
	n.get(budget, "dev-etcd")
	change(budget)
	if err := env.Client.Status().Update(n.t.Context(), budget); err != nil {
		n.t.Fatal(err)
	}
}

func allows(disruptions int32) func(*policyv1.PodDisruptionBudget) {
	return func(budget *policyv1.PodDisruptionBudget) {
		budget.Status.ObservedGeneration, budget.Status.DisruptionsAllowed, budget.Status.DisruptedPods = budget.Generation, disruptions, nil
		budget.Status.DesiredHealthy, budget.Status.CurrentHealthy, budget.Status.ExpectedPods = 1, 1+disruptions, 1+disruptions
	}
}

func TestARefusedDeletionOfAPodIsToldAndAPodMadeAnewUnderTheOldNameIsNotDeleted(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		replaced func(*tenant)
		waits    string
	}{
		"a pod of an older template": {func(n *tenant) {
			n.bears()
			n.shutOut = true
			n.buildsANewerTemplate()
			n.passes(1)
			n.after(time.Minute)
		}, "Pod dev-etcd-0 is of an older template, and is to be deleted"},
		"a pod on a claim that ends": {func(n *tenant) {
			n.run()
			n.readOnly(0)
			n.clock.SetTime(n.claim().CreationTimestamp.Add(10 * time.Minute))
		}, "Pod dev-etcd-0 is to be deleted, since its PersistentVolumeClaim is marked for deletion"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			c.replaced(n)
			before := n.pod()
			var answer error = apierrors.NewInternalError(errors.New("the API server is away"))
			n.sent.Answer = func(request string) error {
				if request == "delete Pod dev-etcd-0" {
					return answer
				}
				return nil
			}
			n.fails = func(err error) bool { return errors.Is(err, answer) }
			n.until("the deletion is told beside an error", func() bool { return n.waits() == c.waits })
			answer = forbids("pods", "dev-etcd-0")
			want := c.waits + `, and the API server refuses it: pods "dev-etcd-0" is forbidden: a policy of the platform says no`
			n.until("the refusal is told", func() bool { return n.waits() == want })
			var anew types.UID
			n.sent.Answer = func(request string) error {
				if anew == "" && request == "delete Pod dev-etcd-0" {
					if err := env.Client.Delete(t.Context(), before); err != nil {
						return err
					}
					for anew == "" || anew == before.UID {
						n.run()
						anew = n.pod().UID
					}
				}
				return nil
			}
			n.until("the pod is made anew", func() bool { return anew != "" })
			if pod := n.pod(); pod.UID != anew || !pod.DeletionTimestamp.IsZero() {
				t.Errorf("the pod %s, made anew as %s, ends at %v", pod.UID, anew, pod.DeletionTimestamp)
			}
		})
	}
}

func TestAnEvictionGoesByTheBudgetAndByThePodsUID(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	over := func(name string) *policyv1.PodDisruptionBudget {
		t.Helper()
		budget := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: n.in.ControlPlane.Namespace},
			Spec: policyv1.PodDisruptionBudgetSpec{
				MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: etcd.PodLabels("dev")},
			},
		}
		if err := env.Client.Create(t.Context(), budget); err != nil {
			t.Fatal(err)
		}
		return budget
	}
	over("dev-etcd")
	const evicts = "create eviction of Pod dev-etcd-0"
	n.budget(allows(0))
	first := n.pod().UID
	n.sent.Answer = func(request string) error {
		if request == evicts {
			return apierrors.NewInternalError(errors.New("the webhook is away"))
		}
		return nil
	}
	n.fails = func(err error) bool { return strings.Contains(err.Error(), "the webhook is away") }
	n.buildsANewerTemplate()
	n.passes(3)
	if waits := n.waits(); waits != "Pod dev-etcd-0 is of an older template, and is to be evicted" {
		t.Errorf("beside an error it waits for %q", waits)
	}
	n.sent.Answer, n.fails = nil, nil
	if sent := n.passes(3); !slices.Contains(sent, evicts) || n.pod().UID != first || !n.pod().DeletionTimestamp.IsZero() {
		t.Errorf("against the budget it sends %q, and the pod %s, was %s, ends at %v", sent, n.pod().UID, first, n.pod().DeletionTimestamp)
	}
	if waits := n.waits(); waits != "Pod dev-etcd-0 is of an older template, and is to be evicted" {
		t.Errorf("it waits for %q", waits)
	}

	tells := func(why string) {
		t.Helper()
		if sent := n.passes(2); !slices.Contains(sent, evicts) || n.pod().UID != first {
			t.Errorf("it sends %q", sent)
		}
		if waits, want := n.waits(), "Pod dev-etcd-0 is of an older template, and its eviction has been refused for 10m: "+why; waits != want {
			t.Errorf("it waits for %q, want %q", waits, want)
		}
	}
	n.after(10 * time.Minute)
	tells("The disruption budget dev-etcd needs 1 healthy pods and has 1 currently")
	second := over("another")
	tells("This pod has more than one PodDisruptionBudget, which the eviction subresource does not support.")
	if err := env.Client.Delete(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	n.sent.Answer = func(request string) error {
		if request == evicts {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "dev-etcd-0", errors.New("the count of disrupted pods is too large"))
		}
		return nil
	}
	tells(`pods "dev-etcd-0" is forbidden: the count of disrupted pods is too large`)
	n.sent.Answer = nil

	budget := &policyv1.PodDisruptionBudget{}
	n.get(budget, "dev-etcd")
	budget.Spec.MaxUnavailable = new(intstr.FromInt32(2))
	if err := env.Client.Update(t.Context(), budget); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	_, sent := n.pass()
	if took := time.Since(began); !slices.Contains(sent, evicts) || took < 5*time.Second || took > 12*time.Second {
		t.Errorf("beside a budget whose status is behind the pass takes %s and sends %q", took, sent)
	}

	n.budget(allows(1))
	var next types.UID
	n.sent.Answer = func(request string) error {
		if request == evicts && next == "" {
			if err := env.Client.Delete(t.Context(), n.pod(), client.GracePeriodSeconds(0)); err != nil {
				t.Error(err)
			}
			n.run()
			next = n.pod().UID
		}
		return nil
	}
	if _, sent := n.pass(); !slices.Contains(sent, evicts) {
		t.Fatalf("the pass sends %q", sent)
	}
	if pod := n.pod(); pod.UID != next || next == first || !pod.DeletionTimestamp.IsZero() {
		t.Errorf("the pod that followed is %s, want %s, and ends at %v", pod.UID, next, pod.DeletionTimestamp)
	}
	n.sent.Answer = nil
	n.budget(allows(1))

	n.in.EtcdImage = "registry.example/etcd:newest"
	n.build()
	all := n.until("the newest pod serves", func() bool { return n.serves() && n.pod().UID != next })
	if evictions := slices.DeleteFunc(all, func(request string) bool { return !strings.HasSuffix(request, " Pod dev-etcd-0") }); !slices.Equal(evictions, []string{evicts}) {
		t.Errorf("where the budget allows one it sends %q of the pod", evictions)
	}
}
