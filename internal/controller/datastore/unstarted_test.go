// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/testenv"
)

func TestAMemberThatDoesNotStartIsNamedAndLookedAtEverMoreRarely(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const (
		cp    = "unstarted"
		list  = "list PodList"
		one   = "Etcd unstarted-etcd has quorum, 1 of 3 members ready"
		two   = "Etcd unstarted-etcd has quorum, 2 of 3 members ready"
		whole = "Etcd unstarted-etcd has quorum, 3 of 3 members ready"
		full  = "0/3 nodes are available: 3 Insufficient memory."
		image = `Back-off pulling image "registry.example/etcd-wrapper:v0.7.0"`
	)
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	var live testenv.Requests
	pass := func(when string, r *controlplane.Reconciler, later time.Duration, lists int, message string) (again time.Duration) {
		t.Helper()
		live.Take()
		r.Datastore.Reader = live.Server(k8s)
		var result ctrl.Result
		ahead(r, later, func() { result = mustPass(t, r, ns, cp) })
		listed := 0
		for _, request := range live.Take() {
			if request == list {
				listed++
			}
		}
		ready := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if listed != lists || ready.Message != message {
			t.Errorf("%s a pass listed the members %d times and says %q, want %d and %q", when, listed, ready.Message, lists, message)
		}
		return result.RequeueAfter
	}
	within := func(most, again time.Duration) {
		t.Helper()
		if again <= 0 || again > most {
			t.Errorf("the pass comes back in %s, want within %s", again, most)
		}
	}
	var pods []*corev1.Pod
	for ordinal := range 3 {
		pod, err := druidtest.MemberPod(t.Context(), k8s, ns, cp, ordinal)
		if err != nil {
			t.Fatal(err)
		}
		pods = append(pods, pod)
	}
	members := func(ready int32, statuses ...corev1.PodStatus) {
		t.Helper()
		setEtcdStatus(t, ns, cp, druidtest.Members(3, ready))
		for i, status := range statuses {
			pod, status := pods[int(ready)+i], status.DeepCopy()
			pod.Status.Conditions, pod.Status.ContainerStatuses = status.Conditions, status.ContainerStatuses
			if err := k8s.Status().Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
		}
	}
	unscheduled := corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: full}}}
	pulls := corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: image}}}}}
	members(3)
	pass("while every member is ready", r, 0, 0, whole)

	members(1, unscheduled, unscheduled)
	within(15*time.Second, pass("as soon as two are not", r, 0, 0, one))
	within(5*time.Minute, pass("16s later", r, 16*time.Second, 1, one+"; pod unstarted-etcd-1 is not scheduled: "+full))
	members(1, pulls)
	pass("a second after that", r, 17*time.Second, 0, one+"; pod unstarted-etcd-1 is not scheduled: "+full)
	waits := one + "; pod unstarted-etcd-1 waits: ImagePullBackOff: " + image
	pass("90s later", r, 90*time.Second, 1, waits)
	live.Answer = func(request string) error {
		if request == list {
			return errors.New("injected: the API server does not answer")
		}
		return nil
	}
	pass("once the list fails", r, 5*time.Minute, 1, waits)
	live.Answer = nil

	members(1, corev1.PodStatus{})
	members(2)
	within(15*time.Second, pass("as soon as the named one is ready", r, 301*time.Second, 0, two))
	pass("16s after that", r, 317*time.Second, 1, two+"; pod unstarted-etcd-2 is not scheduled: "+full)
	members(2, corev1.PodStatus{})
	members(3)
	pass("once every member is ready again", r, 6*time.Minute, 0, whole)

	members(2, pulls)
	pass("of a new process", operatorAt(k8s, revision), 20*time.Second, 1, two+"; pod unstarted-etcd-2 waits: ImagePullBackOff: "+image)
}
