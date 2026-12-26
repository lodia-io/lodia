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
		short = "Etcd unstarted-etcd has 0 of 1 members ready"
		full  = "0/3 nodes are available: 3 Insufficient memory."
		image = `Back-off pulling image "registry.example/etcd-wrapper:v0.7.0"`
	)
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	var live testenv.Requests
	pass := func(when string, r *controlplane.Reconciler, later time.Duration, lists int, message string) ctrl.Result {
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
		return result
	}
	pod, err := druidtest.MemberPod(t.Context(), k8s, ns, cp, 0)
	if err != nil {
		t.Fatal(err)
	}
	says := func(change func(*corev1.PodStatus)) {
		t.Helper()
		pod.Status.Conditions, pod.Status.ContainerStatuses = nil, nil
		change(&pod.Status)
		if err := k8s.Status().Update(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	says(func(s *corev1.PodStatus) {
		s.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: full}}
	})
	pass("while every member is ready", r, 0, 0, "Etcd unstarted-etcd has quorum, 1 of 1 members ready")

	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	if result := pass("as soon as it is not", r, 0, 0, short); result.RequeueAfter <= 0 || result.RequeueAfter > 15*time.Second {
		t.Errorf("the pass that met it comes back in %s, want within 15s", result.RequeueAfter)
	}
	unscheduled := short + "; pod unstarted-etcd-0 is not scheduled: " + full
	if result := pass("16s later", r, 16*time.Second, 1, unscheduled); result.RequeueAfter <= 0 || result.RequeueAfter > 5*time.Minute {
		t.Errorf("a pass that looked comes back in %s, want within 5m", result.RequeueAfter)
	}
	says(func(s *corev1.PodStatus) {
		s.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: image}}}}
	})
	pass("a second after that", r, 17*time.Second, 0, unscheduled)
	waits := short + "; pod unstarted-etcd-0 waits: ImagePullBackOff: " + image
	pass("90s later", r, 90*time.Second, 1, waits)
	live.Answer = func(request string) error {
		if request == list {
			return errors.New("injected: the API server does not answer")
		}
		return nil
	}
	pass("once the list fails", r, 5*time.Minute, 1, waits)
	live.Answer = nil
	setEtcdStatus(t, ns, cp)
	pass("once every member is ready again", r, 6*time.Minute, 0, "Etcd unstarted-etcd has quorum, 1 of 1 members ready")

	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	pass("of a new process", operatorAt(k8s, revision), 20*time.Second, 1, waits)
}
