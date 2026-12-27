// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/testetcd"
)

func fillUp(t *testing.T, c *clientv3.Client, prefix string, size int) {
	t.Helper()
	value := strings.Repeat("v", size)
	for i := range 1000 {
		var ops []clientv3.Op
		for j := range max(1, 128<<10/size) {
			ops = append(ops, clientv3.OpPut(fmt.Sprintf("%s%d/%d", prefix, i, j), value))
		}
		_, err := c.Txn(t.Context()).Then(ops...).Commit()
		if errors.Is(err, rpctypes.ErrNoSpace) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("the quota took a thousand writes")
}

func TestAFullEtcdIsNamedAndTheSpecStillRollsOut(t *testing.T) {
	t.Parallel()
	cp := ran(t)
	r := operatorAt(k8s, revision)
	reported := func(status metav1.ConditionStatus, reason, message string) {
		t.Helper()
		mustPass(t, r, cp.Namespace, cp.Name)
		conditions := getControlPlane(t, cp.Namespace, cp.Name).Status.Conditions
		c := meta.FindStatusCondition(conditions, lodiav1alpha1.ConditionDatastoreReady)
		if c.Status != status || c.Reason != reason || !strings.Contains(c.Message, message) {
			t.Fatalf("DatastoreReady is %+v, want %s %s with %q", c, status, reason, message)
		}
		if ready := meta.FindStatusCondition(conditions, lodiav1alpha1.ConditionReady); status != metav1.ConditionTrue && (ready.Status == metav1.ConditionTrue || !strings.Contains(ready.Message, message)) {
			t.Fatalf("Ready is %+v, want it False with %q", ready, message)
		}
	}
	const named = "Etcd dev-etcd is at its quota of 4Gi and takes only reads and deletes"
	datastore.TellFull(r.Datastore.Latches, cp, true)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)

	generation := func() int64 {
		d := &appsv1.Deployment{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + lodiav1alpha1.APIServerComponent}, d); err != nil {
			t.Fatal(err)
		}
		return d.Generation
	}
	before, live := generation(), getControlPlane(t, cp.Namespace, cp.Name)
	live.Spec.APIServer = &lodiav1alpha1.APIServer{Resources: &lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("7Gi")}}}
	if err := k8s.Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		mustPass(t, r, cp.Namespace, cp.Name)
	}
	if generation() == before {
		t.Error("an edit of the API server did not reach its Deployment while the etcd was full")
	}

	buildertest.SetQuorum(t, k8s, cp, false)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "0 of 1 members ready")
	buildertest.SetQuorum(t, k8s, cp, true)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)

	r = operatorAt(k8s, revision)
	reported(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, named)
	datastore.TellFull(r.Datastore.Latches, cp, false)
	reported(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
}

func TestARestoredEtcdThatIsFullIsNamedAndTheRestoreGoesOnOnceItIsFreed(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{quota: 1 << 20, preload: func(t *testing.T, e *restoredEtcd) {
		e.put(t, cleanedKeys...)
		fillUp(t, e.Client, "/filler/", 256<<10)
	}})
	r.copied(t)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring, "waiting for the etcd of b to answer: "+rpctypes.ErrNoSpace.Error())
	tellManager := func(full bool) {
		t.Helper()
		cp := r.controlPlane(t)
		datastore.TellFull(managerLatches, cp, full)
		datastore.Send(t.Context(), managerLatches, cp)
	}
	tellManager(true)
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, "Etcd b-etcd is at its quota of 2Gi")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: r.ns, Name: restoredCP + "-" + lodiav1alpha1.APIServerComponent}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Errorf("before the cleanup of the restored etcd its API server gives %v, want none", err)
	}
	deleted, err := r.etcd.Delete(t.Context(), "/filler/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	_, compacted := r.etcd.Compact(t.Context(), deleted.Header.GetRevision(), clientv3.WithCompactPhysical())
	_, defragmented := r.etcd.Defragment(t.Context(), r.etcd.Endpoints()[0])
	_, disarmed := r.etcd.AlarmDisarm(t.Context(), &clientv3.AlarmMember{})
	if err := errors.Join(compacted, defragmented, disarmed); err != nil {
		t.Fatal(err)
	}
	tellManager(false)
	r.cleanedUp(t)
}

func TestTheSamplerTellsOfAFullEtcdUntilAnAnswerSaysOtherwise(t *testing.T) {
	t.Parallel()
	member := testetcd.Start(t, testetcd.Config{QuotaBackendBytes: 1 << 20})
	c := etcdClient(t, member.ClientURL)
	fillUp(t, c, "/full/", 256<<10)
	cp, etcd := sampledControlPlane("told", "uid-told")
	r, _ := sampler(cp, etcd)
	pass := func(endpoint, recorded string, full, sends bool) {
		t.Helper()
		cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionDatastoreReady, Reason: recorded}}
		r.Cache, r.EtcdClient = fakeCache(cp, etcd), dialURL(endpoint)
		sent, over := make(chan bool), make(chan struct{})
		go func() {
			select {
			case <-datastore.Told(r.Latches):
				sent <- true
			case <-over:
				sent <- false
			}
		}()
		samplePass(t, r, client.ObjectKeyFromObject(cp))
		close(over)
		if got, woke := r.Latches.Full(cp), <-sent; got != full || woke != sends {
			t.Errorf("under the condition %s a pass at %s told full: %t, and the builder: %t, want %t and %t", recorded, endpoint, got, woke, full, sends)
		}
	}
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, true, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, true, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonSpaceExceeded, true, false)
	pass(unreachable.String(), lodiav1alpha1.ReasonSpaceExceeded, true, false)
	if _, err := c.AlarmDisarm(t.Context(), &clientv3.AlarmMember{}); err != nil {
		t.Fatal(err)
	}
	pass(member.ClientURL, lodiav1alpha1.ReasonSpaceExceeded, false, true)
	pass(member.ClientURL, lodiav1alpha1.ReasonReady, false, false)
}
