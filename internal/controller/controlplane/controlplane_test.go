// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	version   = "v1.38.1"
	revisionA = "v1.0.0+0123456789abcdef"
	revisionB = "v1.1.0+fedcba9876543210"
)

var k8s client.WithWatch

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the tests of the builder's pass")
	env := buildertest.Start(testenv.Options{})
	k8s = env.Client
	if err := buildertest.Node(context.Background(), k8s, "node", "192.0.2.10"); err != nil {
		env.Fatal("node", err)
	}
	os.Exit(env.Finish(m.Run()))
}

func TestAPassOverWhatAWholePassWroteMovesNothing(t *testing.T) {
	stays := func(*testing.T, *lodiav1alpha1.ControlPlane) {}
	for _, row := range []struct {
		name     string
		start    func(*testing.T) *lodiav1alpha1.ControlPlane
		revision string
		change   func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"a tenant that waits for its etcd", func(t *testing.T) *lodiav1alpha1.ControlPlane { return controlPlane(t) }, revisionA, stays},
		{"a tenant that runs", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) }, revisionA, stays},
		{"a release that waits for its window", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t, closedWindow) }, revisionB, stays},
		{"a release in its slot", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) }, revisionB, stays},
		{"a new patch version", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) }, revisionA, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.38.2" })
			buildertest.TakeUp(t, k8s, cp)
		}},
		{"an edit that Tenant and Health have not taken up", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) }, revisionA, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.38.2" })
		}},
		{"a Deployment that is gone", func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) }, revisionA, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := row.start(t)
			row.change(t, cp)
			b := operatorAt(k8s, row.revision)
			buildertest.Decide(t, b, cp)
			mustPass(t, b, cp)
			written := get(t, cp)
			mustPass(t, b, cp)
			if after := get(t, cp); after.ResourceVersion != written.ResourceVersion {
				t.Errorf("the second whole pass of a process wrote\n%+v over\n%+v", after.Status, written.Status)
			}
		})
	}
}

func TestNoPartActsWhereTheDecisionIsAllOfThePass(t *testing.T) {
	for _, row := range []struct {
		name     string
		revision string
		change   func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"a grant", revisionB, func(*testing.T, *lodiav1alpha1.ControlPlane) {}},
		{"a pause", revisionA, pause},
		{"a deletion during a pause", revisionA, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			pause(t, cp)
			startDeletion(t, cp)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
			row.change(t, cp)
			var requests testenv.Requests
			mustPass(t, operatorAt(requests.Writes(k8s), row.revision), cp)
			if sent := requests.Take(); !slices.Equal(sent, []string{"patch status of ControlPlane dev"}) {
				t.Errorf("the pass sent %q, want one write of the status alone", sent)
			}
		})
	}
}

func TestAPassEndsWhereAPauseOrADeletionHasComeOrGoneSinceItsRead(t *testing.T) {
	for _, row := range []struct {
		name     string
		paused   bool
		revision string
		change   func(*testing.T, *lodiav1alpha1.ControlPlane)
		acts     bool
	}{
		{"a pause before the first write", false, revisionB, pause, false},
		{"a deletion before the first write", false, revisionB, startDeletion, false},
		{"the end of a pause before the first write", true, revisionB, unpause, false},
		{"a pause before the last write", false, revisionA, pause, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
			if row.paused {
				pause(t, cp)
			}
			changed := false
			var requests testenv.Requests
			mustPass(t, operatorAt(requests.Writes(atItsSecondRead(func() {
				changed = true
				row.change(t, cp)
			})), row.revision), cp)
			sent := requests.Take()
			if acts := len(sent) > 0; !changed || acts != row.acts || slices.Contains(sent, "patch status of ControlPlane dev") {
				t.Errorf("changed at its write: %t, and the pass sent %q, want no write of the status, and requests of its parts: %t", changed, sent, row.acts)
			}
		})
	}
}

func TestAPassOverAPausedOrDeletedTenantKeepsTheRecordOfARestoredMember(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane){"paused": pause, "deleted": startDeletion} {
		t.Run(name, func(t *testing.T) {
			cp := ran(t)
			buildertest.Report(t, k8s, cp, "test/memberRestore", map[string]any{"memberRestore": map[string]any{
				"member": "dev-etcd-0", "detectionTime": "2026-12-01T10:00:00Z", "from": string(lodiav1alpha1.MemberRestoreFromSnapshots),
			}})
			change(t, cp)
			before := get(t, cp)
			mustPass(t, operatorAt(k8s, revisionA), cp)
			after := get(t, cp)
			if after.ResourceVersion == before.ResourceVersion || !equality.Semantic.DeepEqual(after.Status.MemberRestore, before.Status.MemberRestore) {
				t.Errorf("the pass left memberRestore %+v of %+v, want it kept by a write of the status", after.Status.MemberRestore, before.Status.MemberRestore)
			}
		})
	}
}

func TestTheFirstPassOverANewTenantSendsItsFinalizerAndItsTargetAlone(t *testing.T) {
	cp := controlPlane(t)
	var requests testenv.Requests
	mustPass(t, operatorAt(requests.Writes(k8s), revisionA), cp)
	if sent := requests.Take(); !slices.Equal(sent, []string{"patch ControlPlane dev", "patch status of ControlPlane dev"}) {
		t.Errorf("the first pass sent %q, want the finalizer and then the target", sent)
	}
	expectRevisions(t, cp, revisionA, "")
	if finalizers := get(t, cp).Finalizers; !slices.Equal(finalizers, []string{lodiav1alpha1.DatastoreFinalizer}) {
		t.Errorf("the finalizers are %q, want the datastore's", finalizers)
	}
}

func TestANewTenantPausedOrDeletedSinceItsReadGetsNoFinalizerAndThePassGoesByThat(t *testing.T) {
	for _, row := range []struct {
		reason string
		change func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{lodiav1alpha1.ReasonPaused, pause},
		{lodiav1alpha1.ReasonDeleting, startDeletion},
	} {
		t.Run(row.reason, func(t *testing.T) {
			cp := controlPlane(t)
			var requests testenv.Requests
			mustPass(t, operatorAt(requests.Writes(atItsSecondRead(func() { row.change(t, cp) })), revisionA), cp)
			if sent := requests.Take(); !slices.Equal(sent, []string{"patch status of ControlPlane dev"}) {
				t.Errorf("the pass sent %q, want one write of the status alone", sent)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionProgressing); c.Reason != row.reason {
				t.Errorf("Progressing is %+v, want %s", c, row.reason)
			}
		})
	}
}

func TestThePassThatFindsTheFirstReadyMemberWritesTheDeployments(t *testing.T) {
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "builder-first-member"},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi")}},
	}
	if err := k8s.Create(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		name    string
		through func(*testing.T) client.WithWatch
		fails   func(error) bool
	}{
		{"and marks the Etcd", func(*testing.T) client.WithWatch { return k8s }, nil},
		{"while the Etcd refuses the mark", refusingTheEtcd, apistatus.Refused},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.DatastoreClassName = class.Name })
			b := operatorAt(k8s, revisionA)
			buildertest.Decide(t, b, cp)
			for range 2 {
				mustPass(t, b, cp)
				if d := deployment(t, cp, lodiav1alpha1.APIServerComponent); d != nil {
					t.Fatal("the API server's Deployment is written before a member of etcd was ready")
				}
				if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonProvisioning {
					t.Fatalf("DatastoreReady is %+v, want it Provisioning", c)
				}
				if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
					t.Fatalf("APIServerReady is %+v, want False WaitingForDatastore", c)
				}
			}
			testenv.Eventually(t, func() error { return druidtest.Serve(t.Context(), k8s, cp.Namespace, cp.Name) })

			var requests testenv.Requests
			if _, err := pass(t.Context(), operatorAt(requests.Writes(row.through(t)), revisionA), cp); row.fails == nil && err != nil || row.fails != nil && !row.fails(err) {
				t.Errorf("the pass returned %v", err)
			}
			expectDeploymentsAndOneStatus(t, requests.Take())
			if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionTrue {
				t.Errorf("DatastoreReady is %+v, want True", c)
			}
		})
	}
}

func TestThePassThatFindsARestoreCompleteWritesTheDeployments(t *testing.T) {
	cp := controlPlane(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "backup"}}
	})
	keys := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name), Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
		},
		Data: map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte(`{"apiVersion":"apiserver.config.k8s.io/v1","kind":"EncryptionConfiguration","resources":[{"resources":["secrets"],` +
			`"providers":[{"secretbox":{"keys":[{"name":"key-1","secret":"` + base64.StdEncoding.EncodeToString(make([]byte, 32)) + `"}]}}]}]}`)},
	}
	if err := k8s.Create(t.Context(), keys); err != nil {
		t.Fatal(err)
	}
	var requests testenv.Requests
	b := operatorAt(requests.Writes(k8s), revisionA)
	b.Datastore.EtcdClient = func(ctx context.Context, _ *etcddruid.Store) (*clientv3.Client, error) {
		c := clientv3.NewCtxClient(ctx)
		c.KV = cleanedUp{marker: 7}
		return c, nil
	}
	buildertest.Certify(t, b, cp)
	runOthers(t, cp)
	buildertest.Decide(t, b, cp)
	mustPass(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonRestoring || deployment(t, cp, lodiav1alpha1.APIServerComponent) != nil {
		t.Fatalf("DatastoreReady is %+v, want it Restoring, and no Deployment of the API server", c)
	}

	if err := druidtest.SnapshotLeases(t.Context(), k8s, cp.Namespace, cp.Name, &druidtest.Saved{At: time.Now(), Revision: 7}, nil); err != nil {
		t.Fatal(err)
	}
	requests.Take()
	mustPass(t, b, cp)
	expectDeploymentsAndOneStatus(t, requests.Take())
	if get(t, cp).Status.Restore == (lodiav1alpha1.RestoreStatus{}) {
		t.Error("the restore is not on record after the pass that finds it complete")
	}
}

func TestTheDeploymentsGoOnWhateverBecomesOfAnEtcdThatHasServed(t *testing.T) {
	stays := func(*testing.T, *lodiav1alpha1.ControlPlane) {}
	refused := func(t *testing.T, b *controlplane.Reconciler) { b.Client = refusingTheEtcd(t) }
	for _, row := range []struct {
		name    string
		change  func(*testing.T, *lodiav1alpha1.ControlPlane)
		through func(*testing.T, *controlplane.Reconciler)
		fails   func(error) bool
		status  metav1.ConditionStatus
		message string
	}{
		{"it is refused", stays, refused, apistatus.Refused, metav1.ConditionTrue, "has quorum"},
		{"its claims cannot be listed", stays, func(_ *testing.T, b *controlplane.Reconciler) {
			b.Datastore.Reader = unlisted("PersistentVolumeClaimList")
		}, apierrors.IsServiceUnavailable, metav1.ConditionTrue, "has quorum"},
		{"no member of it is ready", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			buildertest.SetQuorum(t, k8s, cp, false)
		}, nil, nil, metav1.ConditionFalse, "has 0 of 1 members ready"},
		{"a Secret that it mounts is missing, and it refuses the next certificates", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			buildertest.DeleteSecret(t, k8s, cp, contract.EtcdCertificateSecretName(cp.Name, contract.EtcdServerRole, 1))
		}, refused, apistatus.Refused, metav1.ConditionFalse, "Secrets Etcd dev-etcd mounts do not exist"},
		{"it is being deleted", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			holdEtcd(t, cp)
			if err := k8s.Delete(t.Context(), etcdOf(t, cp)); err != nil {
				t.Fatal(err)
			}
		}, nil, nil, metav1.ConditionFalse, "Etcd dev-etcd is being deleted"},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
				cp.Spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("700"))}}}
			})
			buildertest.TakeUp(t, k8s, cp)
			row.change(t, cp)
			b := operatorAt(k8s, revisionA)
			if row.through != nil {
				row.through(t, b)
			}
			if _, err := pass(t.Context(), b, cp); row.fails == nil && err != nil || row.fails != nil && !row.fails(err) {
				t.Errorf("the pass returned %v", err)
			}
			if command := deployment(t, cp, lodiav1alpha1.ControllerManagerComponent).Spec.Template.Spec.Containers[0].Command; !slices.Contains(command, "--terminated-pod-gc-threshold=700") {
				t.Errorf("the controller manager runs %q, want the edit in it", command)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Status != row.status || !strings.Contains(c.Message, row.message) {
				t.Errorf("DatastoreReady is %+v, want %s with %q", c, row.status, row.message)
			}
		})
	}
}

func TestNoDeploymentIsWrittenBesideTheEtcdOfAnother(t *testing.T) {
	cp := controlPlane(t)
	b := operatorAt(k8s, revisionA)
	buildertest.Certify(t, b, cp)
	runOthers(t, cp)
	etcd := etcdOf(t, cp)
	etcd.OwnerReferences[0].UID = "another"
	if err := k8s.Update(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	mustPass(t, b, cp)
	for _, component := range buildertest.Components {
		if deployment(t, cp, component) != nil {
			t.Errorf("the Deployment of %s is written beside the Etcd of another ControlPlane", component)
		}
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
		t.Errorf("APIServerReady is %+v, want False WaitingForDatastore", c)
	}
}

func TestASlotIsKeptWhileAnEtcdRollsThatTheCacheLacks(t *testing.T) {
	cp := ran(t)
	slot := func() *metav1.Time {
		t.Helper()
		if m := get(t, cp).Status.Maintenance; m != nil {
			return m.SlotAcquireTime
		}
		return nil
	}
	release := operatorAt(k8s, revisionB)
	for range 2 {
		mustPass(t, release, cp)
	}
	buildertest.SetAddons(t, k8s, cp, version, revisionB)
	buildertest.RollOut(t, k8s, cp)
	mustPass(t, release, cp)
	if slot() == nil {
		t.Fatal("the tenant has no slot while its etcd rolls")
	}

	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(cp.Name), Namespace: cp.Namespace}}
	if err := k8s.Patch(t.Context(), etcd, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"`+lodiav1alpha1.ControlPlaneLabel+`":null}}}`)), client.FieldOwner("kubectl-label")); err != nil {
		t.Fatal(err)
	}
	mustPass(t, operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if etcd, ok := obj.(*druidv1alpha1.Etcd); ok && err == nil && etcd.Labels[lodiav1alpha1.ControlPlaneLabel] == "" {
			return apierrors.NewNotFound(druidv1alpha1.Resource("etcds"), key.Name)
		}
		return err
	}}), revisionB), cp)
	if slot() == nil {
		t.Errorf("status.maintenance is %+v, want the slot kept while the etcd rolls", get(t, cp).Status.Maintenance)
	}

	if err := druidtest.Serve(t.Context(), k8s, cp.Namespace, cp.Name); err != nil {
		t.Fatal(err)
	}
	mustPass(t, release, cp)
	if since := slot(); since != nil {
		t.Errorf("the tenant keeps the slot of %s once its etcd has rolled", since)
	}
}

type fleetLists struct{}

func TestASlotThatTheEndOfAPassFindsGoesToOneOfTwoTenants(t *testing.T) {
	both := make(chan struct{})
	var counted atomic.Int32
	b := operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			err := c.List(ctx, list, opts...)
			lists, meets := ctx.Value(fleetLists{}).(*int)
			if _, fleet := list.(*lodiav1alpha1.ControlPlaneList); err != nil || !fleet || !meets {
				return err
			}
			if *lists++; *lists != 2 {
				return nil
			}
			if counted.Add(1) == 2 {
				close(both)
			}
			select {
			case <-both:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}), revisionB)
	b.Decider.MaxConcurrentRollouts = 1
	tenants := []*lodiav1alpha1.ControlPlane{ran(t), ran(t)}
	for _, cp := range tenants {
		d := deployment(t, cp, lodiav1alpha1.APIServerComponent)
		d.Status.ReadyReplicas, d.Status.AvailableReplicas = 0, 0
		if err := k8s.Status().Update(t.Context(), d); err != nil {
			t.Fatal(err)
		}
		mustPass(t, operatorAt(k8s, revisionA), cp)
		mustPass(t, b, cp)
		expectRevisions(t, cp, revisionA, revisionA)
	}
	for _, cp := range tenants {
		buildertest.RollOut(t, k8s, cp)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ends := make(chan error, len(tenants))
	for _, cp := range tenants {
		go func() {
			_, err := pass(context.WithValue(ctx, fleetLists{}, new(int)), b, cp)
			ends <- err
		}()
	}
	for range tenants {
		if err := <-ends; err != nil {
			t.Error(err)
		}
	}
	first, second := tenants[0], tenants[1]
	if get(t, first).Status.Target.OperatorRevision != revisionB {
		first, second = second, first
	}
	if err := expectProgressing(t, first, revisionB, lodiav1alpha1.ReasonMaintaining); err != nil {
		t.Error(err)
	}
	if err := expectProgressing(t, second, revisionA, lodiav1alpha1.ReasonFleetLimit); err != nil {
		t.Error(err)
	}
}

func TestAFleetThatCannotBeReadStopsNoPart(t *testing.T) {
	unread := unlisted("ControlPlaneList")
	for _, row := range []struct {
		name   string
		client client.WithWatch
		reader client.Reader
	}{
		{"in the cache", unread, k8s},
		{"at the API server, after a grant without an answer", k8s, unread},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
			b := operatorAt(row.client, revisionB)
			b.Reader = row.reader
			buildertest.Drive(b)
			grantUnanswered(t, b, cp)
			for range 2 {
				if _, err := pass(t.Context(), b, cp); !apierrors.IsServiceUnavailable(err) {
					t.Errorf("a pass that cannot read the fleet returned %v, want the injected error", err)
				}
			}
			if deployment(t, cp, lodiav1alpha1.SchedulerComponent) == nil {
				t.Error("the scheduler's Deployment is not made again while the fleet cannot be read")
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionFalse || c.Message != "kube-scheduler has 0 of 1 replicas ready" {
				t.Errorf("APIServerReady is %+v, want the new Deployment counted", c)
			}
			if target := get(t, cp).Status.Target; target.OperatorRevision != revisionA {
				t.Errorf("status.target is %+v, want no grant without the fleet", target)
			}
		})
	}
}

func TestAChangeThatHasToWaitAfterAllHoldsUpNoPartOnceThatIsWritten(t *testing.T) {
	for _, row := range []struct {
		name   string
		answer error
		writes int
		acts   bool
	}{
		{"written, and what the parts find changes the same condition again", nil, 2, true},
		{"refused", apierrors.NewConflict(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), "dev", errors.New("injected")), 1, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			var first func() error
			var requests testenv.Requests
			b := operatorAt(requests.Writes(interceptor.NewClient(k8s, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if first != nil {
						err := first()
						if first = nil; err != nil {
							return err
						}
					}
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			})), revisionB)
			b.Reader = unlisted("ControlPlaneList")
			buildertest.Drive(b)
			grantUnanswered(t, b, cp)
			waits := func() {
				t.Helper()
				if _, err := pass(t.Context(), b, cp); !apierrors.IsServiceUnavailable(err) {
					t.Errorf("a pass that cannot read the fleet under the fence returned %v, want the injected error", err)
				}
			}
			waits()
			requests.Take()
			first = func() error {
				remove(t, cp, lodiav1alpha1.SchedulerComponent)
				return row.answer
			}
			b.Decider.MaxConcurrentRollouts++
			waits()
			sent := requests.Take()
			writes := len(slices.DeleteFunc(slices.Clone(sent), func(sent string) bool { return sent != "patch status of ControlPlane dev" }))
			if acts := deployment(t, cp, lodiav1alpha1.SchedulerComponent) != nil; writes != row.writes || acts != row.acts {
				t.Errorf("the pass sent %q, want %d writes of the status, and the scheduler's Deployment made again: %t", sent, row.writes, row.acts)
			}
		})
	}
}

func TestAPartThatFailsOrHangsLeavesTheNextItsTimeAndTheStatusItsWrite(t *testing.T) {
	for _, row := range []struct {
		name string
		err  error
	}{
		{"it fails", apierrors.NewServiceUnavailable("injected")},
		{"it hangs until its deadline", context.DeadlineExceeded},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
				cp.Spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("700"))}}}
			})
			buildertest.TakeUp(t, k8s, cp)
			until := map[string]time.Time{}
			b := operatorAt(applying(t, func(ctx context.Context, kind, _ string) error {
				until[kind], _ = ctx.Deadline()
				if kind == "Service" {
					return row.err
				}
				return nil
			}), revisionA)
			var left time.Duration
			b.PKI.Reader = interceptor.NewClient(k8s, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.SecretList); ok {
					deadline, _ := ctx.Deadline()
					left = time.Until(deadline)
				}
				return c.List(ctx, list, opts...)
			}})
			if result, err := pass(t.Context(), b, cp); !errors.Is(err, row.err) || result != (ctrl.Result{}) {
				t.Errorf("the pass returned %+v, %v, want %v without a time", result, err, row.err)
			}
			if exposes, stores, deploys := until["Service"], until["Etcd"], until["Deployment"]; exposes.IsZero() || !stores.After(exposes) || !deploys.After(stores) {
				t.Errorf("the Services had time until %s, the Etcd until %s and the Deployments until %s, want each part a deadline of its own", exposes, stores, deploys)
			}
			if left < 50*time.Second {
				t.Errorf("the run over the certificates had %s left when it listed the Secrets, want a minute of its own", left)
			}
			if flags := deployment(t, cp, lodiav1alpha1.ControllerManagerComponent).Spec.Template.Spec.Containers[0].Command; !slices.Contains(flags, "--terminated-pod-gc-threshold=700") {
				t.Errorf("the controller manager runs %q, want the edit written", flags)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionProgressing); c.ObservedGeneration != 2 {
				t.Errorf("Progressing is %+v, want it written at generation 2", c)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionTrue || c.ObservedGeneration != 1 {
				t.Errorf("APIServerReady is %+v, want True at generation 1, the last one taken up whole", c)
			}
		})
	}
}

func TestTheDryRunsOfAHeldPassHaveADeadlineOfTheirOwnAfterItsLastWrite(t *testing.T) {
	cp := ran(t, closedWindow)
	d := deployment(t, cp, lodiav1alpha1.SchedulerComponent)
	d.Status.ReadyReplicas, d.Status.AvailableReplicas = 0, 0
	if err := k8s.Status().Update(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	mustPass(t, operatorAt(k8s, revisionA), cp)
	until := map[bool][]time.Time{}
	b := operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			deadline, _ := ctx.Deadline()
			dry := len((&client.ApplyOptions{}).ApplyOptions(opts).DryRun) > 0
			until[dry] = append(until[dry], deadline)
			return c.Apply(ctx, obj, opts...)
		},
	}), revisionB)
	buildertest.Decide(t, b, cp)
	remove(t, cp, lodiav1alpha1.ControllerManagerComponent)
	mustPass(t, b, cp)
	expectRevisions(t, cp, revisionA, revisionA)
	if deployment(t, cp, lodiav1alpha1.ControllerManagerComponent) == nil {
		t.Fatal("the held pass did not write the Deployment that is missing")
	}
	written, tried := until[false], until[true]
	if len(tried) == 0 || !slices.MinFunc(tried, time.Time.Compare).After(slices.MaxFunc(written, time.Time.Compare)) {
		t.Errorf("the writes had time until %s and the dry runs until %s, want the dry runs a later deadline of their own", written, tried)
	}
}

func TestAConditionHasTheWordsOfTheLastRefusalAndAnErrorWithoutOneWritesNothing(t *testing.T) {
	for _, row := range []struct {
		name   string
		err    func(try int) error
		quoted bool
	}{
		{"a refusal", func(try int) error {
			return apierrors.NewForbidden(appsv1.Resource("deployments"), "dev-kube-scheduler", fmt.Errorf("denied by request %d", try))
		}, true},
		{"no answer", func(try int) error { return apierrors.NewServiceUnavailable(fmt.Sprintf("request %d", try)) }, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			tries := 0
			b := operatorAt(applying(t, func(_ context.Context, kind, name string) error {
				if kind != "Deployment" || name != "dev-kube-scheduler" {
					return nil
				}
				tries++
				return row.err(tries)
			}), revisionA)
			fails := func() *lodiav1alpha1.ControlPlane {
				t.Helper()
				if _, err := pass(t.Context(), b, cp); err == nil {
					t.Error("the pass returned no error")
				}
				return get(t, cp)
			}
			written := fails()
			fails()
			after := fails()
			ready, last := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady), row.err(tries).Error()
			switch {
			case tries < 3:
				t.Errorf("3 passes tried %d times", tries)
			case row.quoted && !strings.HasSuffix(ready.Message, last):
				t.Errorf("after %d tries APIServerReady says %q, want it to end with %q", tries, ready.Message, last)
			case !row.quoted && after.ResourceVersion != written.ResourceVersion:
				t.Errorf("after %d tries the status is\n%+v, want what the first wrote\n%+v", tries, after.Status, written.Status)
			}
		})
	}
}

func TestAConditionThatAnotherControllerWritesDuringAPassSurvivesIt(t *testing.T) {
	lost := metav1.Condition{Type: lodiav1alpha1.ConditionControllersLeading, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonSchedulerNotLeading, Message: "Lease kube-system/kube-scheduler has no holder"}
	fromAnotherProcess := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
		buildertest.SetCondition(t, k8s, cp, lost.Type, lost.Status, lost.Reason, lost.Message)
	}
	whileThePartsAct := func(t *testing.T, write func()) client.WithWatch {
		return applying(t, func(_ context.Context, kind, _ string) error {
			if kind == "Deployment" {
				write()
			}
			return nil
		})
	}
	for _, row := range []struct {
		name   string
		write  func(*testing.T, *lodiav1alpha1.ControlPlane)
		during func(t *testing.T, write func()) client.WithWatch
		passes int
	}{
		{"while the parts act", fromAnotherProcess, whileThePartsAct, 1},
		{"while the parts act, unseen by the cache", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			w := statuswrite.Writer{Client: k8s, Manager: "lodia.io/health"}
			if _, err := statuswrite.Write(t.Context(), w, get(t, cp), func(next *lodiav1alpha1.ControlPlane) {
				seen := lost
				seen.ObservedGeneration = next.Generation
				meta.SetStatusCondition(&next.Status.Conditions, seen)
			}); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T, write func()) client.WithWatch {
			var first *lodiav1alpha1.ControlPlane
			return interceptor.NewClient(whileThePartsAct(t, write), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				cp, ok := obj.(*lodiav1alpha1.ControlPlane)
				if ok && first != nil {
					first.DeepCopyInto(cp)
					return nil
				}
				err := c.Get(ctx, key, obj, opts...)
				if ok {
					first = cp.DeepCopy()
				}
				return err
			}})
		}, 1},
		{"after the write at the end of the pass has read the object", fromAnotherProcess, func(_ *testing.T, write func()) client.WithWatch {
			reads := 0
			return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				err := c.Get(ctx, key, obj, opts...)
				if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
					if reads++; reads == 2 {
						write()
					}
				}
				return err
			}})
		}, 2},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Maintenance = buildertest.ClosedWindow() })
			buildertest.TakeUp(t, k8s, cp)
			written := false
			var requests testenv.Requests
			b := operatorAt(requests.Writes(row.during(t, func() {
				if !written {
					written = true
					row.write(t, cp)
				}
			})), revisionA)
			for range row.passes {
				mustPass(t, b, cp)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionControllersLeading); !written || c.Status != metav1.ConditionFalse || c.Message != lost.Message {
				t.Errorf("ControllersLeading is %+v, want what the other controller wrote", c)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonSchedulerNotLeading {
				t.Errorf("Ready is %+v after %d passes, want False %s", c, row.passes, lodiav1alpha1.ReasonSchedulerNotLeading)
			}
			patches := slices.DeleteFunc(requests.Take(), func(sent string) bool { return sent != "patch status of ControlPlane dev" })
			if len(patches) != row.passes {
				t.Errorf("the builder patched the status %d times in %d passes, want once in each", len(patches), row.passes)
			}
		})
	}
}

func TestAPassWhoseObjectIsReplacedMeanwhileWritesNothingToTheOther(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprintf("made again: %t", again), func(t *testing.T) {
			cp := ran(t)
			replaced := false
			b := operatorAt(applying(t, func(_ context.Context, kind, _ string) error {
				if kind != "Deployment" || replaced {
					return nil
				}
				replaced = true
				removeTenant(t, cp)
				if again {
					create(t, cp.Namespace)
				}
				return nil
			}), revisionA)
			mustPass(t, b, cp)
			if !replaced {
				t.Fatal("the pass sent no Deployment")
			}
			if again && !equality.Semantic.DeepEqual(get(t, cp).Status, lodiav1alpha1.ControlPlaneStatus{}) {
				t.Errorf("the new object has the status %+v of the one before", get(t, cp).Status)
			}
		})
	}
}

func TestANewLeaderKeepsARefusalThatItHasNotTriedAndNoReleasePassesOverIt(t *testing.T) {
	scheduler := func(err error) func(*testing.T, *controlplane.Reconciler) {
		return func(t *testing.T, b *controlplane.Reconciler) {
			b.Client = applying(t, func(_ context.Context, kind, name string) error {
				if kind == "Deployment" && name == "dev-kube-scheduler" {
					return err
				}
				return nil
			})
		}
	}
	unavailable := apierrors.NewServiceUnavailable("injected")
	credentials := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "builder-store", Namespace: metav1.NamespaceDefault}, Data: map[string][]byte{"accessKeyID": []byte("key"), "secretAccessKey": []byte("secret")}}
	for _, row := range []struct {
		name, conditionType, reason string
		start                       func(*testing.T) *lodiav1alpha1.ControlPlane
		refuse, unanswered          func(*testing.T, *controlplane.Reconciler)
		mend                        func(*testing.T)
	}{
		{
			"a refused Deployment", lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonRefused,
			func(t *testing.T) *lodiav1alpha1.ControlPlane { return ran(t) },
			scheduler(apierrors.NewForbidden(appsv1.Resource("deployments"), "dev-kube-scheduler", errors.New("denied by a policy"))), scheduler(unavailable),
			func(*testing.T) {},
		},
		{
			"missing credentials of the class", lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ReasonSecretNotFound,
			func(t *testing.T) *lodiav1alpha1.ControlPlane { return ranOnStoreOf(t, credentials) },
			func(t *testing.T, _ *controlplane.Reconciler) {
				if err := k8s.Delete(t.Context(), credentials.DeepCopy()); err != nil {
					t.Fatal(err)
				}
			},
			func(_ *testing.T, b *controlplane.Reconciler) {
				b.Reader = interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Secret); ok && key == client.ObjectKeyFromObject(credentials) {
						return unavailable
					}
					return c.Get(ctx, key, obj, opts...)
				}})
			},
			func(t *testing.T) {
				if err := k8s.Create(t.Context(), credentials.DeepCopy()); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := row.start(t)
			before := operatorAt(k8s, revisionA)
			row.refuse(t, before)
			if _, err := pass(t.Context(), buildertest.Drive(before), cp); err != nil && !apistatus.Refused(err) {
				t.Fatal(err)
			}
			refused := condition(t, cp, row.conditionType)
			if refused.Status != metav1.ConditionTrue || refused.Reason != row.reason {
				t.Fatalf("%s is %+v, want True %s", row.conditionType, refused, row.reason)
			}

			leader := operatorAt(k8s, revisionB)
			row.unanswered(t, leader)
			buildertest.Drive(leader)
			for range 2 {
				if _, err := pass(t.Context(), leader, cp); !apierrors.IsServiceUnavailable(err) {
					t.Errorf("a pass that gets no answer returned %v, want the injected error", err)
				}
				if c := condition(t, cp, row.conditionType); !equality.Semantic.DeepEqual(c, refused) {
					t.Errorf("%s is %+v, want it kept as %+v", row.conditionType, c, refused)
				}
				if target := get(t, cp).Status.Target; target.OperatorRevision != revisionA {
					t.Fatalf("status.target is %+v, a release over a refusal that stands", target)
				}
			}

			row.mend(t)
			mustPass(t, operatorAt(k8s, revisionB), cp)
			if err := expectProgressing(t, cp, revisionB, lodiav1alpha1.ReasonMaintaining); err != nil {
				t.Errorf("after a pass that finds the refusal gone: %v", err)
			}
		})
	}
}

func ranOnStoreOf(t *testing.T, credentials *corev1.Secret) *lodiav1alpha1.ControlPlane {
	t.Helper()
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: credentials.Name},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi")},
			Backup: lodiav1alpha1.EtcdBackup{Store: lodiav1alpha1.BackupStore{
				Provider: "S3", Bucket: "lodia-backups", SecretRef: lodiav1alpha1.SecretReference{Name: credentials.Name, Namespace: credentials.Namespace},
			}},
		},
	}
	for _, obj := range []client.Object{credentials.DeepCopy(), class} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	return ranOn(t, controlPlane(t, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.DatastoreClassName = class.Name }), class)
}

func TestADeploymentDeletedOnAHeldTenantIsMadeAgainAndBringsNoReleaseOutsideTheWindow(t *testing.T) {
	for _, component := range buildertest.Components {
		t.Run(component, func(t *testing.T) {
			cp := ran(t, closedWindow)
			b := operatorAt(k8s, revisionB)
			buildertest.Settle(t, k8s, b, cp)
			remove(t, cp, component)
			mustPass(t, b, cp)
			if deployment(t, cp, component) == nil {
				t.Fatalf("the Deployment of %s is not made again", component)
			}
			expectRevisions(t, cp, revisionA, revisionA)
			buildertest.Settle(t, k8s, b, cp)
			expectRevisions(t, cp, revisionA, revisionA)
			if err := expectProgressing(t, cp, revisionA, lodiav1alpha1.ReasonWaitingForWindow); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestTheOperatorRevisionGoesWithAGrantAndComesOnceEveryPartIsWhole(t *testing.T) {
	cp := ran(t)

	release := operatorAt(k8s, revisionB)
	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionB, "")
	buildertest.Settle(t, k8s, release, cp)
	expectRevisions(t, cp, revisionB, "")
	back := operatorAt(k8s, revisionA)
	mustPass(t, back, cp)
	expectRevisions(t, cp, revisionA, "")
	buildertest.Settle(t, k8s, back, cp)
	expectRevisions(t, cp, revisionA, revisionA)

	release = operatorAt(k8s, revisionB)
	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionB, "")
	buildertest.SetAddons(t, k8s, cp, version, revisionB)
	buildertest.Settle(t, k8s, release, cp)
	expectRevisions(t, cp, revisionB, revisionB)
	mustPass(t, operatorAt(k8s, revisionA), cp)
	expectRevisions(t, cp, revisionA, "")
}

func TestAReleaseWaitsUntilTheStatefulSetCountsEveryMemberOfEtcd(t *testing.T) {
	cp := ran(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	count := func(ready int32) {
		t.Helper()
		sts, err := druidtest.StatefulSet(t.Context(), k8s, etcdOf(t, cp))
		if err != nil {
			t.Fatal(err)
		}
		sts.Status.ReadyReplicas, sts.Status.AvailableReplicas = ready, ready
		if err := k8s.Status().Update(t.Context(), sts); err != nil {
			t.Fatal(err)
		}
	}
	release := operatorAt(k8s, revisionB)

	count(2)
	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionA, revisionA)
	if err := expectProgressing(t, cp, revisionA, lodiav1alpha1.ReasonRollingOut); err != nil {
		t.Error(err)
	}
	if c, waits := condition(t, cp, lodiav1alpha1.ConditionProgressing), "operator revision "+revisionB+" waits until every member of etcd is ready and updated"; !strings.HasSuffix(c.Message, waits) {
		t.Errorf("Progressing says %q, want it to end with %q", c.Message, waits)
	}

	count(3)
	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionB, "")
}

func TestAReleaseWaitsUntilEtcdDruidHasServedTheEtcd(t *testing.T) {
	cp := ran(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})
	edit := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"etcd":{"metrics":"extensive"}}}`))
	if err := k8s.Patch(t.Context(), etcdOf(t, cp), edit, client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
	release := operatorAt(k8s, revisionB)

	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionA, revisionA)
	if c, says := condition(t, cp, lodiav1alpha1.ConditionProgressing), "etcd: its updated members are not reported yet; operator revision "+revisionB+" waits until every member of etcd is ready and updated"; c.Message != says {
		t.Errorf("Progressing says %q, want %q", c.Message, says)
	}

	if err := druidtest.Serve(t.Context(), k8s, cp.Namespace, cp.Name); err != nil {
		t.Fatal(err)
	}
	mustPass(t, release, cp)
	expectRevisions(t, cp, revisionB, "")
}

func TestATenantThatWaitsForItsReleaseComesBackInTheTimeOfTheDecision(t *testing.T) {
	for _, row := range []struct {
		name   string
		change []func(*lodiav1alpha1.ControlPlaneSpec)
		slots  int
		after  time.Duration
	}{
		{"for its window, beside parts without a time", []func(*lodiav1alpha1.ControlPlaneSpec){balanced, closedWindow}, 1, time.Hour},
		{"for a slot of the fleet, beside a part that comes back in a minute", nil, 0, 30 * time.Second},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t, row.change...)
			b := operatorAt(k8s, revisionB)
			b.Decider.MaxConcurrentRollouts = row.slots
			buildertest.Decide(t, b, cp)
			if result, err := pass(t.Context(), b, cp); err != nil || result.RequeueAfter != row.after {
				t.Errorf("the pass returned %+v, %v, want the next one after %s", result, err, row.after)
			}
		})
	}
}

func TestAPassOnACacheBehindTheBuildersLastWriteSendsNoRequest(t *testing.T) {
	cp := controlPlane(t)
	var requests testenv.Requests
	server := requests.Server(k8s)
	b := operatorAt(server, revisionA)
	b.Reader, b.Record = server, testenv.Behind(t, cp)
	result, err := pass(t.Context(), buildertest.Drive(b), cp)
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind the builder's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func TestATenantMadeAgainUnderItsNameInheritsNoRefusal(t *testing.T) {
	for _, seen := range []bool{false, true} {
		t.Run(fmt.Sprintf("a pass finds it gone: %t", seen), func(t *testing.T) {
			cp := controlPlane(t)
			buildertest.Certify(t, operatorAt(k8s, revisionA), cp)
			runOthers(t, cp)
			buildertest.TakeUp(t, k8s, cp)
			b := operatorAt(applying(t, func(_ context.Context, kind, name string) error {
				if kind == "Deployment" && name == "dev-kube-scheduler" {
					return apierrors.NewForbidden(appsv1.Resource("deployments"), name, errors.New("denied by a policy"))
				}
				return nil
			}), revisionA)
			for range 3 {
				if _, err := pass(t.Context(), b, cp); err != nil && !apistatus.Refused(err) {
					t.Fatal(err)
				}
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonRefused {
				t.Fatalf("APIServerReady is %+v, want False Refused", c)
			}

			removeTenant(t, cp)
			for _, written := range []client.Object{&appsv1.Deployment{}, &corev1.Service{}, &corev1.ConfigMap{}, &networkingv1.NetworkPolicy{}} {
				if err := k8s.DeleteAllOf(t.Context(), written, client.InNamespace(cp.Namespace)); err != nil {
					t.Fatal(err)
				}
			}
			if seen {
				mustPass(t, b, cp)
			}
			next := create(t, cp.Namespace)
			mustPass(t, b, next)
			mustPass(t, b, next)
			if c := condition(t, next, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonWaitingForCertificates {
				t.Errorf("APIServerReady of the new object is %+v, want False WaitingForCertificates", c)
			}
		})
	}
}

func operatorAt(c client.WithWatch, revision string) *controlplane.Reconciler {
	b := buildertest.Builder(c, k8s, revision)
	b.Parts.GatewayAPI, b.Decider.Settling = false, 0
	return buildertest.Drive(b)
}

func grantUnanswered(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	c := b.Decider.Client
	defer func() { b.Decider.Client = c }()
	b.Decider.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return apierrors.NewServiceUnavailable("injected")
		},
	})
	if _, err := pass(t.Context(), b, cp); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("a grant without an answer returned %v, want the injected error", err)
	}
}

func applying(t *testing.T, answer func(ctx context.Context, kind, name string) error) client.WithWatch {
	t.Helper()
	return interceptor.NewClient(k8s, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			sent, err := consistency.Content(obj)
			if err != nil {
				return err
			}
			if err := answer(ctx, sent.GetKind(), sent.GetName()); err != nil {
				return err
			}
			return c.Apply(ctx, obj, opts...)
		},
	})
}

func expectDeploymentsAndOneStatus(t *testing.T, sent []string) {
	t.Helper()
	written := slices.Index(sent, "patch status of ControlPlane dev")
	for _, component := range buildertest.Components {
		if applied := slices.Index(sent, "apply Deployment dev-"+component); applied < 0 || applied > written {
			t.Errorf("the pass sent %q, want the Deployment of %s before its one write of the status", sent, component)
		}
	}
	if written != len(sent)-1 {
		t.Errorf("the pass sent %q, want one write of the status, at its end", sent)
	}
}

type cleanedUp struct {
	clientv3.KV
	marker int64
}

func (e cleanedUp) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{CreateRevision: e.marker, Value: []byte(`{"backup":{"name":"backup","uid":"1"},"source":{"name":"prod","uid":"2"}}`)}}}, nil
}

func refusingTheEtcd(t *testing.T) client.WithWatch {
	return applying(t, func(_ context.Context, kind, name string) error {
		if kind == "Etcd" {
			return apierrors.NewForbidden(druidv1alpha1.Resource("etcds"), name, errors.New("denied by a policy"))
		}
		return nil
	})
}

func atItsSecondRead(change func()) client.WithWatch {
	reads := 0
	return interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				if reads++; reads == 2 {
					change()
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

func unlisted(kind string) client.WithWatch {
	return interceptor.NewClient(k8s, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		gvk, err := c.GroupVersionKindFor(list)
		if err != nil {
			return err
		}
		if gvk.Kind == kind {
			return apierrors.NewServiceUnavailable("injected")
		}
		return c.List(ctx, list, opts...)
	}})
}

func pass(ctx context.Context, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	return b.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
}

func mustPass(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if _, err := pass(t.Context(), b, cp); err != nil {
		t.Fatal(err)
	}
}

func controlPlane(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "builder-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		left := &lodiav1alpha1.ControlPlane{}
		err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns.Name, Name: "dev"}, left)
		if err == nil && len(left.Finalizers) > 0 {
			left.Finalizers = nil
			err = k8s.Update(context.Background(), left)
		}
		if err == nil {
			err = k8s.Delete(context.Background(), left)
		}
		if client.IgnoreNotFound(err) != nil {
			t.Error(err)
		}
	})
	return create(t, ns.Name, change...)
}

func create(t *testing.T, namespace string, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: namespace},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    version,
			Endpoint:   lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	for _, c := range change {
		c(&cp.Spec)
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func balanced(spec *lodiav1alpha1.ControlPlaneSpec) {
	spec.Endpoint = lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{
		Host: "203.0.113.10", Konnectivity: &lodiav1alpha1.KonnectivityLoadBalancer{Host: "203.0.113.10"},
	}}
}

func closedWindow(spec *lodiav1alpha1.ControlPlaneSpec) {
	spec.Maintenance = buildertest.ClosedWindow()
}

func ran(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return ranOn(t, controlPlane(t, change...))
}

func ranOn(t *testing.T, cp *lodiav1alpha1.ControlPlane, class ...*lodiav1alpha1.DatastoreClass) *lodiav1alpha1.ControlPlane {
	t.Helper()
	buildertest.Certify(t, operatorAt(k8s, revisionA), cp)
	runOthers(t, cp, class...)
	buildertest.TakeUp(t, k8s, cp)
	buildertest.Settle(t, k8s, operatorAt(k8s, revisionA), cp)
	expectRevisions(t, cp, revisionA, revisionA)
	return cp
}

func runOthers(t *testing.T, cp *lodiav1alpha1.ControlPlane, class ...*lodiav1alpha1.DatastoreClass) {
	t.Helper()
	buildertest.SetDatastore(t, k8s, cp, revisionA, class...)
	buildertest.SetAddons(t, k8s, cp, version, revisionA)
}

func get(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func edit(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*lodiav1alpha1.ControlPlane)) {
	t.Helper()
	fresh := get(t, cp)
	change(fresh)
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

func pause(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) })
}

func unpause(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = nil })
}

func startDeletion(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if err := k8s.Delete(t.Context(), get(t, cp), client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
		t.Fatal(err)
	}
}

func removeTenant(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = nil })
	if err := k8s.Delete(t.Context(), get(t, cp)); err != nil {
		t.Fatal(err)
	}
}

func etcdOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) *druidv1alpha1.Etcd {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
	switch err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}, etcd); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		t.Fatal(err)
	}
	return etcd
}

func holdEtcd(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	etcd := etcdOf(t, cp)
	etcd.Finalizers = []string{"test.lodia.io/hold"}
	if err := k8s.Update(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
}

func deployment(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) *appsv1.Deployment {
	t.Helper()
	d := &appsv1.Deployment{}
	switch err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}, d); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		t.Fatal(err)
	}
	return d
}

func remove(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) {
	t.Helper()
	if err := k8s.Delete(t.Context(), deployment(t, cp, component)); err != nil {
		t.Fatal(err)
	}
}

func condition(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType string) *metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(get(t, cp).Status.Conditions, conditionType)
	if c == nil {
		t.Fatalf("no %s is written", conditionType)
	}
	return c
}

func expectRevisions(t *testing.T, cp *lodiav1alpha1.ControlPlane, granted, whole string) {
	t.Helper()
	status := get(t, cp).Status
	if status.Target == nil || status.Target.OperatorRevision != granted || status.OperatorRevision != whole {
		t.Fatalf("status.target is %+v and status.operatorRevision %q, want %q granted and %q whole; Progressing is %+v",
			status.Target, status.OperatorRevision, granted, whole, meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionProgressing))
	}
}

func expectProgressing(t *testing.T, cp *lodiav1alpha1.ControlPlane, revision, reason string) error {
	t.Helper()
	status := get(t, cp).Status
	if c := meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionProgressing); status.Target.OperatorRevision != revision || c == nil || c.Reason != reason {
		return fmt.Errorf("Progressing is %+v at revision %s, want %s at %s", c, status.Target.OperatorRevision, reason, revision)
	}
	return nil
}
