// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	apiServersFirst = "the ControlPlane is being deleted: the API servers end first, within two minutes, and the Etcd goes after them"

	scale        = "patch Deployment dev-kube-apiserver"
	balancer     = "delete Service dev-kube-apiserver"
	konnectivity = "delete Service dev-konnectivity"
	label        = "patch PersistentVolumeClaim dev-etcd-dev-etcd-0"
	statusWrite  = "patch status of ControlPlane dev"
)

func TestTheEtcdOfADeletedTenantGoesOnceNoAPIServerNeedsIt(t *testing.T) {
	stays := func(*testing.T, *lodiav1alpha1.ControlPlane) {}
	counts := func(change ...func(*appsv1.DeploymentStatus)) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			buildertest.Available(t, k8s, client.ObjectKey{Namespace: cp.Namespace, Name: "dev-kube-apiserver"}, change...)
		}
	}
	for _, row := range []struct {
		name            string
		before, between func(*testing.T, *lodiav1alpha1.ControlPlane)
		after           time.Duration
		goes            bool
	}{
		{"a pod is counted", stays, counts(func(s *appsv1.DeploymentStatus) { s.Replicas = 1 }), 90 * time.Second, false},
		{"a pod ends", stays, counts(func(s *appsv1.DeploymentStatus) { s.TerminatingReplicas = new(int32(1)) }), 90 * time.Second, false},
		{"the Deployment was made a moment ago and has no status", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.APIServerComponent)
			b := operatorAt(k8s, revisionA)
			buildertest.Decide(t, b, cp)
			mustPass(t, b, cp)
		}, stays, 90 * time.Second, false},
		{"a person deletes the Deployment in the foreground, and no pod is counted", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), deployment(t, cp, lodiav1alpha1.APIServerComponent), client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
				t.Fatal(err)
			}
		}, counts(func(s *appsv1.DeploymentStatus) {
			*s = appsv1.DeploymentStatus{ObservedGeneration: s.ObservedGeneration}
		}), 90 * time.Second, false},
		{"each has ended", stays, counts(func(s *appsv1.DeploymentStatus) { s.TerminatingReplicas = new(int32(0)) }), 0, true},
		{"each has ended, on a cluster that counts none that ends", stays, counts(), 0, true},
		{"there is no Deployment", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.APIServerComponent)
		}, stays, 0, true},
		{"the last ready member is lost", stays, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			buildertest.SetQuorum(t, k8s, cp, false)
		}, 0, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			row.before(t, cp)
			b, clock := operatorWithClock(k8s)
			doom(t, b, cp)
			mustPass(t, b, cp)
			row.between(t, cp)
			clock.SetTime(clock.Now().Add(row.after))
			result, err := pass(t.Context(), b, cp)
			if err != nil {
				t.Fatal(err)
			}
			if stands := etcdOf(t, cp) != nil; stands == row.goes {
				t.Fatalf("the Etcd stands: %t, want %t", stands, !row.goes)
			}
			if row.goes {
				return
			}
			if left := 2*time.Minute - row.after; result.RequeueAfter != left {
				t.Errorf("the pass returned %+v, want the next one once two minutes are over, in %s", result, left)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonDeleting || c.Message != apiServersFirst {
				t.Errorf("DatastoreReady is %+v, want False Deleting: %s", c, apiServersFirst)
			}
		})
	}
}

func TestTheFirstPassThatActsOnADeletionDoesAllThatWaitsForNothing(t *testing.T) {
	onNodePorts := func(*lodiav1alpha1.ControlPlaneSpec) {}
	highlyAvailable := func(spec *lodiav1alpha1.ControlPlaneSpec) {
		balanced(spec)
		spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	}
	all := []string{scale, balancer, konnectivity, label, statusWrite}
	for _, row := range []struct {
		name          string
		spec          func(*lodiav1alpha1.ControlPlaneSpec)
		foreign       bool
		unanswered    string
		first, second []string
	}{
		{"behind load balancers", balanced, false, "", all, nil},
		{"on node ports", onNodePorts, false, "", []string{scale, label, statusWrite}, nil},
		{"the scale gets no answer", balanced, false, scale, all, []string{scale}},
		{"a Service gets no answer", balanced, false, balancer, all, []string{balancer}},
		{"the first label of three gets no answer", highlyAvailable, false, label, []string{
			scale, balancer, konnectivity, label, "patch PersistentVolumeClaim dev-etcd-dev-etcd-1", "patch PersistentVolumeClaim dev-etcd-dev-etcd-2", statusWrite,
		}, []string{label}},
		{"the Deployment and the Services are another owner's", balanced, true, "", []string{label, "delete Etcd dev-etcd", statusWrite}, []string{"patch ControlPlane dev"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t, row.spec)
			for ordinal := range etcdOf(t, cp).Spec.Replicas {
				if err := k8s.Create(t.Context(), memberClaim(cp, ordinal)); err != nil {
					t.Fatal(err)
				}
			}
			services := &corev1.ServiceList{}
			if err := k8s.List(t.Context(), services, client.InNamespace(cp.Namespace)); err != nil {
				t.Fatal(err)
			}
			objects := []client.Object{deployment(t, cp, lodiav1alpha1.APIServerComponent)}
			for i := range services.Items {
				services.Items[i].Finalizers = []string{"service.kubernetes.io/load-balancer-cleanup"}
				objects = append(objects, &services.Items[i])
			}
			for _, object := range objects {
				if row.foreign {
					owners := object.GetOwnerReferences()
					owners[0].UID = "11111111-2222-3333-4444-555555555555"
					object.SetOwnerReferences(owners)
				}
				if err := k8s.Update(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			requests := &testenv.Requests{Answer: func(request string) error {
				if request == row.unanswered {
					return apierrors.NewServiceUnavailable("injected")
				}
				return nil
			}}
			b, _ := operatorWithClock(requests.Writes(k8s))
			doom(t, b, cp)
			requests.Take()
			for _, want := range [][]string{row.first, row.second} {
				if _, err := pass(t.Context(), b, cp); apierrors.IsServiceUnavailable(err) != (row.unanswered != "") {
					t.Errorf("the pass returned %v", err)
				}
				if sent := requests.Take(); !slices.Equal(sent, want) {
					t.Errorf("the pass sent %q, want %q", sent, want)
				}
			}
		})
	}
}

func TestAServiceThatHangsInADeletionLeavesTheEtcdsPartItsTime(t *testing.T) {
	cp := ran(t, balanced)
	if err := k8s.Create(t.Context(), memberClaim(cp, 0)); err != nil {
		t.Fatal(err)
	}
	var services, claims time.Time
	b := operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Service); ok {
				services, _ = ctx.Deadline()
				return context.DeadlineExceeded
			}
			return c.Delete(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.PersistentVolumeClaim); ok {
				claims, _ = ctx.Deadline()
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}), revisionA)
	doom(t, b, cp)
	if _, err := pass(t.Context(), b, cp); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the pass returned %v, want the Services' deadline", err)
	}
	if services.IsZero() || !claims.After(services) {
		t.Errorf("the Services had time until %s and the claims until %s, want the etcd's part a deadline of its own", services, claims)
	}
}

func TestAStatefulSetThatCannotBeReadKeepsTheEtcdOfRunningAPIServersAndItsCounts(t *testing.T) {
	cp := ran(t)
	b, _ := operatorWithClock(interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.StatefulSet); ok {
				return apierrors.NewServiceUnavailable("injected")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}))
	b.Reader = b.Client
	buildertest.Drive(b)
	doom(t, operatorAt(k8s, revisionA), cp)
	counted := get(t, cp).Status.Datastore
	if counted.ReadyReplicas == nil || *counted.ReadyReplicas != 1 {
		t.Fatalf("status.datastore is %+v, want one ready member", counted)
	}
	if _, err := pass(t.Context(), b, cp); !apierrors.IsServiceUnavailable(err) {
		t.Errorf("the pass returned %v, want the injected error", err)
	}
	if etcdOf(t, cp) == nil {
		t.Error("the Etcd went while an API server runs and nobody knows whether a member is ready")
	}
	if after := get(t, cp).Status.Datastore; !equality.Semantic.DeepEqual(after, counted) {
		t.Errorf("status.datastore is %+v, want what it was before, %+v", after, counted)
	}
}

func TestAPassOverAnEtcdThatSomebodyElseDeletedNeitherWaitsForTheAPIServersNorDeletesItAgain(t *testing.T) {
	cp := ran(t)
	holdEtcd(t, cp)
	requests := &testenv.Requests{}
	b, _ := operatorWithClock(requests.Writes(k8s))
	doom(t, b, cp)
	if err := k8s.Delete(t.Context(), etcdOf(t, cp)); err != nil {
		t.Fatal(err)
	}
	requests.Take()
	for _, want := range [][]string{{scale, statusWrite}, nil} {
		if result, err := pass(t.Context(), b, cp); err != nil || result.RequeueAfter != 0 {
			t.Errorf("the pass returned %+v, %v, want no time: the end of the Etcd brings the next one", result, err)
		}
		if sent := requests.Take(); !slices.Equal(sent, want) {
			t.Errorf("the pass sent %q, want %q", sent, want)
		}
	}
	const goes = "the ControlPlane is being deleted: the Etcd goes, then its snapshots and its claims as the class says"
	if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonDeleting || c.Message != goes {
		t.Errorf("DatastoreReady is %+v, want Deleting: %s", c, goes)
	}
}

func TestADeletionFromAStaleCacheLeavesTheAPIServerAndTheServicesOfTheNextTenantAlone(t *testing.T) {
	const next = "11111111-2222-3333-4444-555555555555"
	cp := ran(t, balanced)
	madeAnew := func(ctx context.Context, object client.Object) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(object), object); err != nil {
			return err
		}
		if err := k8s.Delete(ctx, object); err != nil {
			return err
		}
		owners := object.GetOwnerReferences()
		owners[0].UID = next
		object.SetOwnerReferences(owners)
		object.SetResourceVersion("")
		return k8s.Create(ctx, object)
	}
	b := operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if d, ok := obj.(*appsv1.Deployment); ok {
				if err := madeAnew(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: d.Namespace, Name: d.Name}}); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if service, ok := obj.(*corev1.Service); ok {
				if err := madeAnew(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: service.Namespace, Name: service.Name}}); err != nil {
					return err
				}
			}
			return c.Delete(ctx, obj, opts...)
		},
	}), revisionA)
	doom(t, b, cp)
	if _, err := pass(t.Context(), b, cp); !apierrors.IsConflict(err) {
		t.Errorf("the pass returned %v, want a conflict", err)
	}
	if d := deployment(t, cp, lodiav1alpha1.APIServerComponent); d == nil || d.OwnerReferences[0].UID != next || *d.Spec.Replicas != 1 {
		t.Errorf("the API server's Deployment is %+v, want the next tenant's with its one replica", d)
	}
	for _, name := range []string{"dev-kube-apiserver", "dev-konnectivity"} {
		service := &corev1.Service{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, service); err != nil || service.OwnerReferences[0].UID != next {
			t.Errorf("Service %s is %+v, %v, want the next tenant's", name, service.ObjectMeta, err)
		}
	}
}

func TestAScaleThatAnotherWriteOvertakesIsNoErrorAndComesBackAtOnce(t *testing.T) {
	cp := ran(t)
	requests := &testenv.Requests{Answer: func(request string) error {
		if request == scale {
			return apierrors.NewConflict(appsv1.Resource("deployments"), "dev-kube-apiserver", errors.New("the object has been modified"))
		}
		return nil
	}}
	b, _ := operatorWithClock(requests.Writes(k8s))
	doom(t, b, cp)
	if result, err := pass(t.Context(), b, cp); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("the pass returned %+v, %v, want the next one after %s and no error", result, err, consistency.Stale)
	}
}

func TestADeletionFreesTheSlotOfItsTenantBeforeItActs(t *testing.T) {
	cp := ran(t)
	requests := &testenv.Requests{}
	b := operatorAt(requests.Writes(k8s), revisionB)
	mustPass(t, b, cp)
	if maintenance := get(t, cp).Status.Maintenance; maintenance == nil || maintenance.SlotAcquireTime == nil {
		t.Fatalf("status.maintenance is %+v, want a slot", maintenance)
	}
	if err := k8s.Delete(t.Context(), get(t, cp)); err != nil {
		t.Fatal(err)
	}
	requests.Take()
	for _, want := range [][]string{{statusWrite}, {scale, statusWrite}} {
		mustPass(t, b, cp)
		if sent := requests.Take(); !slices.Equal(sent, want) {
			t.Errorf("the pass sent %q, want %q", sent, want)
		}
	}
}

func TestARefusalToEndTheAPIServersIsToldAndHoldsTheEtcdForTwoMinutes(t *testing.T) {
	for _, refused := range []string{scale, konnectivity} {
		t.Run(refused, func(t *testing.T) {
			cp := ran(t, balanced)
			tries := 0
			requests := &testenv.Requests{Answer: func(request string) error {
				if request != refused {
					return nil
				}
				tries++
				return apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
			}}
			b, clock := operatorWithClock(requests.Writes(k8s))
			doom(t, b, cp)
			var lines []string
			ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
			passes := func(after time.Duration) {
				t.Helper()
				lines = nil
				if result, err := pass(ctx, b, cp); err != nil || result.RequeueAfter != after {
					t.Errorf("the pass returned %+v, %v, want the next one after %s and no error", result, err, after)
				}
			}
			passes(time.Minute)
			_, object, _ := strings.Cut(refused, " ")
			words := apiServersFirst + "; the API server refuses Lodia's write of " + object + ": forbidden: denied by a policy"
			if c := condition(t, cp, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonDeleting || c.Message != words {
				t.Errorf("DatastoreReady is %+v, want Deleting: %s", c, words)
			}
			written := get(t, cp).ResourceVersion
			clock.SetTime(clock.Now().Add(90 * time.Second))
			passes(30 * time.Second)
			if tries != 2 || get(t, cp).ResourceVersion != written {
				t.Errorf("after %d tries the status is %+v, want 2 and what the first wrote", tries, get(t, cp).Status)
			}
			if len(lines) > 0 {
				t.Errorf("a pass whose refusal DatastoreReady has already wrote the lines %q, want none", lines)
			}
			if etcdOf(t, cp) == nil {
				t.Fatal("the Etcd went before two minutes were over")
			}
			clock.SetTime(clock.Now().Add(30 * time.Second))
			passes(time.Minute)
			if etcdOf(t, cp) != nil {
				t.Error("the Etcd stays once two minutes are over")
			}
		})
	}
}

func TestAClaimMadeDuringADeletionIsLabelled(t *testing.T) {
	for _, row := range []struct {
		name   string
		before func(*testing.T, *lodiav1alpha1.ControlPlane)
		after  time.Duration
	}{
		{"while the API servers end", func(*testing.T, *lodiav1alpha1.ControlPlane) {}, 2 * time.Minute},
		{"while the Etcd goes, which no time is set for", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.APIServerComponent)
			holdEtcd(t, cp)
		}, 0},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			row.before(t, cp)
			b, _ := operatorWithClock(k8s)
			doom(t, b, cp)
			mustPass(t, b, cp)
			claim := memberClaim(cp, 0)
			if err := k8s.Create(t.Context(), claim); err != nil {
				t.Fatal(err)
			}
			if result, err := pass(t.Context(), b, cp); err != nil || result.RequeueAfter != row.after {
				t.Errorf("the pass returned %+v, %v, want the next one after %s", result, err, row.after)
			}
			if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(claim), claim); err != nil {
				t.Fatal(err)
			}
			if claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) {
				t.Errorf("the claim carries labels %v, want the ControlPlane's UID %s", claim.Labels, cp.UID)
			}
		})
	}
}

func TestTheTwoMinutesOfADeletionBeginOnceThePauseEnds(t *testing.T) {
	cp := ran(t)
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) })
	b, clock := operatorWithClock(k8s)
	doom(t, b, cp)
	mustPass(t, b, cp)
	clock.SetTime(clock.Now().Add(time.Hour))
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = nil })
	buildertest.Decide(t, b, cp)
	if result, err := pass(t.Context(), b, cp); err != nil || result.RequeueAfter != 2*time.Minute || etcdOf(t, cp) == nil {
		t.Errorf("the first pass after an hour's pause returned %+v, %v and left the Etcd %v, want it to stay for two minutes", result, err, etcdOf(t, cp))
	}
}

func TestAPassOverATenantThatStandsWithoutItsFinalizerSendsNothing(t *testing.T) {
	cp := ran(t, balanced)
	if err := k8s.Delete(t.Context(), get(t, cp), client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
		t.Fatal(err)
	}
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		controllerutil.RemoveFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
	})
	requests := &testenv.Requests{}
	b := operatorAt(requests.Writes(k8s), revisionA)
	b.Reader = requests.Server(k8s)
	buildertest.Decide(t, buildertest.Drive(b), cp)
	requests.Take()
	mustPass(t, b, cp)
	if sent := requests.Take(); len(sent) > 0 {
		t.Errorf("the pass sent %q", sent)
	}
}

func TestWhatATenantLeavesGoesOnceOneLiveReadFindsTheTenantGone(t *testing.T) {
	const read, release, unpublish, tell = "get ControlPlane dev", "patch Secret dev-etcd-backup", "delete ConfigMap published", "patch status of CredentialRotation rotate"
	const ours, another = lodiav1alpha1.DatastoreFinalizer, "example.com/another"
	for _, row := range []struct {
		name                    string
		copied                  string
		public, rotates, stands bool
		unanswered              string
		sent                    []string
	}{
		{"nothing", "", false, false, false, "", nil},
		{"a copy of the credentials that another's finalizer alone keeps", another, false, false, false, "", nil},
		{"the copy of the credentials", ours, false, false, false, "", []string{read, release}},
		{"a public document", "", true, false, false, "", []string{read, unpublish}},
		{"a rotation", "", false, true, false, "", []string{read, tell}},
		{"all three, and the first gets no answer", ours, true, true, false, release, []string{read, release, unpublish, tell}},
		{"all three, and the live read gets no answer", ours, true, true, false, read, []string{read}},
		{"all three, of a tenant that only the cache misses", ours, true, true, true, "", []string{read}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t)
			if !row.stands {
				removeTenant(t, cp)
			}
			labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, discovery.ControlPlaneNamespaceLabel: cp.Namespace}
			var left []client.Object
			if row.copied != "" {
				left = append(left, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-backup", Namespace: cp.Namespace, Labels: labels, Finalizers: []string{row.copied}}})
			}
			if row.public {
				left = append(left, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "published", Namespace: cp.Namespace, Labels: labels}})
			}
			for _, object := range left {
				if err := k8s.Create(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			var rotation *lodiav1alpha1.CredentialRotation
			if row.rotates {
				rotation = rotate(t, cp, "rotate", lodiav1alpha1.RotationCredentialClientCA)
			}
			requests := &testenv.Requests{Answer: func(request string) error {
				if request == row.unanswered {
					return apierrors.NewServiceUnavailable("injected")
				}
				return nil
			}}
			b := operatorAt(requests.Writes(interceptor.NewClient(k8s, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
						return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), key.Name)
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})), revisionA)
			b.Reader = requests.Server(k8s)
			b.Parts.DiscoveryURL, b.Parts.DiscoveryNamespace = "https://oidc.example.com", cp.Namespace
			if _, err := pass(t.Context(), buildertest.Drive(b), cp); apierrors.IsServiceUnavailable(err) != (row.unanswered != "") {
				t.Errorf("the pass returned %v", err)
			}
			if sent := requests.Take(); !slices.Equal(sent, row.sent) {
				t.Errorf("the pass sent %q, want %q", sent, row.sent)
			}
			if row.unanswered != "" || row.stands {
				return
			}
			mustPass(t, b, cp)
			if sent := requests.Take(); len(sent) != 0 {
				t.Errorf("the next pass sent %q, want nothing left to do", sent)
			}
			if rotation != nil {
				expectTold(t, rotation, lodiav1alpha1.ReasonControlPlaneNotFound)
			}
		})
	}
}

func operatorWithClock(c client.WithWatch) (*controlplane.Reconciler, *clocktesting.FakePassiveClock) {
	b, clock := operatorAt(c, revisionA), clocktesting.NewFakePassiveClock(time.Now())
	b.Datastore.Clock = clock
	return b, clock
}

func doom(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if err := k8s.Delete(t.Context(), get(t, cp)); err != nil {
		t.Fatal(err)
	}
	buildertest.Decide(t, b, cp)
}

func memberClaim(cp *lodiav1alpha1.ControlPlane, ordinal int32) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("dev-etcd-dev-etcd-%d", ordinal), Namespace: cp.Namespace},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}
}
