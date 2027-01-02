// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	version          = "v1.38.8"
	endpointHost     = "203.0.113.10"
	apiServerPort    = 443
	konnectivityPort = 8132
	inClusterPort    = 443
	revision         = "v0.0.0-test+running"
	previous         = "v0.0.0-test+previous"
)

type dialFunc = func(ctx context.Context, network, address string) (net.Conn, error)

var (
	k8s          client.Client
	scheme       *runtime.Scheme
	managerReads *pausedReads
	dials        sync.Map
	ports        atomic.Int32
)

func unreachable(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("connection refused")
}

func dial(ctx context.Context, network, address string) (net.Conn, error) {
	if to, ok := dials.Load(address); ok {
		return to.(dialFunc)(ctx, network, address)
	}
	return unreachable(ctx, network, address)
}

type pausedReads struct {
	client.Client
	mu     sync.Mutex
	begun  map[client.ObjectKey]types.UID
	paused map[client.ObjectKey]int64
}

func (r *pausedReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		r.mu.Lock()
		defer r.mu.Unlock()
		pass := controller.ReconcileIDFromContext(ctx)
		begins := pass != r.begun[key]
		r.begun[key] = pass
		if begins && ptr.Deref(cp.Spec.Paused, false) {
			r.paused[key] = max(r.paused[key], cp.Generation)
		}
	}
	return nil
}

func (r *pausedReads) pausedAt(key client.ObjectKey) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused[key]
}

func TestMain(m *testing.M) {
	if !testenv.Available() {
		os.Exit(m.Run())
	}
	env := testenv.Start(testenv.Options{})
	if err := flag.Set("test.parallel", "16"); err != nil {
		env.Fatal("tests at once", err)
	}
	ports.Store(rand.Int32N(10000))
	k8s, scheme = env.Client, env.Scheme
	mgr := env.Manager(env.AsController("tenant"), false, operator.DiscoveryConfig{})
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		env.Fatal("records", err)
	}
	record, recording, reader := recorded()
	managerReads = &pausedReads{Client: recording, begun: map[client.ObjectKey]types.UID{}, paused: map[client.ObjectKey]int64{}}
	r := &tenant.Reconciler{
		Client:      managerReads,
		Reader:      reader,
		Record:      record,
		Secrets:     secretcache.New(mgr.GetCache(), mgr.GetAPIReader()),
		Clock:       clock.RealClock{},
		ApplyPeriod: 2 * time.Second,
		ExecImage:   execImage,
		Revision:    revision,
		Dial:        dial,
	}
	if err := r.SetupWithManager(mgr, 10); err != nil {
		env.Fatal("controller", err)
	}
	env.StartManager(mgr)
	os.Exit(env.Finish(m.Run()))
}

func TestTheFirstVisitWaitsForTheAPIServer(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-first-visit")
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer); err != nil {
			return err
		}
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess); err != nil {
			return err
		}
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})
}

func TestTheConditionsStayAsTheyWereUntilTheAPIServerTakesUpAChange(t *testing.T) {
	t.Parallel()
	cp, admin := servedTenant(t, "tenant-change")
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending)
	})
	access, applied, available := *condition(t, cp, lodiav1alpha1.ConditionAccessReady), *condition(t, cp, lodiav1alpha1.ConditionAddonsApplied), *condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable)

	setReplicas(t, cp, 3)
	written := cp.ResourceVersion
	time.Sleep(3 * time.Second)
	for _, before := range []metav1.Condition{access, applied, available} {
		if after := *condition(t, cp, before.Type); !equality.Semantic.DeepEqual(after, before) {
			t.Errorf("generation %d, which APIServerReady does not describe yet, changed %s from %+v to %+v", cp.Generation, before.Type, before, after)
		}
	}
	if cp.ResourceVersion != written {
		t.Errorf("the ControlPlane was written while APIServerReady describes generation %d of %d", condition(t, cp, lodiav1alpha1.ConditionAPIServerReady).ObservedGeneration, cp.Generation)
	}

	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound); err != nil {
			return err
		}
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending); err != nil {
			return err
		}
		if replicas := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns").Spec.Replicas; replicas == nil || *replicas != 3 {
			return fmt.Errorf("CoreDNS has %v replicas", replicas)
		}
		return nil
	})

	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer); err != nil {
			return err
		}
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess); err != nil {
			return err
		}
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})
}

func TestOnlyAConditionAtTheGenerationWaits(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-one-waits")
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})
	setReplicas(t, cp, 3)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying, cp.Generation),
	}})
	kept := []metav1.Condition{*condition(t, cp, lodiav1alpha1.ConditionAccessReady), *condition(t, cp, lodiav1alpha1.ConditionAddonsApplied)}

	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess); err != nil {
			return err
		}
		for _, before := range kept {
			if after := *condition(t, cp, before.Type); !equality.Semantic.DeepEqual(after, before) {
				return fmt.Errorf("%s went from %+v to %+v", before.Type, before, after)
			}
		}
		return nil
	})
}

func TestAWaitOnAStaleReadWritesNothingUntilTheCopyIsCurrent(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-stale")
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})
	pause(t, cp)
	pass := func(at *lodiav1alpha1.ControlPlane, reader client.Reader) error {
		r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: at}, Reader: reader, Secrets: reader, Clock: clock.RealClock{}, Revision: revision}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return err
	}
	written := cp.ResourceVersion
	if err := pass(cp.DeepCopy(), k8s); err != nil {
		t.Fatal(err)
	}
	if refresh(t, cp); cp.ResourceVersion != written {
		t.Errorf("a pass that keeps its conditions wrote the ControlPlane: resourceVersion %s, then %s", written, cp.ResourceVersion)
	}

	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying, cp.Generation-1),
	}})
	setAPIServerReady(t, cp)
	refresh(t, cp)
	stale := cp.DeepCopy()
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
	}})
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying, cp.Generation),
	}})

	refresh(t, cp)
	written = cp.ResourceVersion
	if err := pass(stale, k8s); err != nil {
		t.Fatal(err)
	}
	if refresh(t, cp); cp.ResourceVersion != written {
		t.Errorf("a pass on a read older than the server's wrote the ControlPlane: resourceVersion %s, then %s", written, cp.ResourceVersion)
	}
	if err := pass(cp.DeepCopy(), k8s); err != nil {
		t.Fatal(err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
}

func TestAPassCancelledBeforeTheTenantAnswersWritesNothing(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-cancelled")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	testenv.EventuallyWithin(t, 10*time.Second, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	refresh(t, cp)
	written := cp.ResourceVersion
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var dialed atomic.Bool
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: func(context.Context, string, string) (net.Conn, error) {
		dialed.Store(true)
		cancel()
		return nil, context.Canceled
	}}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !errors.Is(err, context.Canceled) {
		t.Errorf("the pass returned %v, want the cancellation", err)
	}
	if !dialed.Load() {
		t.Fatal("the pass never tried the tenant")
	}
	if refresh(t, cp); cp.ResourceVersion != written {
		t.Errorf("a pass cancelled before the tenant answered wrote the ControlPlane: resourceVersion %s, then %s, conditions %+v", written, cp.ResourceVersion, cp.Status.Conditions)
	}
}

func TestAnApplyTheTenantForbidsIsRefused(t *testing.T) {
	t.Parallel()
	cp, admin := servedTenant(t, "tenant-refused-apply")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	ctx := t.Context()
	editByHand(t, admin, configMaps)
	restrictOperator(t, admin, writesButConfigMaps, authorizationv1.ResourceAttributes{Resource: "configmaps", Verb: "patch", Namespace: "kube-system"})
	refresh(t, cp)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying, cp.Generation-1),
	}})
	refresh(t, cp)
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: dial}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apierrors.IsForbidden(err) {
		t.Errorf("a pass whose apply was refused returned %v, want the refusal", err)
	}
	if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, refusedConfigMaps(forbiddenPatch), cp.Generation-1); err != nil {
		t.Error(err)
	}
	if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending); err != nil {
		t.Error(err)
	}
}

func TestAnotherOwnersObjectStaysReportedBesideAWorkloadThatCannotBeRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-owners-rollout")
	setCoreDNS(t, cp, false)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	for _, obj := range []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"}, Data: map[string]string{"Corefile": ".:53 { forward . 9.9.9.9 }"}},
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "owners-dns"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "owners-dns"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dns", Image: "owners/coredns"}}},
				},
			},
		},
	} {
		if err := admin.Create(ctx, obj, client.FieldOwner("kubectl-create")); err != nil {
			t.Fatal(err)
		}
	}
	taken := cp.Generation
	setCoreDNS(t, cp, true)
	const others = "ConfigMap kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; Deployment kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; delete them or disable their addons"
	testenv.Eventually(t, func() error {
		return expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, others, taken)
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"", "discovery.k8s.io", rbacv1.GroupName}, Resources: []string{"*"}, Verbs: []string{"*"}},
		{APIGroups: []string{appsv1.GroupName}, Resources: []string{"deployments"}, Verbs: []string{"*"}},
		{APIGroups: []string{appsv1.GroupName}, Resources: []string{"daemonsets"}, Verbs: []string{"create", "patch", "update", "delete", "list", "watch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Group: appsv1.GroupName, Resource: "daemonsets", Verb: "get", Namespace: "kube-system"})
	refresh(t, cp)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation-1),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, cp.Generation-1),
	}})
	refresh(t, cp)
	r := &tenant.Reconciler{Client: snapshot{Client: k8s, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: dial}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apierrors.IsForbidden(err) {
		t.Errorf("a pass whose read of a DaemonSet was refused returned %v, want the refusal", err)
	}
	const agent = `DaemonSet kube-system/konnectivity-agent is refused by the tenant's API server: daemonsets.apps "konnectivity-agent" is forbidden: User "lodia:operator" cannot get resource "daemonsets" in API group "apps" in the namespace "kube-system"; `
	if err := expectAddonsApplied(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, agent+strings.ReplaceAll(agent, "konnectivity-agent", "kube-proxy")+others, cp.Generation); err != nil {
		t.Error(err)
	}
}

func TestAnApplyOfTheAddonsWithoutAnAnswerKeepsWhatWasKnownOfThem(t *testing.T) {
	t.Parallel()
	for read, namespace := range map[string]string{"lodia-inventory": "tenant-unanswered-causes", "kube-root-ca.crt": "tenant-unanswered-root-ca"} {
		cp, a, r := answeredTenant(t, namespace)
		_, stamp := clusterBundle(t, cp)
		reportControllerManagerRolledFor(t, cp, stamp)
		a.fails(http.MethodGet, "/api/v1/namespaces/kube-system/configmaps/"+read, http.StatusServiceUnavailable)
		applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAddonsAvailable, map[string]any{"conditions": []any{
			conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending, cp.Generation-1),
		}})
		for _, known := range []struct {
			status metav1.ConditionStatus
			reason string
		}{
			{metav1.ConditionTrue, lodiav1alpha1.ReasonApplied},
			{metav1.ConditionFalse, lodiav1alpha1.ReasonRefused},
			{metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere},
		} {
			setAddonsApplied(t, cp, known.status, known.reason, cp.Generation-1)
			applied, available := *condition(t, cp, lodiav1alpha1.ConditionAddonsApplied), *condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable)
			if err := passWith(t, r, cp); err == nil {
				t.Fatalf("over %s %s a pass whose read of %s got no answer succeeded", known.status, known.reason, read)
			}
			expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
			expectSame(t, cp, applied)
			expectSame(t, cp, available)
		}
	}
}

func TestAPassTheTenantAnswersReplacesAStoredCause(t *testing.T) {
	t.Parallel()
	cp, admin := servedTenant(t, "tenant-answered-causes")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	editByHand(t, admin, configMaps)
	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Resource: "configmaps", Verb: "patch", Namespace: "kube-system"})
	setAddonsApplied(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, cp.Generation)
	refresh(t, cp)
	if _, err := pass(t, cp, cp.DeepCopy(), dial, nil); err == nil {
		t.Fatal("a pass whose apply the tenant refuses succeeded")
	}
	refresh(t, cp)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused)
}

type snapshot struct {
	client.Client
	cp *lodiav1alpha1.ControlPlane
}

func (c snapshot) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		c.cp.DeepCopyInto(cp)
		cp.Spec.Paused = new(false)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c snapshot) Status() client.SubResourceWriter {
	return shaped{SubResourceWriter: c.Client.Status(), cp: c.cp}
}

type shaped struct {
	client.SubResourceWriter
	cp *lodiav1alpha1.ControlPlane
}

func (w shaped) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if err := w.SubResourceWriter.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	written, held := obj.(*lodiav1alpha1.ControlPlane), w.cp.DeepCopy()
	held.Status.Conditions, held.Status.Addons = written.Status.Conditions, written.Status.Addons
	written.Spec, written.Status = held.Spec, held.Status
	return nil
}

func TestTheTenantGetsItsObjects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := controlPlane(t, "tenant-objects")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	setAPIServerReady(t, cp)

	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending)

	inventory := inventoryOf(t, admin)
	if !slices.Contains(inventory, "ConfigMap kube-public/cluster-info") || !slices.Contains(inventory, "Deployment kube-system/coredns") {
		t.Errorf("the inventory lists %v", inventory)
	}
	for _, entry := range []string{"Role kube-public/system:konnectivity-server", "RoleBinding kube-public/system:konnectivity-server", "Role kube-public/konnectivity-agent", "RoleBinding kube-public/konnectivity-agent"} {
		if !slices.Contains(inventory, entry) {
			t.Errorf("the inventory lacks %s: %v", entry, inventory)
		}
	}
	for _, entry := range []string{"Role kube-system/konnectivity-agent", "RoleBinding kube-system/konnectivity-agent"} {
		if slices.Contains(inventory, entry) {
			t.Errorf("the inventory lists %s", entry)
		}
	}
	for _, c := range []struct {
		user, verb, namespace string
		allowed               bool
	}{
		{"system:konnectivity-server", "create", metav1.NamespacePublic, true},
		{"system:konnectivity-server", "delete", metav1.NamespacePublic, true},
		{"system:konnectivity-server", "create", metav1.NamespaceSystem, false},
		{"system:konnectivity-server", "get", metav1.NamespaceSystem, false},
		{"system:serviceaccount:kube-system:konnectivity-agent", "watch", metav1.NamespacePublic, true},
		{"system:serviceaccount:kube-system:konnectivity-agent", "list", metav1.NamespaceSystem, false},
	} {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:               c.user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Group: "coordination.k8s.io", Resource: "leases", Verb: c.verb, Namespace: c.namespace},
		}}
		if err := admin.Create(ctx, review); err != nil {
			t.Fatal(err)
		}
		if review.Status.Allowed != c.allowed {
			t.Errorf("%s may %s leases in %s: %t, want %t", c.user, c.verb, c.namespace, review.Status.Allowed, c.allowed)
		}
	}
	for _, verb := range []string{"get", "list"} {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:               "system:konnectivity-server",
			ResourceAttributes: &authorizationv1.ResourceAttributes{Group: "apps", Resource: "daemonsets", Verb: verb, Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"},
		}}
		if err := admin.Create(ctx, review); err != nil {
			t.Fatal(err)
		}
		if review.Status.Allowed != (verb == "get") {
			t.Errorf("system:konnectivity-server may %s the agents' DaemonSet: %t", verb, review.Status.Allowed)
		}
	}
	for _, entry := range inventory {
		obj := objectOf(t, admin, entry)
		if obj.GetLabels()["app.kubernetes.io/managed-by"] != "lodia" || !slices.ContainsFunc(obj.GetManagedFields(), func(f metav1.ManagedFieldsEntry) bool {
			return f.Manager == tenant.FieldManager && f.Operation == metav1.ManagedFieldsOperationApply
		}) {
			t.Errorf("%s is not applied as %s with the managed-by label", entry, tenant.FieldManager)
		}
	}

	setCoreDNS(t, cp, false)
	testenv.Eventually(t, func() error {
		if inventory := inventoryOf(t, admin); slices.ContainsFunc(inventory, func(e string) bool { return strings.Contains(e, "coredns") || strings.Contains(e, "kube-dns") }) {
			return fmt.Errorf("the inventory still lists CoreDNS: %v", inventory)
		}
		return nil
	})
	for _, gone := range []string{"Deployment kube-system/coredns", "Service kube-system/kube-dns", "ConfigMap kube-system/coredns", "ServiceAccount kube-system/coredns", "ClusterRole system:coredns", "ClusterRoleBinding system:coredns"} {
		if exists(t, admin, gone) {
			t.Errorf("%s survived disabling CoreDNS", gone)
		}
	}
	setCoreDNS(t, cp, true)
	testenv.Eventually(t, func() error {
		if !exists(t, admin, "Deployment kube-system/coredns") || !exists(t, admin, "Service kube-system/kube-dns") {
			return errors.New("CoreDNS is not back")
		}
		return nil
	})

	if err := admin.Delete(ctx, &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "kube-proxy"}}); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if !exists(t, admin, "DaemonSet kube-system/kube-proxy") {
			return errors.New("the deleted kube-proxy DaemonSet is not back")
		}
		return nil
	})

	rendered := get(t, admin, &corev1.ConfigMap{}, "kube-system", "coredns")
	corefile := rendered.Data["Corefile"]
	rendered.Data["Corefile"] = "edited by hand"
	scaled := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns")
	replicas := *scaled.Spec.Replicas
	scaled.Spec.Replicas = new(replicas + 5)
	for _, edited := range []client.Object{rendered, scaled} {
		if err := admin.Update(ctx, edited); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		if got := get(t, admin, &corev1.ConfigMap{}, "kube-system", "coredns").Data["Corefile"]; got != corefile {
			return fmt.Errorf("the Corefile is %q, want Lodia's back", got)
		}
		if got := *get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns").Spec.Replicas; got != replicas {
			return fmt.Errorf("CoreDNS has %d replicas, want Lodia's %d back", got, replicas)
		}
		return nil
	})

	for _, name := range []string{"kube-proxy", "konnectivity-agent"} {
		ds := get(t, admin, &appsv1.DaemonSet{}, "kube-system", name)
		ds.Status = appsv1.DaemonSetStatus{ObservedGeneration: ds.Generation}
		if err := admin.Status().Update(ctx, ds); err != nil {
			t.Fatal(err)
		}
	}
	coredns := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns")
	coredns.Status = appsv1.DeploymentStatus{ObservedGeneration: coredns.Generation, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	if err := admin.Status().Update(ctx, coredns); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable)
	})

	setInventory(t, admin, "not a list")
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying); err != nil {
			return err
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); !strings.Contains(c.Message, "ConfigMap kube-system/lodia-inventory cannot be read") {
			return fmt.Errorf("AddonsApplied says %q", c.Message)
		}
		return nil
	})
	if err := admin.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "lodia-inventory"}}); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
}

func TestAViewerReadsTheTenantAndChangesNothing(t *testing.T) {
	t.Parallel()
	cp, admin := servedTenant(t, "tenant-viewer")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	cases := []struct {
		attributes authorizationv1.ResourceAttributes
		allowed    bool
	}{
		{authorizationv1.ResourceAttributes{Verb: "list", Resource: "pods"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Resource: "nodes"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Resource: "namespaces"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Resource: "persistentvolumes"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Group: "storage.k8s.io", Resource: "storageclasses"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Namespace: "kube-system", Resource: "pods", Subresource: "log"}, true},
		{authorizationv1.ResourceAttributes{Verb: "get", Namespace: "kube-system", Resource: "secrets"}, false},
		{authorizationv1.ResourceAttributes{Verb: "list", Resource: "secrets"}, false},
		{authorizationv1.ResourceAttributes{Verb: "create", Namespace: "kube-system", Resource: "pods"}, false},
		{authorizationv1.ResourceAttributes{Verb: "get", Resource: "nodes", Subresource: "proxy"}, false},
		{authorizationv1.ResourceAttributes{Verb: "get", Namespace: "kube-system", Resource: "pods", Subresource: "exec"}, false},
		{authorizationv1.ResourceAttributes{Verb: "create", Namespace: "kube-system", Resource: "pods", Subresource: "exec"}, false},
		{authorizationv1.ResourceAttributes{Verb: "create", Namespace: "kube-system", Resource: "serviceaccounts", Subresource: "token"}, false},
		{authorizationv1.ResourceAttributes{Verb: "get", Group: "rbac.authorization.k8s.io", Resource: "clusterroles"}, false},
		{authorizationv1.ResourceAttributes{Verb: "impersonate", Resource: "users"}, false},
	}
	testenv.Eventually(t, func() error {
		var wrong []string
		for _, c := range cases {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
				User:               "lodia:viewer:v",
				Groups:             []string{lodiav1alpha1.KubeconfigViewersGroup, "system:authenticated"},
				ResourceAttributes: &c.attributes,
			}}
			if err := admin.Create(t.Context(), review); err != nil {
				return err
			}
			if review.Status.Allowed != c.allowed {
				wrong = append(wrong, fmt.Sprintf("%+v allowed %t, want %t", c.attributes, review.Status.Allowed, c.allowed))
			}
		}
		if len(wrong) > 0 {
			return errors.New(strings.Join(wrong, "; "))
		}
		return nil
	})
}

func setInventory(t *testing.T, c client.Client, objects string) {
	t.Helper()
	inventory := get(t, c, &corev1.ConfigMap{}, "kube-system", "lodia-inventory")
	inventory.Data["objects"] = objects
	if err := c.Update(t.Context(), inventory); err != nil {
		t.Fatal(err)
	}
}

func TestAHeldControllerManagerLeavesTheAddonsToTheRelease(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-restored", func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "prod-backup"}}
	})
	publish(t, cp)
	sealBackup(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	held := func() {
		t.Helper()
		refresh(t, cp)
		ready := conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, cp.Generation)
		unmet := fmt.Sprintf("the restore is not complete; AddonsApplied is not True for generation %d", cp.Generation)
		if cp.Spec.RestoreFrom.Release == lodiav1alpha1.RestorePending {
			unmet = "spec.restoreFrom.release is Pending; " + unmet
		}
		ready["message"] = "kube-controller-manager is held at 0 replicas until the restore is released: " + unmet
		applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{ready}})
	}
	held()
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	get(t, admin, &corev1.ConfigMap{}, "kube-public", "cluster-info")

	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.RestoreFrom.Release = lodiav1alpha1.RestoreReleased })
	held()
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); c.ObservedGeneration != 2 {
		t.Errorf("AddonsApplied names generation %d, want 2, the release edit's", c.ObservedGeneration)
	}
}

func TestAnObjectTheTenantRefusesIsReportedAndNeverLeaks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := controlPlane(t, "tenant-refused")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	setAPIServerReady(t, cp)
	setCoreDNS(t, cp, false)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-coredns"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{"apps"}, APIVersions: []string{"v1"}, Resources: []string{"deployments"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.name != 'coredns'", Message: "no CoreDNS here"}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "no-coredns"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		err := admin.Create(ctx, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "coredns"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "probe"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "probe"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "probe", Image: "probe"}}},
				},
			},
		}, client.DryRunAll)
		if err == nil {
			return errors.New("the policy does not refuse a coredns Deployment yet")
		}
		return nil
	})

	setCoreDNS(t, cp, true)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectAddonsApplied(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "Deployment kube-system/coredns is refused by the tenant's API server: "+deniedBy(policy.Name, "deployments.apps", "coredns", "no CoreDNS here"), cp.Generation)
	})
	if !exists(t, admin, "ConfigMap kube-system/coredns") || !slices.Contains(inventoryOf(t, admin), "ConfigMap kube-system/coredns") {
		t.Fatal("the objects before the refused one were not applied, or not recorded before they were")
	}

	setCoreDNS(t, cp, false)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	for _, gone := range []string{"ConfigMap kube-system/coredns", "ServiceAccount kube-system/coredns", "ClusterRole system:coredns"} {
		if exists(t, admin, gone) {
			t.Errorf("%s, applied by the pass the tenant refused, leaked", gone)
		}
	}
}

func TestARefusalOfAnObjectTheTenantHoldsKeepsAddonsAppliedTrue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-refused-update")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	taken := cp.Generation
	pause(t, cp)
	editByHand(t, admin, []string{"ConfigMap kube-system/coredns"})
	refuseConfigMap(t, admin, "coredns")

	setReplicas(t, cp, 3)
	setAPIServerReady(t, cp)
	refused := refusedConfigMap("coredns")
	r := runningOperator()
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose update the tenant refused succeeded")
	}
	if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, refused, taken); err != nil {
		t.Error(err)
	}

	if err := admin.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"}}); err != nil {
		t.Fatal(err)
	}
	setReplicas(t, cp, 4)
	setAPIServerReady(t, cp)
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass whose creation the tenant refused succeeded")
	}
	if err := expectAddonsApplied(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused, cp.Generation); err != nil {
		t.Error(err)
	}
}

func TestAPassWithARefusalLeavesItsPruneToTheNext(t *testing.T) {
	t.Parallel()
	coreDNS := []string{"ConfigMap kube-system/coredns", "Deployment kube-system/coredns", "ServiceAccount kube-system/coredns", "ClusterRole system:coredns"}
	for _, c := range []struct {
		name, refused string
		kept          []string
		refuse        func(*testing.T, *tenantClient) string
	}{
		{"an apply", refusedConfigMap("kube-proxy"), coreDNS, func(t *testing.T, admin *tenantClient) string {
			editByHand(t, admin, []string{"ConfigMap kube-system/kube-proxy"})
			refuseConfigMap(t, admin, "kube-proxy")
			return "no-kube-proxy"
		}},
		{"a prune", "ConfigMap kube-system/coredns is refused by the tenant's API server: " + deniedBy("no-delete-coredns", "configmaps", "coredns", "kept by the tenant's policy"), coreDNS[:1], func(t *testing.T, admin *tenantClient) string {
			return refuseDelete(t, admin, "coredns")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cp, admin := servedTenant(t, "tenant-refused-prune-"+strings.ReplaceAll(c.name, " ", "-"))
			testenv.Eventually(t, func() error {
				return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
			})
			taken := cp.Generation
			pause(t, cp)
			binding := c.refuse(t, admin)
			setCoreDNS(t, cp, false)
			setAPIServerReady(t, cp)
			r := runningOperator()
			if err := passWith(t, r, cp); err == nil {
				t.Fatal("a pass with a refusal succeeded")
			}
			if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, c.refused, taken); err != nil {
				t.Error(err)
			}
			listed := inventoryOf(t, admin)
			for _, entry := range coreDNS {
				if !slices.Contains(listed, entry) {
					t.Errorf("%s, which left the render, is no longer listed after a pass with a refusal", entry)
				}
			}
			for _, entry := range c.kept {
				if !exists(t, admin, entry) {
					t.Errorf("%s is pruned by a pass with a refusal", entry)
				}
			}

			if err := admin.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{ObjectMeta: metav1.ObjectMeta{Name: binding}}); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error { return passWith(t, r, cp) })
			expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
			listed = inventoryOf(t, admin)
			for _, entry := range coreDNS {
				if exists(t, admin, entry) || slices.Contains(listed, entry) {
					t.Errorf("%s is left after the first pass without a refusal", entry)
				}
			}
		})
	}
}

func TestATenantsWebhookThatFailsOrDeniesIsItsVerdict(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		hook    func(*testing.T) testenv.Hook
		refused string
	}{
		"cannot be called": {func(*testing.T) testenv.Hook { return testenv.Uncallable() }, webhookNotCalled},
		"denies with 500":  {func(t *testing.T) testenv.Hook { return testenv.Denying(t, http.StatusInternalServerError) }, webhookDenial},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cp, admin := servedTenant(t, "tenant-webhook-"+strings.ReplaceAll(name, " ", "-"))
			testenv.Eventually(t, func() error {
				return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
			})
			taken := cp.Generation
			pause(t, cp)
			editByHand(t, admin, configMaps)
			configuration := testenv.RefusingWebhook(c.hook(t), admissionregistrationv1.RuleWithOperations{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
				Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
			}, nil)
			if err := admin.Create(t.Context(), configuration); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				if err := admin.Update(t.Context(), get(t, admin, &corev1.ConfigMap{}, "kube-system", "coredns"), client.DryRunAll); err == nil {
					return errors.New("the webhook does not refuse a ConfigMap yet")
				}
				return nil
			})
			setReplicas(t, cp, 3)
			setAPIServerReady(t, cp)
			r := runningOperator()
			if err := passWith(t, r, cp); err == nil {
				t.Fatal("a pass whose ConfigMaps the tenant refused succeeded")
			}
			if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, refusedConfigMaps(func(string, string) string { return c.refused }), taken); err != nil {
				t.Error(err)
			}

			if err := admin.Delete(t.Context(), configuration); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error { return passWith(t, r, cp) })
			expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
		})
	}
}

func TestTheRolloutIsReadAfterAnApplyTheTenantRefuses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-refused-rollout")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	daemonSets := &appsv1.DaemonSetList{}
	if err := admin.List(ctx, daemonSets, client.InNamespace("kube-system")); err != nil {
		t.Fatal(err)
	}
	for _, ds := range daemonSets.Items {
		rollOut(t, admin, ds.Name)
	}
	coreDNS := func(available int32) {
		t.Helper()
		d := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns")
		d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: available, AvailableReplicas: available}
		if err := admin.Status().Update(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	coreDNS(2)
	taken := cp.Generation
	pause(t, cp)
	editByHand(t, admin, []string{"ConfigMap kube-system/coredns"})
	refuseConfigMap(t, admin, "coredns")
	setAPIServerReady(t, cp)
	r := runningOperator()
	refused := func() {
		t.Helper()
		if err := passWith(t, r, cp); err == nil {
			t.Fatal("a pass whose apply the tenant refused succeeded")
		}
		if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, refusedConfigMap("coredns"), taken); err != nil {
			t.Error(err)
		}
	}
	refused()
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable)

	coreDNS(0)
	refused()
	if c := condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable); c.Reason != lodiav1alpha1.ReasonRolloutPending || c.Message != "coredns 0 of 2 available" {
		t.Errorf("AddonsAvailable is %s %q, want RolloutPending naming CoreDNS", c.Reason, c.Message)
	}

	if err := admin.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{ObjectMeta: metav1.ObjectMeta{Name: "no-coredns"}}); err != nil {
		t.Fatal(err)
	}
	coreDNS(2)
	testenv.Eventually(t, func() error { return passWith(t, r, cp) })
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable)
}

func TestATenantThatDoesNotAnswerKeepsATrueAddonsApplied(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-unanswered")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	before := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied)

	dials.Delete(addressOf(cp))
	time.Sleep(5 * time.Second)
	if after := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); after.Status != before.Status || after.Reason != before.Reason || after.Message != before.Message || after.ObservedGeneration != before.ObservedGeneration {
		t.Fatalf("passes that could not reach the tenant changed AddonsApplied from %+v to %+v", before, after)
	}

	setDial(t, cp, admin.host)
	setReplicas(t, cp, 3)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		if replicas := get(t, admin, &appsv1.Deployment{}, "kube-system", "coredns").Spec.Replicas; replicas == nil || *replicas != 3 {
			return fmt.Errorf("CoreDNS has %v replicas", replicas)
		}
		return nil
	})
}

func TestATenantThatDoesNotAnswerAtANewGenerationKeepsWhatItDescribed(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-unanswered-generation")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending)
	})
	pause(t, cp)
	access, applied, available := *condition(t, cp, lodiav1alpha1.ConditionAccessReady), *condition(t, cp, lodiav1alpha1.ConditionAddonsApplied), *condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable)

	setReplicas(t, cp, 2)
	setAPIServerReady(t, cp)
	r := &tenant.Reconciler{Client: unpaused{k8s}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: unreachable}
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	for _, before := range []metav1.Condition{access, applied, available} {
		after := *condition(t, cp, before.Type)
		if after.Status != before.Status || after.Reason != before.Reason || after.Message != before.Message || after.ObservedGeneration != before.ObservedGeneration {
			t.Errorf("a tenant that does not answer at generation %d changed %s from %+v to %+v", cp.Generation, before.Type, before, after)
		}
	}
}

func TestATenantThatNeverAnsweredWaitsForAccess(t *testing.T) {
	t.Parallel()
	r, cp, _ := bindingOf(t, "tenant-never-answered")
	applyStatus(t, cp, tenant.FieldManager, map[string]any{})
	r.Dial = unreachable
	if err := passWith(t, r, cp); err == nil {
		t.Fatal("a pass that could not reach the tenant succeeded")
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
}

func TestASecretAnotherOwnerKeepsIsNotUsed(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "tenant-predecessor")
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	bundle := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-ca-bundle")
	own := bundle.OwnerReferences
	bundle.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "predecessor", Controller: new(true),
	}}
	if err := k8s.Update(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess); err != nil {
			return err
		}
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); err != nil {
			return err
		}
		for _, conditionType := range []string{lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied} {
			if c := condition(t, cp, conditionType); c.Message != "Secret dev-ca-bundle is controlled by ControlPlane dev (UID predecessor)" {
				return fmt.Errorf("%s says %q", conditionType, c.Message)
			}
		}
		return nil
	})

	bundle.OwnerReferences = own
	if err := k8s.Update(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding); err != nil {
			return err
		}
		return expectAddonsApplied(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True for this generation", cp.Generation)
	})
}

func TestThePruneDeletesOnlyWhatLodiaApplied(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-prune")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	if err := admin.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "precious"}}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Apply(ctx, rbacv1ac.ClusterRole("left-the-render").WithLabels(map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}), client.FieldOwner(tenant.FieldManager)); err != nil {
		t.Fatal(err)
	}
	var entries []map[string]string
	if err := json.Unmarshal([]byte(get(t, admin, &corev1.ConfigMap{}, "kube-system", "lodia-inventory").Data["objects"]), &entries); err != nil {
		t.Fatal(err)
	}
	bindings := []string{"ClusterRoleBinding lodia:operator", "ClusterRoleBinding lodia:cluster-admins", "ClusterRoleBinding lodia:kubelet-api-admins"}
	uids := map[string]types.UID{}
	for _, entry := range bindings {
		uids[entry] = objectOf(t, admin, entry).GetUID()
	}
	added := []map[string]string{
		{"group": "", "version": "v1", "kind": "ConfigMap", "namespace": "default", "name": "precious"},
		{"group": "rbac.authorization.k8s.io", "version": "v1", "kind": "ClusterRoleBinding", "name": "lodia:operator"},
		{"group": "rbac.authorization.k8s.io", "version": "v1", "kind": "ClusterRoleBinding", "name": "lodia:cluster-admins"},
		{"group": "rbac.authorization.k8s.io", "version": "v1", "kind": "ClusterRoleBinding", "name": "lodia:kubelet-api-admins"},
		{"group": "rbac.authorization.k8s.io", "version": "v1beta1", "kind": "ClusterRole", "name": "left-the-render"},
		{"group": "example.com", "version": "v1", "kind": "Widget", "namespace": "default", "name": "w"},
	}
	objects, err := json.Marshal(append(entries, added...))
	if err != nil {
		t.Fatal(err)
	}
	setInventory(t, admin, string(objects))

	testenv.Eventually(t, func() error {
		inventory := inventoryOf(t, admin)
		for _, entry := range append([]string{"ConfigMap default/precious", "ClusterRole left-the-render", "Widget default/w"}, bindings...) {
			if slices.Contains(inventory, entry) {
				return fmt.Errorf("the inventory still lists %s", entry)
			}
		}
		return nil
	})
	if exists(t, admin, "ClusterRole left-the-render") {
		t.Error("ClusterRole left-the-render, applied by Lodia and listed at a version no longer served, survived the prune")
	}
	if !exists(t, admin, "ConfigMap default/precious") {
		t.Error("ConfigMap default/precious, which Lodia never applied, was deleted")
	}
	for _, entry := range bindings {
		if uid := objectOf(t, admin, entry).GetUID(); uid != uids[entry] {
			t.Errorf("%s, which an administrator listed in the inventory, was deleted and made again", entry)
		}
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
}

func TestAnotherOwnersObjectsAreNeitherAdoptedNorPruned(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp, admin := servedTenant(t, "tenant-owners-dns")
	setCoreDNS(t, cp, false)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	corefile := ".:53 {\n    forward . 9.9.9.9\n}\n"
	for _, obj := range []client.Object{
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"}, Data: map[string]string{"Corefile": corefile}},
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "owners-dns"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "owners-dns"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dns", Image: "owners/coredns"}}},
				},
			},
		},
	} {
		if err := admin.Create(ctx, obj, client.FieldOwner("kubectl-create")); err != nil {
			t.Fatal(err)
		}
	}

	taken := cp.Generation
	setCoreDNS(t, cp, true)
	testenv.Eventually(t, func() error {
		return expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "ConfigMap kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; ServiceAccount kube-system/coredns exists and is not Lodia's: it has no field manager; Deployment kube-system/coredns exists and is not Lodia's: its field managers are kubectl-create; delete them or disable their addons", taken)
	})
	if c := condition(t, cp, lodiav1alpha1.ConditionAddonsAvailable); strings.Contains(c.Message, "coredns") {
		t.Errorf("AddonsAvailable reads the owner's Deployment: %q", c.Message)
	}
	owners := []string{"ServiceAccount kube-system/coredns", "ConfigMap kube-system/coredns", "Deployment kube-system/coredns"}
	inventory := inventoryOf(t, admin)
	for _, entry := range owners {
		if slices.Contains(inventory, entry) {
			t.Errorf("the inventory lists the owner's %s", entry)
		}
		if slices.ContainsFunc(objectOf(t, admin, entry).GetManagedFields(), func(f metav1.ManagedFieldsEntry) bool { return f.Manager == tenant.FieldManager }) {
			t.Errorf("Lodia wrote the owner's %s", entry)
		}
	}
	if got := get(t, admin, &corev1.ConfigMap{}, "kube-system", "coredns").Data["Corefile"]; got != corefile {
		t.Errorf("the owner's Corefile is %q", got)
	}
	if !exists(t, admin, "Service kube-system/kube-dns") {
		t.Error("Lodia's own CoreDNS objects were not applied beside the owner's")
	}

	setCoreDNS(t, cp, false)
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	for _, entry := range owners {
		if !exists(t, admin, entry) {
			t.Errorf("the owner's %s was deleted", entry)
		}
	}
}

func TestAnInventoryReadTheTenantRefusesIsReported(t *testing.T) {
	t.Parallel()
	cp, admin := servedTenant(t, "tenant-refuses-inventory")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts", "services", "endpoints", "secrets"}, Verbs: []string{"*"}},
		{APIGroups: []string{rbacv1.GroupName, appsv1.GroupName, "discovery.k8s.io"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Resource: "configmaps", Verb: "get", Namespace: "kube-system"})
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused); err != nil {
			return err
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); !strings.HasPrefix(c.Message, "ConfigMap kube-system/lodia-inventory is refused by the tenant's API server") {
			return fmt.Errorf("AddonsApplied says %q", c.Message)
		}
		return nil
	})
}

var writesButConfigMaps = []rbacv1.PolicyRule{
	{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"get", "list", "watch"}},
	{APIGroups: []string{""}, Resources: []string{"serviceaccounts", "services", "endpoints", "secrets"}, Verbs: []string{"*"}},
	{APIGroups: []string{rbacv1.GroupName, appsv1.GroupName, "discovery.k8s.io"}, Resources: []string{"*"}, Verbs: []string{"*"}},
	{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
}

var configMaps = []string{"ConfigMap kube-public/cluster-info", "ConfigMap kube-system/kubeadm-config", "ConfigMap kube-system/kubelet-config", "ConfigMap kube-system/kube-proxy", "ConfigMap kube-system/coredns"}

const (
	webhookNotCalled = `Internal error occurred: failed calling webhook "` + testenv.Webhook + `": failed to call webhook: Post "https://127.0.0.1:1/validate": dial tcp 127.0.0.1:1: connect: connection refused`
	webhookDenial    = `admission webhook "` + testenv.Webhook + `" denied the request: kept out by the tenant's policy`
)

func refusedConfigMaps(why func(namespace, name string) string) string {
	var named []string
	for _, entry := range configMaps[:3] {
		namespace, name, _ := strings.Cut(strings.TrimPrefix(entry, "ConfigMap "), "/")
		named = append(named, entry+" is refused by the tenant's API server: "+why(namespace, name))
	}
	return strings.Join(named, "; ") + "; 2 more objects are refused"
}

func forbiddenPatch(namespace, name string) string {
	return fmt.Sprintf(`configmaps %q is forbidden: User "lodia:operator" cannot patch resource "configmaps" in API group "" in the namespace %q`, name, namespace)
}

func deniedBy(policy, resource, name, said string) string {
	return fmt.Sprintf("%s %q is forbidden: ValidatingAdmissionPolicy '%s' with binding '%[3]s' denied request: %s", resource, name, policy, said)
}

func restrictOperator(t *testing.T, admin *tenantClient, rules []rbacv1.PolicyRule, denied authorizationv1.ResourceAttributes) func() {
	t.Helper()
	set := func(rules []rbacv1.PolicyRule, allowed bool) []rbacv1.PolicyRule {
		t.Helper()
		role := get(t, admin, &rbacv1.ClusterRole{}, "", "cluster-admin")
		before := role.Rules
		role.Rules = rules
		if err := admin.Update(t.Context(), role); err != nil {
			t.Fatal(err)
		}
		expectOperator(t, admin, denied, allowed)
		return before
	}
	whole := set(rules, false)
	return func() {
		t.Helper()
		set(whole, true)
	}
}

func expectOperator(t *testing.T, admin *tenantClient, request authorizationv1.ResourceAttributes, allowed bool) {
	t.Helper()
	testenv.Eventually(t, func() error {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: "lodia:operator", ResourceAttributes: &request}}
		if err := admin.Create(t.Context(), review); err != nil {
			return err
		}
		if review.Status.Allowed != allowed {
			return fmt.Errorf("lodia:operator may %s %s: %t, want %t", request.Verb, request.Resource, review.Status.Allowed, allowed)
		}
		return nil
	})
}

func issuer() *pki.Part {
	return &pki.Part{
		Client: k8s, Reader: k8s, Events: &events.FakeRecorder{},
		LeafLifetime: time.Hour, CALifetime: 24 * time.Hour, Clock: clock.RealClock{},
	}
}

func servedTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *tenantClient) {
	t.Helper()
	cp := controlPlane(t, namespace)
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	admin := startTenant(t, cp)
	setDial(t, cp, admin.host)
	setAPIServerReady(t, cp)
	return cp, admin
}

type tenantClient struct {
	client.Client
	host string
}

func ownPort(t *testing.T) string {
	t.Helper()
	var err error
	for range 100 {
		port := strconv.Itoa(20000 + int(ports.Add(1)%10000))
		var l net.Listener
		if l, err = net.Listen("tcp", net.JoinHostPort("127.0.0.1", port)); err == nil {
			_ = l.Close()
			return port
		}
	}
	t.Fatalf("none of a hundred ports from 20000 to 29999 is free: %v", err)
	return ""
}

func startTenant(t *testing.T, cp *lodiav1alpha1.ControlPlane) *tenantClient {
	t.Helper()
	secrets := map[string]*corev1.Secret{}
	var list corev1.SecretList
	if err := k8s.List(t.Context(), &list, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	for i := range list.Items {
		secrets[list.Items[i].Name] = &list.Items[i]
	}
	dir := t.TempDir()
	file := func(secret, key string) string {
		t.Helper()
		path := filepath.Join(dir, secret+"-"+key)
		if err := os.WriteFile(path, secrets[secret].Data[key], 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	clientCA, err := certs.Parse(secrets["dev-cakey-client"].Data["tls.crt"], secrets["dev-cakey-client"].Data["tls.key"])
	if err != nil {
		t.Fatal(err)
	}
	env := &envtest.Environment{UseExistingCluster: new(false), ControlPlaneStartTimeout: time.Minute}
	env.ControlPlane.Etcd = &envtest.Etcd{URL: &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", ownPort(t))}}
	api := env.ControlPlane.GetAPIServer()
	api.Address, api.Port = "127.0.0.1", ownPort(t)
	api.Authn = &tenantAuthn{api: api, clientCA: clientCA, clusterCA: secrets["dev-ca-bundle"].Data["ca.crt"], bundle: file("dev-client-ca", "ca.crt")}
	saKey := file("dev-sa-keys", "signing.key")
	api.Configure().
		Set("tls-cert-file", file("dev-apiserver-serving", "tls.crt")).
		Set("tls-private-key-file", file("dev-apiserver-serving", "tls.key")).
		Set("requestheader-client-ca-file", file("dev-front-proxy-ca", "ca.crt")).
		Set("requestheader-allowed-names", "front-proxy-client").
		Set("requestheader-username-headers", "X-Remote-User").
		Set("requestheader-group-headers", "X-Remote-Group").
		Set("requestheader-extra-headers-prefix", "X-Remote-Extra-").
		Set("service-account-signing-key-file", saKey).
		Set("service-account-key-file", saKey).
		Set("service-cluster-ip-range", string(cp.Spec.Networking.ServiceCIDRs[0])).
		Set("endpoint-reconciler-type", "none")
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return &tenantClient{Client: admin, host: cfg.Host}
}

type tenantAuthn struct {
	api       *envtest.APIServer
	clientCA  *certs.Certificate
	clusterCA []byte
	bundle    string
}

func (a *tenantAuthn) Configure(_ string, args *envtest.Arguments) error {
	args.Set("client-ca-file", a.bundle)
	return nil
}

func (a *tenantAuthn) Start() error {
	a.api.CA = a.clusterCA
	return nil
}

func (a *tenantAuthn) Stop() error {
	return nil
}

func (a *tenantAuthn) AddUser(user envtest.User, base *rest.Config) (*rest.Config, error) {
	c, err := a.clientCA.Issue(certs.Profile{CommonName: user.Name, Organizations: user.Groups, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		return nil, err
	}
	out := rest.CopyConfig(base)
	if out.CertData, err = certs.CertPEM(c.Cert); err != nil {
		return nil, err
	}
	out.KeyData, err = certs.KeyPEM(c.Key)
	return out, err
}

func dialTo(t *testing.T, host string) dialFunc {
	t.Helper()
	u, err := url.Parse(host)
	if err != nil {
		t.Fatal(err)
	}
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, u.Host)
	}
}

func addressOf(cp *lodiav1alpha1.ControlPlane) string {
	return "dev-kube-apiserver." + cp.Namespace + ".svc:443"
}

func setDial(t *testing.T, cp *lodiav1alpha1.ControlPlane, host string) {
	t.Helper()
	dials.Store(addressOf(cp), dialTo(t, host))
	t.Cleanup(func() { dials.Delete(addressOf(cp)) })
}

func controlPlane(t *testing.T, namespace string, change ...func(*lodiav1alpha1.ControlPlane)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	if k8s == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: namespace + "-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    version,
			Endpoint:   lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: endpointHost}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	for _, c := range change {
		c(cp)
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func sealBackup(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	b := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: cp.Spec.RestoreFrom.BackupRef.Name, Namespace: cp.Namespace},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "source"}},
	}
	if err := k8s.Create(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "sealed", ObservedGeneration: b.Generation})
	if err := k8s.Status().Update(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	keys := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.BackupEncryptionConfigSecretName(b.Name), Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(b, lodiav1alpha1.GroupVersion.WithKind("Backup"))}},
		Immutable:  new(true),
		Data: map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n  - secretbox:\n      keys:\n      - name: key-1\n        secret: " +
			base64.StdEncoding.EncodeToString(make([]byte, 32)) + "\n")},
	}
	if err := k8s.Create(t.Context(), keys); err != nil {
		t.Fatal(err)
	}
}

func writeCertificates(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	refresh(t, cp)
	if answered := r.Answer(t.Context(), cp, cp.Status.Endpoint, pki.Seen{NoEtcdYet: true}, &pki.Memory{}); answered.Err != nil {
		t.Fatal(answered.Err)
	}
}

func applyStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, manager string, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	testenv.Adopt(t, k8s, cp, manager)
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(manager), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func publish(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setTarget(t, cp, version, revision)
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": endpointHost, "port": int64(apiServerPort)},
		"konnectivity": map[string]any{"host": endpointHost, "port": int64(konnectivityPort)},
		"inCluster":    map[string]any{"host": endpointHost, "port": int64(inClusterPort)},
	}})
}

func setTarget(t *testing.T, cp *lodiav1alpha1.ControlPlane, to, rev string) {
	t.Helper()
	applyStatus(t, cp, "test/target", map[string]any{"target": map[string]any{"version": to, "operatorRevision": rev}})
}

func setAPIServerReady(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	refresh(t, cp)
	applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, cp.Generation)}})
}

func conditionAt(conditionType string, status metav1.ConditionStatus, reason string, generation int64) map[string]any {
	return map[string]any{
		"type":               conditionType,
		"status":             string(status),
		"reason":             reason,
		"message":            "",
		"observedGeneration": generation,
		"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}
}

func appliedAtTheGeneration(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	refresh(t, cp)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
		conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation),
		conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, cp.Generation),
	}})
	refresh(t, cp)
}

func setCoreDNS(t *testing.T, cp *lodiav1alpha1.ControlPlane, enabled bool) {
	t.Helper()
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		if cp.Spec.Addons == nil {
			cp.Spec.Addons = &lodiav1alpha1.Addons{}
		}
		if cp.Spec.Addons.CoreDNS == nil {
			cp.Spec.Addons.CoreDNS = &lodiav1alpha1.CoreDNS{}
		}
		cp.Spec.Addons.CoreDNS.Enabled = &enabled
	})
	setAPIServerReady(t, cp)
}

func setReplicas(t *testing.T, cp *lodiav1alpha1.ControlPlane, replicas int32) {
	t.Helper()
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		if cp.Spec.Addons == nil {
			cp.Spec.Addons = &lodiav1alpha1.Addons{}
		}
		if cp.Spec.Addons.CoreDNS == nil {
			cp.Spec.Addons.CoreDNS = &lodiav1alpha1.CoreDNS{}
		}
		cp.Spec.Addons.CoreDNS.Replicas = replicas
	})
}

func pause(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	update(t, cp, paused)
	testenv.Eventually(t, func() error {
		if read := managerReads.pausedAt(client.ObjectKeyFromObject(cp)); read < cp.Generation {
			return fmt.Errorf("the suite's manager has begun a pass over the ControlPlane paused at generation %d, want %d", read, cp.Generation)
		}
		return nil
	})
}

func update(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*lodiav1alpha1.ControlPlane)) {
	t.Helper()
	err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		refresh(t, cp)
		change(cp)
		err := k8s.Update(ctx, cp)
		return err == nil, client.IgnoreNotFound(ignoreConflict(err))
	})
	if err != nil {
		t.Fatal(err)
	}
}

func ignoreConflict(err error) error {
	if apierrors.IsConflict(err) {
		return nil
	}
	return err
}

func refresh(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
}

func condition(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType string) *metav1.Condition {
	t.Helper()
	refresh(t, cp)
	c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
	if c == nil {
		return &metav1.Condition{Type: conditionType}
	}
	return c
}

func expectCondition(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType string, status metav1.ConditionStatus, reason string) error {
	t.Helper()
	c := condition(t, cp, conditionType)
	if c.Status != status || c.Reason != reason || c.ObservedGeneration != cp.Generation {
		return fmt.Errorf("%s is %s %s at generation %d (%s), want %s %s at %d", conditionType, c.Status, c.Reason, c.ObservedGeneration, c.Message, status, reason, cp.Generation)
	}
	return nil
}

func expectAddonsApplied(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason, message string, generation int64) error {
	t.Helper()
	c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied)
	if c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != generation {
		return fmt.Errorf("AddonsApplied is %s %s at generation %d (%s), want %s %s %q at %d", c.Status, c.Reason, c.ObservedGeneration, c.Message, status, reason, message, generation)
	}
	return nil
}

func refusedConfigMap(name string) string {
	return "ConfigMap kube-system/" + name + " is refused by the tenant's API server: " + deniedBy("no-"+name, "configmaps", name, "kept out by the tenant's policy")
}

func triedConfigMap(name string) string {
	return "a dry run shows that the tenant would refuse the next write of ConfigMap kube-system/" + name + ": " + deniedBy("no-"+name, "configmaps", name, "kept out by the tenant's policy")
}

func refuseConfigMap(t *testing.T, admin *tenantClient, name string) {
	t.Helper()
	refuseConfigMapIn(t, admin, metav1.NamespaceSystem, name)
}

func refuseConfigMapIn(t *testing.T, admin *tenantClient, namespace, name string) {
	t.Helper()
	ctx := t.Context()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				ResourceNames: []string{name},
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.namespace != '" + namespace + "'", Message: "kept out by the tenant's policy"}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	current := &corev1.ConfigMap{}
	testenv.Eventually(t, func() error {
		if err := admin.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, current); err != nil {
			return err
		}
		if err := admin.Update(ctx, current, client.DryRunAll); err == nil {
			return errors.New("the policy refuses no write yet")
		}
		return nil
	})
	t.Cleanup(func() {
		_ = admin.Delete(context.Background(), binding)
		_ = admin.Delete(context.Background(), policy)
	})
}

func refuseDelete(t *testing.T, admin *tenantClient, name string) string {
	t.Helper()
	ctx := t.Context()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-delete-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				ResourceNames: []string{name},
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "oldObject.metadata.namespace != 'kube-system'", Message: "kept by the tenant's policy"}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		current := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: name}}
		if err := admin.Delete(ctx, current, client.DryRunAll); err == nil {
			return errors.New("the policy does not refuse the deletion yet")
		}
		return nil
	})
	t.Cleanup(func() {
		_ = admin.Delete(context.Background(), binding)
		_ = admin.Delete(context.Background(), policy)
	})
	return binding.Name
}

func expectNow(t *testing.T, cp *lodiav1alpha1.ControlPlane, conditionType string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	if err := expectCondition(t, cp, conditionType, status, reason); err != nil {
		t.Fatal(err)
	}
}

func get[T client.Object](t *testing.T, c client.Client, obj T, namespace, name string) T {
	t.Helper()
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		t.Fatal(err)
	}
	return obj
}

func inventoryOf(t *testing.T, c client.Client) []string {
	t.Helper()
	var entries []struct{ Group, Version, Kind, Namespace, Name string }
	if err := json.Unmarshal([]byte(get(t, c, &corev1.ConfigMap{}, "kube-system", "lodia-inventory").Data["objects"]), &entries); err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.Namespace == "" {
			out = append(out, e.Kind+" "+e.Name)
		} else {
			out = append(out, e.Kind+" "+e.Namespace+"/"+e.Name)
		}
	}
	return out
}

var kinds = map[string]string{
	"ConfigMap": "v1", "Secret": "v1", "ServiceAccount": "v1", "Service": "v1", "Endpoints": "v1",
	"Deployment": "apps/v1", "DaemonSet": "apps/v1", "EndpointSlice": "discovery.k8s.io/v1",
	"ClusterRole": "rbac.authorization.k8s.io/v1", "ClusterRoleBinding": "rbac.authorization.k8s.io/v1",
	"Role": "rbac.authorization.k8s.io/v1", "RoleBinding": "rbac.authorization.k8s.io/v1",
}

func lookup(t *testing.T, c client.Client, entry string) (*unstructured.Unstructured, error) {
	t.Helper()
	kind, rest, _ := strings.Cut(entry, " ")
	namespace, name, namespaced := strings.Cut(rest, "/")
	if !namespaced {
		namespace, name = "", rest
	}
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion(kinds[kind])
	obj.SetKind(kind)
	return obj, c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, obj)
}

func objectOf(t *testing.T, c client.Client, entry string) *unstructured.Unstructured {
	t.Helper()
	obj, err := lookup(t, c, entry)
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

func exists(t *testing.T, c client.Client, entry string) bool {
	t.Helper()
	_, err := lookup(t, c, entry)
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}
