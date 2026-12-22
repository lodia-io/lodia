// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
)

const failureThreshold = 3

var (
	k8s              client.WithWatch
	tenant           client.Client
	tenantKubeconfig []byte
	healthRole       *rest.Config
	managerReads     *pausedReads
)

type pausedReads struct {
	client.Client
	mu     sync.Mutex
	paused map[client.ObjectKey]int64
}

func (r *pausedReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok && ptr.Deref(cp.Spec.Paused, false) {
		r.mu.Lock()
		r.paused[key] = max(r.paused[key], cp.Generation)
		r.mu.Unlock()
	}
	return nil
}

func (r *pausedReads) pausedAt(key client.ObjectKey) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused[key]
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the health controller tests")
	env := testenv.Start(testenv.Options{})
	k8s = env.Client
	tenantCfg := env.StartSecond()
	var err error
	if tenant, err = client.New(tenantCfg, client.Options{Scheme: env.Scheme}); err != nil {
		env.Fatal("tenant client", err)
	}
	if tenantKubeconfig, err = kubeconfigOf(tenantCfg.Host, tenantCfg); err != nil {
		env.Fatal("tenant kubeconfig", err)
	}
	healthRole = env.AsController("health")
	mgr, err := newManager(env.Scheme, false)
	if err != nil {
		env.Fatal("manager", err)
	}
	managerReads = &pausedReads{Client: mgr.GetClient(), paused: map[client.ObjectKey]int64{}}
	if err := (&health.Reconciler{Client: managerReads, Reader: mgr.GetAPIReader(), Secrets: secretcache.New(mgr.GetCache(), mgr.GetAPIReader()), FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: 2 * time.Second, Clock: clock.RealClock{}}).SetupWithManager(mgr, 1); err != nil {
		env.Fatal("controller", err)
	}
	env.StartManager(mgr)
	os.Exit(env.Finish(m.Run()))
}

func newManager(scheme *runtime.Scheme, skipNameValidation bool, namespaces ...string) (ctrl.Manager, error) {
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		return nil, err
	}
	options.ReaderFailOnMissingInformer = true
	if len(namespaces) > 0 {
		for kind, byObject := range options.ByObject {
			if _, ok := kind.(*lodiav1alpha1.ControlPlane); ok {
				byObject.Namespaces = map[string]cache.Config{}
				for _, ns := range namespaces {
					byObject.Namespaces[ns] = cache.Config{}
				}
				options.ByObject[kind] = byObject
			}
		}
	}
	return ctrl.NewManager(healthRole, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: &skipNameValidation},
		Cache:      options,
	})
}

func TestReachableFollowsTheProbe(t *testing.T) {
	cp := controlPlane(t)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for Workloads to publish status.endpoint")
	})

	e := serve(t)
	publish(t, cp, e)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for PKI to write the CA bundle dev-ca-bundle")
	})

	const failures = 4
	probe := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failures, DialContext: dialService, Period: time.Hour, Timeout: 300 * time.Millisecond}
	writeBundle(t, cp, e)
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Fatal(err)
	}

	e.code.Store(http.StatusServiceUnavailable)
	for failed := 1; failed < failures; failed++ {
		reconcile(t, probe, cp)
		if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
			t.Fatalf("after %d failed probes: %v", failed, err)
		}
	}
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" answered 503"); err != nil {
		t.Fatal(err)
	}

	e.code.Store(http.StatusOK)
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Fatal(err)
	}

	e.hang.Store(true)
	for range failures {
		reconcile(t, probe, cp)
	}
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" did not answer"); err != nil {
		t.Fatal(err)
	}
}

func frozenCache(held *lodiav1alpha1.ControlPlane, lostAnswers int) client.WithWatch {
	return interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok && key == client.ObjectKeyFromObject(held) {
				held.DeepCopyInto(cp)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil || lostAnswers == 0 {
				return err
			}
			lostAnswers--
			return errors.New("the answer to the write was lost")
		},
	})
}

func TestAPassOnACacheBehindHealthsLastWriteSendsNoRequest(t *testing.T) {
	cp := controlPlane(t)
	pause(t, cp)
	updateSpec(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = []string{"test.lodia.io/keep"} })
	publish(t, cp, serve(t))
	behind := get(t, cp)
	behind.Spec.Paused = new(false)
	r := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	reconcile(t, r, cp)
	if get(t, cp).ResourceVersion == behind.ResourceVersion {
		t.Fatal("the first pass wrote no status")
	}
	var requests testenv.Requests
	r.Client, r.Reader, r.Secrets = requests.Cache(k8s, behind), requests.Server(k8s), requests.Server(k8s)
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind Health's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func TestAPassWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	cp := controlPlane(t)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for Workloads to publish status.endpoint")
	})
	pause(t, cp)
	publish(t, cp, serve(t))
	pass := func(c client.Client) (ctrl.Result, error) {
		r := &health.Reconciler{Client: c, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
		return r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	}
	if result, err := pass(testenv.Overtaken(unpaused(t, cp))); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass whose status writes conflict returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
	if result, err := pass(testenv.OvertakenOnce(unpaused(t, cp))); err != nil || result != (ctrl.Result{RequeueAfter: time.Hour}) {
		t.Errorf("a pass whose first status write alone conflicts returned %+v, %v, want the period and no error", result, err)
	}
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for PKI to write the CA bundle dev-ca-bundle"); err != nil {
		t.Error(err)
	}
}

func TestAWriteWhoseAnswerIsLostIsReadLiveInTheNextPass(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})
	pause(t, cp)
	held := get(t, cp)
	held.Spec.Paused = new(false)
	r := &health.Reconciler{Client: frozenCache(held, 1), Reader: k8s, Secrets: k8s, FailureThreshold: 1, DialContext: dialService, Period: time.Hour, Timeout: time.Second}

	e.code.Store(http.StatusServiceUnavailable)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
		t.Fatal("a pass whose status write answered an error returned none")
	}
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" answered 503"); err != nil {
		t.Fatal(err)
	}
	e.code.Store(http.StatusOK)
	if result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("the pass after a write whose answer was lost, on a cache without it, returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" answered 503"); err != nil {
		t.Errorf("the pass after a write whose answer was lost, on a cache without it: %v", err)
	}
}

func TestACABundleKeptElsewhereOrWithoutACertificateWaitsForCertificates(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	publish(t, cp, e)
	name := lodiav1alpha1.CABundleSecret.Name(cp.Name)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for PKI to write the CA bundle "+name)
	})
	foreign := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: cp.Namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "external-secrets.io/v1", Kind: "ExternalSecret", Name: "stranger", UID: "abc", Controller: new(true)}},
		},
		Data: map[string][]byte{lodiav1alpha1.CACertKey: e.bundle},
	}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	probe := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: 300 * time.Millisecond}
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "Secret "+name+" is kept by ExternalSecret stranger with UID abc"); err != nil {
		t.Fatal(err)
	}

	foreign.OwnerReferences = nil
	foreign.Data = map[string][]byte{lodiav1alpha1.CACertKey: []byte("not a certificate")}
	if err := k8s.Update(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "the CA bundle "+name+" holds no certificate"); err != nil {
		t.Fatal(err)
	}
}

func TestAPassThatChangesNothingWritesNothing(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})

	reconcile(t, &health.Reconciler{Client: noControlPlaneWrite(t, k8s), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second}, cp)
}

func TestAFailedReadLeavesTheStatus(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})

	e.code.Store(http.StatusServiceUnavailable)
	failing := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				return apierrors.NewServiceUnavailable("the API server is restarting")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	probe := &health.Reconciler{Client: noControlPlaneWrite(t, k8s), Reader: failing, Secrets: failing, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second}
	for range failureThreshold {
		if _, err := decide(t.Context(), t, probe, cp); err == nil {
			t.Fatal("a pass whose read of the CA bundle failed returned no error")
		}
	}
}

func TestAPassThatFailsAfterAFailedProbeCountsNoFailure(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})

	e.code.Store(http.StatusServiceUnavailable)
	injected := errors.New("injected: the API server did not answer")
	probe := &health.Reconciler{Client: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	for _, failed := range []struct {
		read  string
		fails func(client.ObjectKey, client.Object) bool
	}{
		{"Lodia's kubeconfig", func(key client.ObjectKey, _ client.Object) bool {
			return key.Name == lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name)
		}},
	} {
		probe.Reader = interceptor.NewClient(k8s, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if failed.fails(key, obj) {
					return injected
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		probe.Secrets = probe.Reader
		for range failureThreshold - 1 {
			if _, err := decide(t.Context(), t, probe, cp); !errors.Is(err, injected) {
				t.Fatalf("a pass whose read of %s failed returned %v, want the read's error", failed.read, err)
			}
		}
	}

	probe.Reader, probe.Secrets = k8s, k8s
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Errorf("one failed probe after passes that failed after theirs: %v", err)
	}
}

func TestAPassThatFailsKeepsTheCountOfFailedProbes(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})
	pause(t, cp)
	e.code.Store(http.StatusServiceUnavailable)
	probe := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	reconcile(t, probe, cp)
	injected := errors.New("injected")
	probe.Reader = interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name) {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	probe.Secrets = probe.Reader
	probe.Client = unpaused(t, cp)
	if _, err := decide(t.Context(), t, probe, cp); !errors.Is(err, injected) {
		t.Fatalf("a pass whose read of Lodia's kubeconfig failed returned %v, want the read's error", err)
	}
	probe.Reader, probe.Secrets = k8s, k8s
	for range failureThreshold - 1 {
		probe.Client = unpaused(t, cp)
		reconcile(t, probe, cp)
	}
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" answered 503"); err != nil {
		t.Error(err)
	}
}

func TestAFailedStatusWriteAfterAFailedProbeCountsNoFailure(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Fatal(err)
	}
	pause(t, cp)
	writeKubeconfig(t, cp, tenantKubeconfig)

	e.code.Store(http.StatusServiceUnavailable)
	injected := errors.New("injected: the status write failed")
	probe := &health.Reconciler{Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	probe.Client = interceptor.NewClient(unpaused(t, cp), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return injected
		},
	})
	for range failureThreshold - 1 {
		if _, err := decide(t.Context(), t, probe, cp); !errors.Is(err, injected) {
			t.Fatalf("a pass whose status write failed returned %v, want the write's error", err)
		}
	}
	probe.Client = unpaused(t, cp)
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Errorf("one failed probe after passes whose status write failed: %v", err)
	}
}

func TestAFailedProbeOfAReachableThatIsNotTrueIsAFailure(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	e.code.Store(http.StatusServiceUnavailable)
	publish(t, cp, e)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for PKI to write the CA bundle dev-ca-bundle")
	})
	probe := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	writeBundle(t, cp, e)
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "api: "+e.url+" answered 503"); err != nil {
		t.Error(err)
	}
}

func TestASuccessfulProbeClearsTheCountInAPassThatFails(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered())
	})
	probe := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	e.code.Store(http.StatusServiceUnavailable)
	for range failureThreshold - 1 {
		reconcile(t, probe, cp)
	}
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Fatal(err)
	}
	e.code.Store(http.StatusOK)
	injected := errors.New("injected")
	probe.Reader = interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name) {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	probe.Secrets = probe.Reader
	if _, err := decide(t.Context(), t, probe, cp); !errors.Is(err, injected) {
		t.Fatalf("a pass whose read of Lodia's kubeconfig failed returned %v, want the read's error", err)
	}
	probe.Reader, probe.Secrets = k8s, k8s
	e.code.Store(http.StatusServiceUnavailable)
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Errorf("one failed probe after a 200: %v", err)
	}
}

func TestAPassOverATenantThatHangsEverywhereHoldsItsWorkerForOneTimeout(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	publish(t, cp, e)
	writeBundle(t, cp, e)
	setAccess(t, cp)
	writeKubeconfig(t, cp, tenantKubeconfig)
	const timeout = 500 * time.Millisecond
	r := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: blackHole, Period: time.Hour, Timeout: timeout, Clock: clock.RealClock{}}
	for pass := range failureThreshold + 1 {
		start := time.Now()
		reconcile(t, r, cp)
		if took := time.Since(start); took < timeout || took > timeout+300*time.Millisecond {
			t.Errorf("pass %d over a tenant that hangs on every path took %s, want its one Timeout of %s and at most 300ms more", pass+1, took.Round(time.Millisecond), timeout)
		}
	}
}

func TestAPassWhoseServiceHangsStillWaitsForAccessAndForgetsTheLeases(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	pause(t, cp)
	writeKubeconfig(t, cp, tenantKubeconfig)
	start := time.Now().Truncate(time.Second)
	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start)
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-5c4_2", start)
	var hanging atomic.Bool
	const timeout = 500 * time.Millisecond
	now := clocktesting.NewFakePassiveClock(start)
	r := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, Period: 10 * time.Second, Timeout: timeout, Clock: now,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if hanging.Load() {
				return blackHole(ctx, network, address)
			}
			return dialService(ctx, network, address)
		}}
	reconcile(t, r, cp)
	const leading = "the leader Leases of kube-controller-manager and kube-scheduler are renewed"
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading); err != nil {
		t.Fatal(err)
	}

	hanging.Store(true)
	for _, c := range []struct {
		change func()
		want   string
	}{
		{func() { setAccessAt(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, get(t, cp).Generation) }, "AccessReady is not True"},
		{func() {
			setAccess(t, cp)
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name)}}
			if err := k8s.Delete(t.Context(), secret); err != nil {
				t.Fatal(err)
			}
		}, "waiting for PKI to write dev-lodia-kubeconfig"},
	} {
		c.change()
		began := time.Now()
		r.Client = unpaused(t, cp)
		reconcile(t, r, cp)
		if took := time.Since(began); took > timeout+300*time.Millisecond {
			t.Errorf("a pass whose Service hangs took %s, want its one Timeout of %s and at most 300ms more", took.Round(time.Millisecond), timeout)
		}
		if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, c.want); err != nil {
			t.Errorf("a pass whose Service hangs: %v", err)
		}
	}

	writeKubeconfig(t, cp, tenantKubeconfig)
	r.Client = unpaused(t, cp)
	reconcile(t, r, cp)

	hanging.Store(false)
	now.SetTime(start.Add(26 * time.Second))
	r.Client = unpaused(t, cp)
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading); err != nil {
		t.Errorf("the Leases seen again after a wait while the Service hung: %v", err)
	}
}

func TestControllersLeadingFollowsTheLeaderLeases(t *testing.T) {
	cp := controlPlane(t)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True")
	})
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := &health.Reconciler{Client: k8s, Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: 5 * time.Second, Timeout: 2 * time.Second, Clock: now}
	writeKubeconfig(t, cp, tenantKubeconfig)
	removeLeases(t)
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading,
		"Lease kube-system/kube-controller-manager does not exist; Lease kube-system/kube-scheduler does not exist"); err != nil {
		t.Fatal(err)
	}

	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start)
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-5c4_2", start)
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatal(err)
	}
	now.SetTime(start.Add(24 * time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatalf("24 seconds after the last renewal, at a period of 5 seconds: %v", err)
	}
	now.SetTime(start.Add(25 * time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatalf("25 seconds after the last renewal, each lease's 15 seconds and 10 more: %v", err)
	}
	now.SetTime(start.Add(26 * time.Second))
	reconcile(t, r, cp)
	renewed := start.UTC().Format(time.RFC3339)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading,
		"Lease kube-system/kube-controller-manager of dev-kube-controller-manager-7d9_1 was last renewed "+renewed+
			"; Lease kube-system/kube-scheduler of dev-kube-scheduler-5c4_2 was last renewed "+renewed); err != nil {
		t.Fatal(err)
	}

	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start.Add(26*time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonSchedulerNotLeading,
		"Lease kube-system/kube-scheduler of dev-kube-scheduler-5c4_2 was last renewed "+renewed); err != nil {
		t.Fatal(err)
	}
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-8f1_3", start.Add(26*time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatal(err)
	}

	now.SetTime(start.Add(27 * time.Second))
	release(t, contract.SchedulerLease, start.Add(27*time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatalf("the pass after a release: %v", err)
	}
	now.SetTime(start.Add(37 * time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatalf("a pass 10 seconds after a release: %v", err)
	}
	now.SetTime(start.Add(38 * time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatalf("within the released lease's 1 second and 10 more: %v", err)
	}
	now.SetTime(start.Add(39 * time.Second))
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonSchedulerNotLeading,
		"Lease kube-system/kube-scheduler has no holder; it was last renewed "+start.Add(27*time.Second).UTC().Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
}

func TestAFailedLeaseReadKeepsControllersLeading(t *testing.T) {
	cp := controlPlane(t)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	pause(t, cp)
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: 10 * time.Second, Timeout: 2 * time.Second, Clock: now}
	writeKubeconfig(t, cp, tenantKubeconfig)
	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start)
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-5c4_2", start)
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, "the leader Leases of kube-controller-manager and kube-scheduler are renewed"); err != nil {
		t.Fatal(err)
	}

	unreachable, err := kubeconfigOf("https://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	writeKubeconfig(t, cp, unreachable)
	now.SetTime(start.Add(time.Hour))
	r.Client = noControlPlaneWrite(t, unpaused(t, cp))
	reconcile(t, r, cp)
	r.Client = unpaused(t, cp)

	writeKubeconfig(t, cp, tenantKubeconfig)
	reconcile(t, r, cp)
	renewed := start.UTC().Format(time.RFC3339)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading,
		"Lease kube-system/kube-controller-manager of dev-kube-controller-manager-7d9_1 was last renewed "+renewed+
			"; Lease kube-system/kube-scheduler of dev-kube-scheduler-5c4_2 was last renewed "+renewed); err != nil {
		t.Fatalf("after a failed read, the leases unchanged since they were first seen: %v", err)
	}
}

func TestAKeptConditionIsWrittenAtTheObjectsGeneration(t *testing.T) {
	cp := controlPlane(t)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	pause(t, cp)
	writeKubeconfig(t, cp, tenantKubeconfig)
	start := time.Now().Truncate(time.Second)
	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start)
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-5c4_2", start)
	r := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: 10 * time.Second, Timeout: 2 * time.Second, Clock: clocktesting.NewFakePassiveClock(start)}
	reconcile(t, r, cp)
	const leading = "the leader Leases of kube-controller-manager and kube-scheduler are renewed"
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Fatal(err)
	}
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading); err != nil {
		t.Fatal(err)
	}

	e.code.Store(http.StatusServiceUnavailable)
	unreachable, err := kubeconfigOf("https://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	writeKubeconfig(t, cp, unreachable)
	changed := get(t, cp)
	changed.Spec.Paused = nil
	changed.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
			return err
		}
		return expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading)
	})
}

func TestControllersLeadingWaitsForAccessReadyAtAnyGeneration(t *testing.T) {
	cp := controlPlane(t)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for PKI to write dev-lodia-kubeconfig")
	})
	pause(t, cp)
	start := time.Now().Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := &health.Reconciler{Client: unpaused(t, cp), Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: 10 * time.Second, Timeout: 2 * time.Second, Clock: now}
	writeKubeconfig(t, cp, tenantKubeconfig)
	renew(t, contract.ControllerManagerLease, "dev-kube-controller-manager-7d9_1", start)
	renew(t, contract.SchedulerLease, "dev-kube-scheduler-5c4_2", start)
	reconcile(t, r, cp)
	const leading = "the leader Leases of kube-controller-manager and kube-scheduler are renewed"
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading); err != nil {
		t.Fatal(err)
	}

	changed := get(t, cp)
	stale := changed.Generation
	changed.Spec.Paused = nil
	changed.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading)
	})
	now.SetTime(start.Add(26 * time.Second))
	r.Client = k8s
	reconcile(t, r, cp)
	renewed := start.UTC().Format(time.RFC3339)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading,
		"Lease kube-system/kube-controller-manager of dev-kube-controller-manager-7d9_1 was last renewed "+renewed+
			"; Lease kube-system/kube-scheduler of dev-kube-scheduler-5c4_2 was last renewed "+renewed); err != nil {
		t.Fatalf("the Leases seen before the change: %v", err)
	}

	setAccessAt(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, stale)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True")
	})
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True"); err != nil {
		t.Fatal(err)
	}
	setAccessAt(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, stale)
	reconcile(t, r, cp)
	if err := expectLeading(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonLeading, leading); err != nil {
		t.Fatalf("the Leases seen again after the wait: %v", err)
	}
}

type endpoint struct {
	*httptest.Server
	readyz
	url          string
	konnectivity string
	bundle       []byte
	ca           *certs.Certificate
	service      *service
}

func (e *endpoint) answered() string {
	return e.url + " answered 200, and " + e.konnectivity + " completed a TLS handshake"
}

func serve(t *testing.T) *endpoint {
	t.Helper()
	ca, err := certs.NewCA("health-test-ca", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	e := &endpoint{ca: ca}
	e.code.Store(http.StatusOK)
	e.Server = unstartedReadyz(t, ca, &e.readyz, certs.Profile{IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}})
	e.StartTLS()
	t.Cleanup(e.Close)
	e.url = "https://" + e.Listener.Addr().String() + "/readyz"
	if e.bundle, err = certs.CertPEM(ca.Cert); err != nil {
		t.Fatal(err)
	}
	return e
}

func writeBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, e *endpoint) {
	t.Helper()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.CABundleSecret.Name(cp.Name), Namespace: cp.Namespace},
		Data:       map[string][]byte{lodiav1alpha1.CACertKey: e.bundle},
	}
	if err := k8s.Create(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
}

func publish(t *testing.T, cp *lodiav1alpha1.ControlPlane, e *endpoint) {
	t.Helper()
	e.service = serveService(t, cp, e.ca)
	e.konnectivity = serveTLS(t, e.ca)
	publishEndpoint(t, cp, e.Listener.Addr().String(), e.konnectivity, "")
}

func controlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return controlPlaneWith(t, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}})
}

func controlPlaneWith(t *testing.T, endpoint lodiav1alpha1.Endpoint) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return controlPlaneIn(t, namespace(t), endpoint)
}

func namespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "health-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func controlPlaneIn(t *testing.T, ns string, endpoint lodiav1alpha1.Endpoint) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.0",
			Endpoint:   endpoint,
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func isControlPlane(obj client.Object) bool {
	_, typed := obj.(*lodiav1alpha1.ControlPlane)
	return typed || obj.GetObjectKind().GroupVersionKind().Kind == "ControlPlane"
}

func noControlPlaneWrite(t *testing.T, c client.WithWatch) client.WithWatch {
	t.Helper()
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResource: func(c client.WithWatch, name string) client.SubResourceClient {
			t.Errorf("the pass wrote the ControlPlane's %s", name)
			return c.SubResource(name)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if isControlPlane(obj) {
				t.Errorf("the pass updated ControlPlane %s", obj.GetName())
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if isControlPlane(obj) {
				t.Errorf("the pass patched ControlPlane %s", obj.GetName())
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			var typed metav1.TypeMeta
			if err := json.Unmarshal(raw, &typed); err != nil {
				t.Fatal(err)
			}
			if typed.Kind == "ControlPlane" {
				t.Error("the pass applied a ControlPlane")
			}
			return c.Apply(ctx, obj, opts...)
		},
	})
}

type reconciler interface {
	Reconcile(context.Context, ctrl.Request) (ctrl.Result, error)
}

func decide(ctx context.Context, t *testing.T, r reconciler, cp *lodiav1alpha1.ControlPlane) (result ctrl.Result, err error) {
	t.Helper()
	testenv.Eventually(t, func() error {
		result, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err == nil && result.RequeueAfter == consistency.Stale {
			return errors.New("the pass found its copy of the ControlPlane behind the server's")
		}
		return nil
	})
	return result, err
}

func reconcile(t *testing.T, r *health.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	result, err := decide(t.Context(), t, r, cp)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != r.Period {
		t.Errorf("requeue after %s, want the probe period %s", result.RequeueAfter, r.Period)
	}
}

func get(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func expect(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason, message string) error {
	t.Helper()
	fresh := get(t, cp)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReachable)
	if c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != fresh.Generation {
		return fmt.Errorf("Reachable is %+v, want %s %s %q at generation %d", c, status, reason, message, fresh.Generation)
	}
	return nil
}

func kubeconfigOf(server string, cfg *rest.Config) ([]byte, error) {
	user := &clientcmdapi.AuthInfo{}
	cluster := &clientcmdapi.Cluster{Server: server}
	if cfg != nil {
		user.ClientCertificateData, user.ClientKeyData, cluster.CertificateAuthorityData = cfg.CertData, cfg.KeyData, cfg.CAData
	}
	return clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"tenant": cluster},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": user},
		Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
		CurrentContext: "tenant",
	})
}

func writeKubeconfig(t *testing.T, cp *lodiav1alpha1.ControlPlane, kubeconfig []byte) {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name), Namespace: cp.Namespace}}
	err := k8s.Get(t.Context(), client.ObjectKeyFromObject(secret), secret)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	secret.Data = map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfig}
	if err == nil {
		err = k8s.Update(t.Context(), secret)
	} else {
		err = k8s.Create(t.Context(), secret)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func setAccess(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	setAccessAt(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, get(t, cp).Generation)
}

func setAccessAt(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason string, generation int64) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status": map[string]any{"conditions": []any{map[string]any{
			"type": lodiav1alpha1.ConditionAccessReady, "status": string(status), "reason": reason, "message": "set by the test",
			"observedGeneration": generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
		}}},
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/access"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func removeLeases(t *testing.T) {
	t.Helper()
	for _, name := range []string{contract.ControllerManagerLease, contract.SchedulerLease} {
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: contract.LeaderElectionNamespace, Name: name}}
		if err := client.IgnoreNotFound(tenant.Delete(t.Context(), lease)); err != nil {
			t.Fatal(err)
		}
	}
}

func release(t *testing.T, name string, at time.Time) {
	t.Helper()
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: contract.LeaderElectionNamespace, Name: name}}
	if err := tenant.Get(t.Context(), client.ObjectKeyFromObject(lease), lease); err != nil {
		t.Fatal(err)
	}
	lease.Spec.HolderIdentity, lease.Spec.LeaseDurationSeconds = nil, new(int32(1))
	lease.Spec.AcquireTime, lease.Spec.RenewTime = &metav1.MicroTime{Time: at}, &metav1.MicroTime{Time: at}
	if err := tenant.Update(t.Context(), lease); err != nil {
		t.Fatal(err)
	}
}

func renew(t *testing.T, name, holder string, at time.Time) {
	t.Helper()
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: contract.LeaderElectionNamespace, Name: name}}
	err := tenant.Get(t.Context(), client.ObjectKeyFromObject(lease), lease)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	lease.Spec = coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: new(int32(15)), RenewTime: &metav1.MicroTime{Time: at}}
	if err == nil {
		err = tenant.Update(t.Context(), lease)
	} else {
		err = tenant.Create(t.Context(), lease)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func pause(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	updateSpec(t, cp, func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) })
	generation := get(t, cp).Generation
	testenv.Eventually(t, func() error {
		if read := managerReads.pausedAt(client.ObjectKeyFromObject(cp)); read < generation {
			return fmt.Errorf("the suite's manager has read the ControlPlane paused at generation %d, want %d", read, generation)
		}
		return nil
	})
}

func unpaused(t *testing.T, cp *lodiav1alpha1.ControlPlane) client.WithWatch {
	t.Helper()
	held := get(t, cp)
	held.Spec.Paused = new(false)
	return interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok && key == client.ObjectKeyFromObject(cp) {
				held.DeepCopyInto(plane)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

func expectLeading(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason, message string) error {
	t.Helper()
	fresh := get(t, cp)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionControllersLeading)
	if c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != fresh.Generation {
		return fmt.Errorf("ControllersLeading is %+v, want %s %s %q at generation %d", c, status, reason, message, fresh.Generation)
	}
	return nil
}
