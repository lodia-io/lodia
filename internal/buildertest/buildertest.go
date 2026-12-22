// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package buildertest drives the builder of internal/controller/controlplane for the tests of its parts, and reports what the other controllers do.
// Only test files import it, so that none of it reaches a binary.
package buildertest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	SignerImage = "registry.example/lodia-signer:test"
	ExecImage   = "registry.example/lodia-exec:test"
)

// Components are those that a Deployment of its own runs.
var Components = []string{lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent, lodiav1alpha1.SchedulerComponent}

// Builder is one of the operator at revision, whose fields a test may still change.
// A manager or Drive gives it the rest.
func Builder(c client.Client, reader client.Reader, revision string) *controlplane.Reconciler {
	return &controlplane.Reconciler{
		Client: c, Reader: reader,
		Decider: &lifecycle.Decider{Clock: clock.RealClock{}, Revision: revision, MaxConcurrentRollouts: 1000, Settling: time.Minute},
		Parts: &workloads.Parts{
			SignerImage: SignerImage, ExecImage: ExecImage, GatewayAPI: true, Revision: revision,
			Network: egress.Default(), Resources: operator.DefaultConfig().Defaults.Resources,
		},
	}
}

// Drive gives b what SetupWithManager gives it, for a test that calls its passes itself.
func Drive(b *controlplane.Reconciler) *controlplane.Reconciler {
	b.Decider.Client, b.Decider.Reader, b.Decider.Manager = b.Client, b.Reader, controlplane.FieldManager
	b.Parts.Client, b.Parts.Reader, b.Parts.Manager = b.Client, b.Reader, controlplane.FieldManager
	return b
}

// Decisions decides and writes as the builder does, and has no part act.
type Decisions struct {
	*lifecycle.Decider
	Rollouts func(context.Context, *lodiav1alpha1.ControlPlane) (map[string]workloads.Rollout, error)
}

func (d *Decisions) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	again, _, err := d.pass(ctx, req.NamespacedName)
	return ctrl.Result{RequeueAfter: again}, err
}

func (d *Decisions) pass(ctx context.Context, key client.ObjectKey) (again time.Duration, moved bool, err error) {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := d.Get(ctx, key, cp); err != nil {
		return 0, false, err
	}
	rollouts, err := d.Rollouts(ctx, cp)
	if err != nil {
		return 0, false, err
	}
	decision, unread := d.Decide(ctx, cp, rollouts)
	if decision == nil {
		return 0, false, unread
	}
	moved = decision.Moves(cp)
	err = d.Write(ctx, cp, func(*lodiav1alpha1.ControlPlane) {}, decision)
	return decision.Again, moved, errors.Join(unread, err)
}

// Standing has the Deployments of cp as its status counts them, all of the operator revision that its addons report.
func Standing(_ context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]workloads.Rollout, error) {
	components, addons := ptr.Deref(cp.Status.Components, lodiav1alpha1.ComponentsStatus{}), ptr.Deref(cp.Status.Addons, lodiav1alpha1.AddonsStatus{})
	out := map[string]workloads.Rollout{}
	for component, status := range map[string]lodiav1alpha1.ComponentStatus{
		lodiav1alpha1.APIServerComponent:         components.APIServer.ComponentStatus,
		lodiav1alpha1.ControllerManagerComponent: components.ControllerManager,
		lodiav1alpha1.SchedulerComponent:         components.Scheduler,
	} {
		if status != (lodiav1alpha1.ComponentStatus{}) {
			out[component] = workloads.Rollout{Revision: addons.OperatorRevision, Count: status.RolloutCount}
		}
	}
	return out, nil
}

// Decide has b decide until that moves nothing, so that its next pass acts, and returns the ControlPlane.
func Decide(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	decisions := &Decisions{Decider: b.Decider, Rollouts: b.Parts.Rollouts}
	testenv.Eventually(t, func() error {
		switch _, moved, err := decisions.pass(t.Context(), client.ObjectKeyFromObject(cp)); {
		case err != nil:
			return err
		case moved:
			return errors.New("the last decision moved the status")
		}
		return nil
	})
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := b.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

// ClosedWindow opens in two hours, so a tenant that runs whole takes no other revision on its own.
func ClosedWindow() *lodiav1alpha1.Maintenance {
	at := func(d time.Duration) string { return time.Now().UTC().Add(d).Format("15:04") }
	return &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: at(2 * time.Hour), End: at(3 * time.Hour)}}
}

// Report writes fields of cp's status as owner.
func Report(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, owner string, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	testenv.Adopt(t, c, cp, owner)
	if err := c.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(owner), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

// SetCondition reports a condition at the object's generation.
func SetCondition(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, conditionType string, status metav1.ConditionStatus, reason, message string) {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	since := metav1.Now()
	if stored := meta.FindStatusCondition(fresh.Status.Conditions, conditionType); stored != nil && stored.Status == status {
		since = stored.LastTransitionTime
	}
	Report(t, c, cp, "test/"+conditionType, map[string]any{"conditions": []any{map[string]any{
		"type":               conditionType,
		"status":             string(status),
		"reason":             reason,
		"message":            message,
		"observedGeneration": fresh.Generation,
		"lastTransitionTime": since.UTC().Format(time.RFC3339),
	}}})
}

// ReadOnce are the Secrets that a component reads once, so that their data hash rolls it.
var ReadOnce = []lodiav1alpha1.Secret{lodiav1alpha1.CABundleSecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.KonnectivityServerSecret}

// SetSecret writes a Secret as PKI leaves it, without a data hash where hash is empty.
func SetSecret(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, s lodiav1alpha1.Secret, hash string) {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.Name(cp.Name), Namespace: cp.Namespace}}
	err := c.Get(t.Context(), client.ObjectKeyFromObject(secret), secret)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	secret.Labels = map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	secret.Annotations = map[string]string{lodiav1alpha1.DataHashAnnotation: hash}
	if hash == "" {
		secret.Annotations = nil
	}
	secret.Data = map[string][]byte{"content": []byte("the same data at every hash")}
	if err == nil {
		err = c.Update(t.Context(), secret)
	} else {
		err = c.Create(t.Context(), secret)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// SetSecrets writes every Secret that the Deployments wait for.
func SetSecrets(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, hash string) {
	t.Helper()
	for _, s := range append([]lodiav1alpha1.Secret{lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.FrontProxyClientSecret}, ReadOnce...) {
		SetSecret(t, c, cp, s, hash)
	}
}

// SetDatastore reports an etcd of one member that the operator at revision runs whole.
func SetDatastore(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, revision string, servers ...lodiav1alpha1.HostPort) {
	t.Helper()
	var list []any
	for _, s := range servers {
		list = append(list, map[string]any{"host": s.Host, "port": int64(s.Port)})
	}
	Report(t, c, cp, "test/datastore", map[string]any{"datastore": map[string]any{
		"etcdServers":     list,
		"desiredReplicas": int64(1), "readyReplicas": int64(1), "updatedReplicas": int64(1),
		"operatorRevision": revision,
	}})
}

// SetAddons reports the addons of a version that the operator at revision applied whole.
func SetAddons(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, version, revision string) {
	t.Helper()
	Report(t, c, cp, "test/addons", map[string]any{"addons": map[string]any{"version": version, "operatorRevision": revision}})
}

// Available marks a Deployment rolled out as it stands, but for what change makes of its status in the same write.
func Available(t *testing.T, c client.WithWatch, key client.ObjectKey, change ...func(*appsv1.DeploymentStatus)) {
	t.Helper()
	testenv.Eventually(t, func() error { return available(t.Context(), c, key, change...) })
}

func available(ctx context.Context, c client.WithWatch, key client.ObjectKey, change ...func(*appsv1.DeploymentStatus)) error {
	d := &appsv1.Deployment{}
	if err := c.Get(ctx, key, d); err != nil {
		return err
	}
	replicas := ptr.Deref(d.Spec.Replicas, 1)
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: replicas, UpdatedReplicas: replicas, ReadyReplicas: replicas, AvailableReplicas: replicas}
	for _, each := range change {
		each(&d.Status)
	}
	return c.Status().Update(ctx, d)
}

// RollOut waits for each Deployment of cp, and marks it rolled out.
func RollOut(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, component := range Components {
		Available(t, c, client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component})
	}
}

// Others are the conditions of Ready that other controllers write.
var Others = []string{
	lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAccessReady,
	lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading,
}

// TakeUp has each of the conditions of others, or of those named, True at the object's generation.
func TakeUp(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, conditionTypes ...string) {
	t.Helper()
	if len(conditionTypes) == 0 {
		conditionTypes = Others
	}
	for _, conditionType := range conditionTypes {
		SetCondition(t, c, cp, conditionType, metav1.ConditionTrue, "Fine", "set by the test")
	}
}

// Run rolls the Deployments of cp out until each reports version, with all that the operator at revision makes of the rest.
// The conditions of others are the test's to take up, before it.
func Run(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, version, revision string) {
	t.Helper()
	SetSecrets(t, c, cp, "one")
	SetDatastore(t, c, cp, revision, lodiav1alpha1.HostPort{Host: cp.Name + "-etcd-client", Port: 2379})
	SetAddons(t, c, cp, version, revision)
	testenv.EventuallyWithin(t, time.Minute, func() error {
		for _, component := range Components {
			if err := available(t.Context(), c, client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}); err != nil {
				return err
			}
		}
		fresh := &lodiav1alpha1.ControlPlane{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
			return err
		}
		components := ptr.Deref(fresh.Status.Components, lodiav1alpha1.ComponentsStatus{})
		for _, reported := range []string{components.APIServer.Version, components.ControllerManager.Version, components.Scheduler.Version} {
			if reported != version {
				return fmt.Errorf("status.components is %+v, want version %s of each", components, version)
			}
		}
		return nil
	})
}

// Node adds a Ready node of the management cluster, for the endpoints in nodePort mode.
func Node(ctx context.Context, c client.WithWatch, name, address string) error {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := c.Create(ctx, node); err != nil {
		return err
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeHostName, Address: name}, {Type: corev1.NodeInternalIP, Address: address}}
	return c.Status().Update(ctx, node)
}

// Unpaused reads ControlPlanes as if none were paused.
// So a test drives a builder over one that the builder of the suite's manager leaves alone.
type Unpaused struct{ client.WithWatch }

func (u Unpaused) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := u.WithWatch.Get(ctx, key, obj, opts...)
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		cp.Spec.Paused = nil
	}
	return err
}
