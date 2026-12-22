// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package buildertest drives the builder of internal/controller/controlplane for the tests of its parts, and does what the other controllers and etcd-druid do.
// Only test files import it, so that none of it reaches a binary.
package buildertest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	SignerImage       = "registry.example/lodia-signer:test"
	ExecImage         = "registry.example/lodia-exec:test"
	OperatorNamespace = "lodia-system"
)

// Start starts an API server for a suite that runs the builder, with etcd-druid's Deployment.
func Start(opts testenv.Options) *testenv.Env {
	druid, err := druidtest.CRDs()
	if err != nil {
		fmt.Fprintln(os.Stderr, "etcd-druid's CRDs:", err)
		os.Exit(1)
	}
	opts.CRDs = append(opts.CRDs, druid...)
	if opts.Scheme == nil {
		opts.Scheme = testenv.Scheme(etcddruid.AddToScheme)
	}
	env := testenv.Start(opts)
	if err := druidtest.Install(context.Background(), env.Client, "lodia-"+controlplane.Name); err != nil {
		env.Fatal("etcd-druid's Deployment", err)
	}
	return env
}

// Components are those that a Deployment of its own runs.
var Components = []string{lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent, lodiav1alpha1.SchedulerComponent}

// Builder is one of the operator at revision, whose fields a test may still change.
// A manager or Drive gives it the rest.
func Builder(c client.Client, reader client.Reader, revision string) *controlplane.Reconciler {
	network, resources := egress.Default(), operator.DefaultConfig().Defaults.Resources
	return &controlplane.Reconciler{
		Client: c, Reader: reader,
		Decider: &lifecycle.Decider{Clock: clock.RealClock{}, Revision: revision, MaxConcurrentRollouts: 1000, Settling: time.Minute},
		Datastore: &datastore.Part{
			Druid: Druid(), Revision: revision, OperatorNamespace: OperatorNamespace, Network: network, Resources: resources,
			EtcdClient: silent, Clock: clock.RealClock{}, Latches: datastore.NewLatches(), RestoreLooks: 1000,
		},
		Parts: &workloads.Parts{
			SignerImage: SignerImage, ExecImage: ExecImage, GatewayAPI: true, Revision: revision, Network: network, Resources: resources,
		},
	}
}

func silent(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
	return nil, errors.New("no etcd runs behind an Etcd of these tests")
}

// Druid runs etcds through the etcd-druid that druidtest.Install puts there.
func Druid() *etcddruid.Engine {
	return &etcddruid.Engine{Namespace: druidtest.Namespace, Deployment: druidtest.Deployment, Version: druidtest.Version, Poll: time.Hour}
}

// Drive gives b what SetupWithManager gives it, for a test that calls its passes itself.
func Drive(b *controlplane.Reconciler) *controlplane.Reconciler {
	b.Decider.Client, b.Decider.Reader, b.Decider.Manager = b.Client, b.Reader, controlplane.FieldManager
	b.Datastore.Client, b.Datastore.Reader, b.Datastore.Manager = b.Client, b.Reader, controlplane.FieldManager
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
	decision, unread := d.Decide(ctx, cp, cp.Status.MemberRestore, rollouts)
	if decision == nil {
		return 0, false, unread
	}
	moved = decision.Moves(cp)
	err = d.Write(ctx, cp, func(*lodiav1alpha1.ControlPlane) {}, decision)
	return decision.Again, moved, errors.Join(unread, err)
}

// Standing has the Deployments and the etcd of cp as its status counts them, all of the operator revision that its addons report.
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
	if etcd := cp.Status.Datastore; etcd.DesiredReplicas != nil {
		out[lifecycle.Etcd] = workloads.Rollout{Revision: addons.OperatorRevision, Count: etcd.RolloutCount}
	}
	return out, nil
}

// Running has them as b finds them.
func Running(b *controlplane.Reconciler) func(context.Context, *lodiav1alpha1.ControlPlane) (map[string]workloads.Rollout, error) {
	return func(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]workloads.Rollout, error) {
		rollouts, err := b.Parts.Rollouts(ctx, cp)
		if err != nil {
			return nil, err
		}
		look, err := b.Datastore.Look(ctx, cp, &datastore.Memory{})
		if err != nil {
			return nil, err
		}
		if etcd := look.Rollout(); etcd != nil {
			rollouts[lifecycle.Etcd] = workloads.Rollout{Revision: etcd.Revision, Count: etcd.Count, Whole: etcd.Whole}
		}
		return rollouts, nil
	}
}

// Decide has b decide until that moves nothing, so that its next pass acts, and returns the ControlPlane.
func Decide(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	decisions := &Decisions{Decider: b.Decider, Rollouts: Running(b)}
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

// SetDatastore has cp run an etcd as the operator at revision makes it, by a class that is gone where none is given.
// Every member runs it, and every Secret that it mounts is there.
func SetDatastore(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, revision string, class ...*lodiav1alpha1.DatastoreClass) {
	t.Helper()
	setEtcdSecrets(t, c, cp)
	apply := func() error { return applyEtcd(t.Context(), c, cp, revision, class...) }
	testenv.Eventually(t, apply)
	testenv.Eventually(t, func() error { return druidtest.Serve(t.Context(), c, cp.Namespace, cp.Name) })
	// The first apply that finds a member ready marks the Etcd as formed.
	testenv.Eventually(t, apply)
}

func setEtcdSecrets(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, role := range contract.EtcdCertificateRoles() {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: contract.EtcdCertificateSecretName(cp.Name, role, 0), Namespace: cp.Namespace,
				Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.EtcdCertificatesLabel: "0"},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
			},
			Data: map[string][]byte{"content": []byte("read by no test")},
		}
		if err := client.IgnoreAlreadyExists(c.Create(t.Context(), secret)); err != nil {
			t.Fatal(err)
		}
	}
}

func applyEtcd(ctx context.Context, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, revision string, classes ...*lodiav1alpha1.DatastoreClass) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	druid, memory := Druid(), &etcddruid.Memory{}
	current, err := druid.Get(ctx, c, fresh)
	if err != nil {
		return err
	}
	rollout, err := druid.Rollout(ctx, c, c, memory, current)
	if err != nil {
		return err
	}
	class := &lodiav1alpha1.DatastoreClass{Spec: lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi")}}}
	if len(classes) > 0 {
		class = classes[0]
	}
	members := int32(1)
	if fresh.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		members = 3
	}
	etcd, _ := druid.Render(fresh, class, "", 0, current, nil, rollout, members, operator.DefaultConfig().Defaults.Resources)
	etcd.Stamp(revision)
	content, err := etcd.Content()
	if err != nil {
		return err
	}
	if len(classes) == 0 {
		for _, annotation := range []string{lodiav1alpha1.DatastoreClassAnnotation, lodiav1alpha1.DatastoreClassUIDAnnotation, lodiav1alpha1.DatastoreClassGenerationAnnotation} {
			unstructured.RemoveNestedField(content.Object, "metadata", "annotations", annotation)
		}
	}
	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(content), client.FieldOwner(controlplane.FieldManager), client.ForceOwnership); err != nil {
		return err
	}
	applied, err := druid.Get(ctx, c, fresh)
	if err != nil {
		return err
	}
	_, waiting, err := druid.RequestReconcile(ctx, c, c, clock.RealClock{}, memory, controlplane.FieldManager, applied)
	if err == nil && waiting != "" {
		err = errors.New(waiting)
	}
	return err
}

// SetQuorum has the only member of cp's etcd ready or not.
func SetQuorum(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, holds bool) {
	t.Helper()
	ready := int32(0)
	if holds {
		ready = 1
	}
	now := time.Now()
	if err := druidtest.SetStatus(t.Context(), c, cp.Namespace, cp.Name, druidtest.Members(1, ready), druidtest.Condition(druidtest.Ready(holds, now, now))); err != nil {
		t.Fatal(err)
	}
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
	lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied,
	lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading,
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
	SetDatastore(t, c, cp, revision)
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

// Settle has b pass over a tenant whose etcd and Deployments roll out at once, until a pass writes nothing.
func Settle(t *testing.T, c client.WithWatch, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for range 20 {
		testenv.Eventually(t, func() error { return druidtest.Serve(t.Context(), c, cp.Namespace, cp.Name) })
		before := versionsOf(t, c, cp)
		for name := range before {
			if name != "" {
				Available(t, c, client.ObjectKey{Namespace: cp.Namespace, Name: name})
			}
		}
		if _, err := b.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			t.Fatal(err)
		}
		if maps.Equal(versionsOf(t, c, cp), before) {
			return
		}
	}
	t.Fatal("20 passes left the status moving")
}

// versionsOf has the ControlPlane's under the empty name.
func versionsOf(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane) map[string]string {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	deployments := &appsv1.DeploymentList{}
	if err := c.List(t.Context(), deployments, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	versions := map[string]string{"": fresh.ResourceVersion}
	for _, d := range deployments.Items {
		versions[d.Name] = d.ResourceVersion
	}
	return versions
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
