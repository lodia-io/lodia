// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/egress"
	engine "go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

var (
	k8s            client.WithWatch
	cached         client.Client
	apiReader      client.Reader
	asOperator     *rest.Config
	managerReads   *reads
	rehearsalReads *reads
	etcd           string
)

type reads struct {
	client.Client
	mu     sync.Mutex
	begun  map[client.ObjectKey]types.UID
	paused map[client.ObjectKey]int64
	passes map[client.ObjectKey]int
	left   map[string]bool
	missed map[client.ObjectKey]bool
}

func newReads(c client.Client) *reads {
	return &reads{Client: c, begun: map[client.ObjectKey]types.UID{}, paused: map[client.ObjectKey]int64{}, passes: map[client.ObjectKey]int{}, left: map[string]bool{}, missed: map[client.ObjectKey]bool{}}
}

func (r *reads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && r.misses(key) {
		return controlPlaneNotFound(key.Name)
	}
	if err := r.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if read, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		r.passes[key]++
		pass := controller.ReconcileIDFromContext(ctx)
		begins := pass != r.begun[key]
		r.begun[key] = pass
		if begins && ptr.Deref(read.Spec.Paused, false) {
			r.paused[key] = max(r.paused[key], read.Generation)
		}
	}
	return nil
}

func (r *reads) Status() client.SubResourceWriter {
	return statusOfReads{r.Client.Status(), r}
}

type statusOfReads struct {
	client.SubResourceWriter
	reads *reads
}

func (s statusOfReads) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && s.reads.misses(client.ObjectKeyFromObject(obj)) {
		return controlPlaneNotFound(obj.GetName())
	}
	return s.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func controlPlaneNotFound(name string) error {
	return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), name)
}

func leave(ns string) {
	for _, r := range []*reads{managerReads, rehearsalReads} {
		r.mu.Lock()
		r.left[ns] = true
		r.mu.Unlock()
	}
}

func (r *reads) misses(key client.ObjectKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.left[key.Namespace] {
		r.missed[key] = true
	}
	return r.left[key.Namespace]
}

func (r *reads) hasMissed(key client.ObjectKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.missed[key]
}

func takeAway(t *testing.T, ns, name string) {
	t.Helper()
	leave(ns)
	touch(t, ns, name)
	testenv.Eventually(t, func() error {
		if !managerReads.hasMissed(client.ObjectKey{Namespace: ns, Name: name}) {
			return errors.New("a pass of the suite's manager may still run")
		}
		return nil
	})
}

func touch(t *testing.T, ns, name string) {
	t.Helper()
	cp := getControlPlane(t, ns, name)
	patch := client.MergeFrom(cp.DeepCopy())
	metav1.SetMetaDataAnnotation(&cp.ObjectMeta, "test/touched", string(uuid.NewUUID()))
	if err := k8s.Patch(t.Context(), cp, patch); err != nil {
		t.Fatal(err)
	}
}

func (r *reads) pausedAt(key client.ObjectKey) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused[key]
}

func (r *reads) passesOf(key client.ObjectKey) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.passes[key]
}

const (
	operatorNamespace = buildertest.OperatorNamespace
	revision          = "v0.0.0-test+running"
	previousRevision  = "v0.0.0-test+previous"
	nextRevision      = "v0.0.0-test+next"
)

var (
	network          = egress.Default()
	defaultResources = operator.DefaultConfig().Defaults.Resources
)

func builder(c client.Client, reader client.Reader, operatorRevision string) *controlplane.Reconciler {
	b := buildertest.Builder(c, reader, operatorRevision)
	b.Parts.GatewayAPI = false
	return buildertest.Drive(b)
}

func operatorAt(c client.Client, operatorRevision string) *controlplane.Reconciler {
	return builder(c, k8s, operatorRevision)
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the datastore tests")
	env := testenv.Start(testenv.Options{EnforceOwnerReferences: true})
	k8s, etcd = env.Client, env.Etcd()
	if err := buildertest.Node(context.Background(), k8s, "node", "192.0.2.10"); err != nil {
		env.Fatal("node", err)
	}
	if err := k8s.Create(context.Background(), &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "control-plane"}, Value: 1000}); err != nil {
		env.Fatal("priority class", err)
	}
	asOperator = env.AsController(controlplane.Name, "datastore")
	mgr := env.Manager(asOperator, false, operator.DiscoveryConfig{})
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		env.Fatal("records", err)
	}
	record, recording, reader := recorded()
	rehearsalRecord, rehearsalRecording, _ := recorded()
	managerReads, rehearsalReads = newReads(recording), newReads(rehearsalRecording)
	built := builder(managerReads, reader, revision)
	built.Record = record
	if err := built.SetupWithManager(mgr, 10); err != nil {
		env.Fatal("controller", err)
	}
	if err := (&datastore.BackupRehearsalReconciler{Client: rehearsalReads, Record: rehearsalRecord}).SetupWithManager(mgr, 10); err != nil {
		env.Fatal("backup rehearsal reconciler", err)
	}
	ctx := env.StartManager(mgr)
	if _, err := mgr.GetCache().GetInformer(ctx, &lodiav1alpha1.Backup{}); err != nil {
		env.Fatal("informer", err)
	}
	cached, apiReader = mgr.GetClient(), mgr.GetAPIReader()
	os.Exit(env.Finish(m.Run()))
}

func namespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "datastore-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func create(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8s.Create(t.Context(), obj); err != nil {
		t.Fatal(err)
	}
}

func grant(t *testing.T, cp *lodiav1alpha1.ControlPlane, operatorRevision string) {
	t.Helper()
	current := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), current); err != nil {
		t.Fatal(err)
	}
	var class *lodiav1alpha1.DatastoreClassGeneration
	if target := current.Status.Target; target != nil && target.DatastoreClass != (lodiav1alpha1.DatastoreClassGeneration{}) {
		class = &target.DatastoreClass
	}
	applyTarget(t, cp, cp.Spec.Version, operatorRevision, class)
}

func grantClass(t *testing.T, ns, name, className string) {
	t.Helper()
	var cp *lodiav1alpha1.ControlPlane
	testenv.Eventually(t, func() error {
		if cp = getControlPlane(t, ns, name); cp.Status.Target == nil {
			return errors.New("the builder has yet to grant its first target")
		}
		return nil
	})
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: className}, class); err != nil {
		t.Fatal(err)
	}
	applyTarget(t, cp, cp.Status.Target.Version, cp.Status.Target.OperatorRevision, &lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation})
}

func applyTarget(t *testing.T, cp *lodiav1alpha1.ControlPlane, version, operatorRevision string, class *lodiav1alpha1.DatastoreClassGeneration) {
	t.Helper()
	target := map[string]any{"version": version, "operatorRevision": operatorRevision}
	if class != nil {
		target["datastoreClass"] = map[string]any{"uid": string(class.UID), "generation": class.Generation}
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     map[string]any{"target": target},
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/target"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func createClass(t *testing.T, class *lodiav1alpha1.DatastoreClass) {
	t.Helper()
	create(t, class)
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8s.Delete(context.Background(), class)); err != nil {
			t.Error(err)
		}
	})
}

func newClass(name string, reclaimPolicy string) *lodiav1alpha1.DatastoreClass {
	return &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: reclaimPolicy}},
	}
}

func fullClass(name string) *lodiav1alpha1.DatastoreClass {
	return &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Etcd: &lodiav1alpha1.EtcdSettings{
				QuotaBackendBytes: new(resource.MustParse("2Gi")),
				Resources: &lodiav1alpha1.Resources{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("30m"), corev1.ResourceMemory: resource.MustParse("150M")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
				},
				SidecarResources: &lodiav1alpha1.Resources{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("200Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1536Mi")},
				},
			},
			Storage: lodiav1alpha1.EtcdStorage{StorageClassName: "fast", Size: resource.MustParse("20Gi"), ReclaimPolicy: "Retain"},
			Backup: lodiav1alpha1.EtcdBackup{
				Store: lodiav1alpha1.BackupStore{
					Provider: "S3", Bucket: "lodia-backups", Prefix: "prod", Region: "eu-central-1", Endpoint: "https://s3.example.test",
					SecretRef: lodiav1alpha1.SecretReference{Name: "s3", Namespace: "missing"},
				},
				FullSnapshotSchedule:       "0 2 * * *",
				DeltaSnapshotPeriodSeconds: new(int32(300)),
				Retention:                  &lodiav1alpha1.BackupRetention{FullSnapshots: 30},
			},
			Placement: &lodiav1alpha1.Placement{
				NodeSelector:      map[string]lodiav1alpha1.LabelValue{"node-role.example.com/control-planes": "true"},
				Tolerations:       []lodiav1alpha1.Toleration{{Key: "control-planes", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
				PriorityClassName: "control-plane",
			},
		},
	}
}

func controlPlane(ns, name, className string) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:            "v1.38.1",
			DatastoreClassName: className,
			Endpoint:           lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
}

func renewCertificates(t *testing.T, ns, name string) int {
	t.Helper()
	next := nextGeneration(t, ns, name)
	key := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name + "-cakey-etcd"}, key); err != nil {
		t.Fatal(err)
	}
	old, err := certs.Parse(key.Data[lodiav1alpha1.TLSCertKey], key.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	ca, err := certs.NewCA("etcd-ca@"+strconv.Itoa(next), old.Cert.NotBefore.Add(certs.Backdate+time.Second), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	stored := key.DeepCopy()
	key.Data["replaced.crt"] = key.Data[lodiav1alpha1.TLSCertKey]
	if key.Data[lodiav1alpha1.TLSCertKey], err = certs.CertPEM(ca.Cert); err != nil {
		t.Fatal(err)
	}
	if key.Data[lodiav1alpha1.TLSPrivateKeyKey], err = certs.KeyPEM(ca.Key); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Patch(t.Context(), key, client.MergeFrom(stored)); err != nil {
		t.Fatal(err)
	}
	return next
}

func loseCertificate(t *testing.T, ns, name string) int {
	t.Helper()
	next := nextGeneration(t, ns, name)
	buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, name), contract.EtcdCertificateSecretName(name, contract.EtcdClientRole, next-1))
	return next
}

func nextGeneration(t *testing.T, ns, name string) int {
	t.Helper()
	g, err := buildertest.EtcdGeneration(t.Context(), k8s, getControlPlane(t, ns, name))
	if err != nil {
		t.Fatal(err)
	}
	return g + 1
}

func plantGeneration(t *testing.T, ns, name string) {
	t.Helper()
	cp := getControlPlane(t, ns, name)
	for _, role := range contract.EtcdCertificateRoles() {
		create(t, plantedSecret(cp, contract.EtcdCertificateSecretName(name, role, 1)))
	}
}

func plantedSecret(cp *lodiav1alpha1.ControlPlane, name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
		},
		Data: map[string][]byte{lodiav1alpha1.CACertKey: []byte("planted")},
	}
}

func blockCertificates(t *testing.T, ns, name string) (unblock func()) {
	t.Helper()
	predecessor := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: "11111111-2222-3333-4444-555555555555"}}
	foreign := plantedSecret(predecessor, lodiav1alpha1.CABundleSecret.Name(name))
	create(t, foreign)
	return func() {
		t.Helper()
		if err := k8s.Delete(t.Context(), foreign); err != nil {
			t.Fatal(err)
		}
	}
}

func takeSecret(t *testing.T, ns, name string) (putBack func()) {
	t.Helper()
	taken := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, taken); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), taken); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		create(t, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: taken.Labels, OwnerReferences: taken.OwnerReferences},
			Type:       taken.Type, Data: taken.Data,
		})
	}
}

func getControlPlane(t *testing.T, ns, name string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func noControlPlaneWrite(t *testing.T, c client.WithWatch) client.WithWatch {
	t.Helper()
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResource: func(c client.WithWatch, name string) client.SubResourceClient {
			t.Errorf("the pass wrote the ControlPlane's %s", name)
			return c.SubResource(name)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				t.Errorf("the pass patched ControlPlane %s", obj.GetName())
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

func consistently(t *testing.T, check func() error) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err := check(); err != nil {
			t.Fatal(err)
		}
	}
}

func setPaused(t *testing.T, ns, name string, paused bool) {
	t.Helper()
	cp := getControlPlane(t, ns, name)
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.Paused = new(paused)
	if err := k8s.Patch(t.Context(), cp, patch); err != nil {
		t.Fatal(err)
	}
}

func pause(t *testing.T, ns, name string) {
	t.Helper()
	setPaused(t, ns, name, true)
	testenv.Eventually(t, func() error {
		cp := getControlPlane(t, ns, name)
		if said := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing); said == nil || said.ObservedGeneration != cp.Generation {
			return fmt.Errorf("the suite's builder has yet to say that the ControlPlane is paused at generation %d", cp.Generation)
		}
		if read := rehearsalReads.pausedAt(client.ObjectKeyFromObject(cp)); read < cp.Generation {
			return fmt.Errorf("the suite's rehearsal has begun a pass over the ControlPlane paused at generation %d, want %d", read, cp.Generation)
		}
		return nil
	})
}

func waitCondition(t *testing.T, ns, name string, status metav1.ConditionStatus, reason, message string) {
	t.Helper()
	waitConditionAt(t, ns, name, getControlPlane(t, ns, name).Generation, status, reason, message)
}

func waitConditionAt(t *testing.T, ns, name string, generation int64, status metav1.ConditionStatus, reason, message string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		cp := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, cp); err != nil {
			return err
		}
		condition := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		switch {
		case condition == nil:
			return fmt.Errorf("no %s condition", lodiav1alpha1.ConditionDatastoreReady)
		case condition.Status != status || condition.Reason != reason || !strings.Contains(condition.Message, message):
			return fmt.Errorf("want %s/%s with %q, got %s/%s %q", status, reason, message, condition.Status, condition.Reason, condition.Message)
		case condition.ObservedGeneration != generation:
			return fmt.Errorf("observedGeneration %d at generation %d, want %d", condition.ObservedGeneration, cp.Generation, generation)
		}
		return nil
	})
}

func getEtcd(t *testing.T, ns, cp string) *appsv1.StatefulSet {
	t.Helper()
	etcd := &appsv1.StatefulSet{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, etcd); err != nil {
		t.Fatal(err)
	}
	return etcd
}

func waitEtcd(t *testing.T, ns, cp string, check func(*appsv1.StatefulSet) error) *appsv1.StatefulSet {
	t.Helper()
	etcd := &appsv1.StatefulSet{}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, etcd); err != nil {
			return err
		}
		if check != nil {
			return check(etcd)
		}
		return nil
	})
	return etcd
}

func namesGeneration(want int) func(*appsv1.StatefulSet) error {
	return func(etcd *appsv1.StatefulSet) error {
		if got := engine.CertificateGeneration(strings.TrimSuffix(etcd.Name, "-etcd"), etcd); got != want {
			return fmt.Errorf("the StatefulSet names generation %d, want %d", got, want)
		}
		return nil
	}
}

func settle(t *testing.T, ns, name string) {
	t.Helper()
	cp := getControlPlane(t, ns, name)
	patch := client.MergeFrom(cp.DeepCopy())
	version := cp.Spec.Version
	dot := strings.LastIndex(version, ".")
	next, err := strconv.Atoi(version[dot+1:])
	if err != nil {
		t.Fatal(err)
	}
	cp.Spec.Version = version[:dot+1] + strconv.Itoa(next+1)
	if err := k8s.Patch(t.Context(), cp, patch); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		current := getControlPlane(t, ns, name)
		for _, conditionType := range []string{lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionBackupReady} {
			if condition := meta.FindStatusCondition(current.Status.Conditions, conditionType); condition == nil || condition.ObservedGeneration != cp.Generation {
				return fmt.Errorf("generation %d not yet reported: %s is %+v", cp.Generation, conditionType, condition)
			}
		}
		return nil
	})
}

func volume(etcd *appsv1.StatefulSet) string {
	return etcd.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()
}

func resources(r corev1.ResourceRequirements) string {
	return fmt.Sprintf("requests cpu=%s memory=%s limits memory=%s", r.Requests.Cpu(), r.Requests.Memory(), r.Limits.Memory())
}

func TestFinalizerAndEtcdFromClass(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	mapped := fullClass("mapped")
	delete(mapped.Spec.Etcd.Resources.Requests, corev1.ResourceCPU)
	createClass(t, mapped)
	unblock := blockCertificates(t, ns, "dev")
	create(t, controlPlane(ns, "dev", "mapped"))

	testenv.Eventually(t, func() error {
		if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
			return fmt.Errorf("the finalizer %s is not on the ControlPlane", lodiav1alpha1.DatastoreFinalizer)
		}
		return nil
	})
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for etcd's certificates")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no StatefulSet before the first certificate generation, got %v", err)
	}

	unblock()
	etcd := waitEtcd(t, ns, "dev", namesGeneration(1))
	var cp *lodiav1alpha1.ControlPlane
	testenv.Eventually(t, func() error {
		if cp = getControlPlane(t, ns, "dev"); cp.Status.Datastore.DesiredReplicas == nil {
			return errors.New("status.datastore is not written yet")
		}
		return nil
	})
	pod, claim := etcd.Spec.Template.Spec, etcd.Spec.VolumeClaimTemplates[0].Spec
	given := lodiav1alpha1.DatastoreClassStatus{Name: "mapped", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: mapped.UID, Generation: 1}}
	rows := []struct {
		field     string
		got, want any
	}{
		{"the members", etcd.Annotations[lodiav1alpha1.EtcdMembersAnnotation], "1"},
		{"etcd.quotaBackendBytes", engine.Quota(etcd).String(), "2Gi"},
		{"etcd.resources over the defaults", resources(engine.Resources(etcd)), "requests cpu=50m memory=150M limits memory=2Gi"},
		{"storage.storageClassName", ptr.Deref(claim.StorageClassName, ""), "fast"},
		{"storage.size", volume(etcd), "20Gi"},
		{"placement.nodeSelector", pod.NodeSelector, map[string]string{"node-role.example.com/control-planes": "true"}},
		{"placement.tolerations", pod.Tolerations, []corev1.Toleration{{Key: "control-planes", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}},
		{"placement.priorityClassName", pod.PriorityClassName, "control-plane"},
		{"the helper's image", pod.InitContainers[0].Image, buildertest.HelperImage},
		{"etcd's image", pod.Containers[0].Image, versions.EtcdImage},
		{"the operator's revision", engine.Revision(etcd), revision},
		{"the class on record", engine.RecordedClass(etcd), given},
		{"metadata.ownerReferences", etcd.OwnerReferences, []metav1.OwnerReference{{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "dev", UID: cp.UID, Controller: new(true), BlockOwnerDeletion: new(true),
		}}},
		{"status.datastore", cp.Status.Datastore, lodiav1alpha1.DatastoreStatus{
			ClassRef:     given,
			RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(1)), ReadyReplicas: new(int32(0))},
		}},
	}
	for _, row := range rows {
		t.Run(row.field, func(t *testing.T) {
			if !reflect.DeepEqual(row.got, row.want) {
				t.Errorf("got %+v, want %+v", row.got, row.want)
			}
		})
	}
}

func TestAClassThatNamesAStoreGetsTheEtcdOfOneThatNamesNone(t *testing.T) {
	t.Parallel()
	for name := range eitherClass("") {
		t.Run("a class "+name, func(t *testing.T) {
			t.Parallel()
			ns := namespace(t)
			createClass(t, eitherClass(ns)[name])
			create(t, controlPlane(ns, "dev", ns))
			waitEtcd(t, ns, "dev", namesGeneration(1))
			readyOn(t, ns, "dev")
			settle(t, ns, "dev")
			ready := meta.FindStatusCondition(getControlPlane(t, ns, "dev").Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			if want := "StatefulSet dev-etcd has quorum, 1 of 1 members serving"; ready.Status != metav1.ConditionTrue || ready.Reason != lodiav1alpha1.ReasonReady || ready.Message != want {
				t.Errorf("DatastoreReady is %+v, want True, Ready with %q", ready, want)
			}
			if at := getControlPlane(t, ns, "dev").Status.Snapshots; at != (lodiav1alpha1.SnapshotLocation{}) {
				t.Errorf("status.snapshots is %+v, want none", at)
			}
			policies := &networkingv1.NetworkPolicyList{}
			if err := k8s.List(t.Context(), policies, client.InNamespace(ns)); err != nil {
				t.Fatal(err)
			}
			var ofEtcd []string
			for i := range policies.Items {
				if strings.HasPrefix(policies.Items[i].Name, "dev-etcd") {
					ofEtcd = append(ofEtcd, policies.Items[i].Name)
				}
			}
			if !slices.Equal(ofEtcd, []string{"dev-etcd"}) {
				t.Errorf("etcd's NetworkPolicies are %v, want the members' alone", ofEtcd)
			}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd-backup"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
				t.Errorf("reading Secret dev-etcd-backup returned %v, want that there is none", err)
			}
		})
	}
}

func TestConditionsFromState(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("state", "Retain"))
	create(t, controlPlane(ns, "dev", "state"))

	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet dev-etcd has 0 of 1 members serving")
	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.StatefulSet); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}))
	if err := decide(t, builder(failing, failing, revision), ns, "dev"); !errors.Is(err, injected) {
		t.Fatalf("a pass whose read of the StatefulSet fails returned %v, want the read's error", err)
	}
}

func TestEtcdRefused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("refused", "Retain"))
	refusal := refuseEtcds(t, ns)

	create(t, controlPlane(ns, "dev", "refused"))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonRefused,
		"the API server refuses StatefulSet dev-etcd on certificate generation 1 with the fields of DatastoreClass refused generation 1: "+refusal.of("dev-etcd"))
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no StatefulSet while the API server refuses it, got %v", err)
	}

	refusal.lift(t)
	touch(t, ns, "dev")
	waitEtcd(t, ns, "dev", namesGeneration(1))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet dev-etcd has 0 of 1 members serving")
}

func TestARefusedApplyKeepsTheDatastoreThatRuns(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "kept"
	createClass(t, newClass("keeps-running", "Retain"))
	create(t, controlPlane(ns, cp, "keeps-running"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp)
	refuseEtcds(t, ns)
	renewCertificates(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members serving; the API server refuses StatefulSet "+cp+"-etcd on certificate generation 2")
	taken := getControlPlane(t, ns, cp)
	edited := taken.DeepCopy()
	edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
		t.Fatal(err)
	}
	reconciler := operatorAt(k8s, revision)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, reconciler, ns, cp); !apistatus.Refused(err) {
			return fmt.Errorf("a pass whose StatefulSet is refused returned %w", err)
		}
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.ObservedGeneration != taken.Generation {
			return fmt.Errorf("DatastoreReady is %+v after a pass at generation %d, want True Refused at %d", c, edited.Generation, taken.Generation)
		}
		return nil
	})
	got := getControlPlane(t, ns, cp)
	if ready := ptr.Deref(got.Status.Datastore.ReadyReplicas, 0); ready != 1 {
		t.Errorf("status.datastore.readyReplicas is %d while the API server refuses the StatefulSet, want the 1 that runs", ready)
	}
	if updated := ptr.Deref(got.Status.Datastore.UpdatedReplicas, 0); updated != 1 {
		t.Errorf("status.datastore.updatedReplicas is %d while the API server refuses the StatefulSet, want the 1 that runs the stored one", updated)
	}
}

type refusal struct {
	binding   *admissionregistrationv1.ValidatingAdmissionPolicyBinding
	probe     func() client.Object
	resource  schema.GroupResource
	namespace string
}

func (r *refusal) of(object string) string {
	return fmt.Sprintf("%s %q is forbidden: ValidatingAdmissionPolicy '%s' with binding '%[3]s' denied request: no %s in %s", r.resource, object, r.binding.Name, r.resource.Resource, r.namespace)
}

func (r *refusal) lift(t *testing.T) {
	t.Helper()
	if err := k8s.Delete(t.Context(), r.binding); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error { return k8s.Create(t.Context(), r.probe(), client.DryRunAll) })
}

func refuseEtcds(t *testing.T, ns string) *refusal {
	t.Helper()
	return refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{appsv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"statefulsets"}}, func() client.Object {
		return plainSet(ns, "probe")
	})
}

func plainSet(ns, name string, owners ...metav1.OwnerReference) *appsv1.StatefulSet {
	labels := map[string]string{"app": name}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: owners},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example"}}}},
		},
	}
}

func refuse(t *testing.T, ns string, rule admissionregistrationv1.Rule, probe func() client.Object) *refusal {
	t.Helper()
	return refuseUnless(t, ns, "refuse-"+rule.Resources[0]+"-in-"+ns, rule, "object.metadata.namespace != '"+ns+"'", probe)
}

func refusePolicy(t *testing.T, ns, name string) *refusal {
	t.Helper()
	return refuseUnless(t, ns, "refuse-"+name+"-in-"+ns, admissionregistrationv1.Rule{APIGroups: []string{networkingv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"networkpolicies"}}, "object.metadata.namespace != '"+ns+"' || !(object.metadata.name in ['"+name+"', 'probe'])", func() client.Object {
		return &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}}
	})
}

func refuseUnless(t *testing.T, ns, name string, rule admissionregistrationv1.Rule, expression string, probe func() client.Object) *refusal {
	t.Helper()
	resource := rule.Resources[0]
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       rule,
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: expression, Message: "no " + resource + " in " + ns}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	for _, obj := range []client.Object{policy, binding} {
		create(t, obj)
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(k8s.Delete(context.Background(), obj)); err != nil {
				t.Error(err)
			}
		})
	}
	testenv.Eventually(t, func() error {
		if err := k8s.Create(t.Context(), probe(), client.DryRunAll); err == nil {
			return errors.New("the policy does not refuse " + resource + " yet")
		}
		return nil
	})
	return &refusal{binding: binding, probe: probe, resource: schema.GroupResource{Group: rule.APIGroups[0], Resource: resource}, namespace: ns}
}

func TestPaused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("paused", "Delete"))
	paused := controlPlane(ns, "dev", "paused")
	paused.Spec.Paused = new(true)
	create(t, paused)
	consistently(t, func() error {
		cp := getControlPlane(t, ns, "dev")
		if controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) || meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady) != nil {
			return fmt.Errorf("a paused ControlPlane was reconciled: finalizers %v, conditions %+v", cp.Finalizers, cp.Status.Conditions)
		}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
			return fmt.Errorf("want no StatefulSet for a paused ControlPlane, got %w", err)
		}
		return nil
	})

	setPaused(t, ns, "dev", false)
	waitEtcd(t, ns, "dev", namesGeneration(1))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet dev-etcd has 0 of 1 members serving")
	if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
		t.Fatal("the finalizer is not on the unpaused ControlPlane")
	}

	pause(t, ns, "dev")
	renewCertificates(t, ns, "dev")
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	consistently(t, func() error {
		cp := getControlPlane(t, ns, "dev")
		if !controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
			return errors.New("the finalizer of a paused ControlPlane was released")
		}
		if condition := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); condition.Reason == lodiav1alpha1.ReasonDeleting {
			return errors.New("a paused ControlPlane reports Deleting")
		}
		etcd := getEtcd(t, ns, "dev")
		if !etcd.DeletionTimestamp.IsZero() {
			return errors.New("the StatefulSet of a paused ControlPlane is being deleted")
		}
		return namesGeneration(1)(etcd)
	})

	setPaused(t, ns, "dev", false)
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
	})
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{})); err != nil {
		t.Errorf("the StatefulSet: %v", err)
	}
}

func TestGenerationsMoveForward(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("forward", "Retain"))
	create(t, controlPlane(ns, "dev", "forward"))
	waitEtcd(t, ns, "dev", namesGeneration(1))
	readyOn(t, ns, "dev")
	putBackFirst := takeSecret(t, ns, contract.EtcdCertificateSecretName("dev", contract.EtcdClientRole, 1))
	waitEtcd(t, ns, "dev", namesGeneration(2))
	putBackFirst()

	putBack := takeSecret(t, ns, "dev-cakey-etcd")
	buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, "dev"), contract.EtcdCertificateSecretName("dev", contract.EtcdClientRole, 2))
	settle(t, ns, "dev")
	if err := namesGeneration(2)(getEtcd(t, ns, "dev")); err != nil {
		t.Fatalf("generation 2 lacks a Secret, and generation 1 is the newest whole one: %v", err)
	}

	putBack()
	waitEtcd(t, ns, "dev", namesGeneration(3))
}

func TestMountedSecretsMustExist(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "mounted"
	createClass(t, newClass("mounting", "Retain"))
	create(t, controlPlane(ns, cp, "mounting"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp)
	newest := renewCertificates(t, ns, cp)
	waitEtcd(t, ns, cp, namesGeneration(newest))
	readyOn(t, ns, cp)

	putBack := takeSecret(t, ns, cp+"-cakey-etcd")
	lost := []string{contract.EtcdCertificateSecretName(cp, contract.EtcdPeerRole, newest), contract.EtcdCertificateSecretName(cp, contract.EtcdServerRole, newest)}
	for _, name := range lost {
		buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, cp), name)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Secrets StatefulSet mounted-etcd mounts do not exist: "+strings.Join(lost, ", "))
	if err := namesGeneration(newest)(getEtcd(t, ns, cp)); err != nil {
		t.Fatalf("the StatefulSet left the generation it names for an older one: %v", err)
	}

	putBack()
	waitEtcd(t, ns, cp, namesGeneration(newest+1))
}

func TestThePassThatWritesAGenerationCountsItsSecretsAsThere(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "renewed"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	trueWith(t, ns, cp, lodiav1alpha1.ReasonReady)
	next := renewCertificates(t, ns, cp)
	mustPass(t, r, ns, cp)
	if err := namesGeneration(next)(getEtcd(t, ns, cp)); err != nil {
		t.Errorf("the pass that wrote generation %d: %v", next, err)
	}
	trueWith(t, ns, cp, lodiav1alpha1.ReasonReady)

	takeSecret(t, ns, cp+"-cakey-etcd")
	buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, cp), contract.EtcdCertificateSecretName(cp, contract.EtcdServerRole, next))
	mustPass(t, r, ns, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "mounts do not exist") {
		t.Errorf("DatastoreReady is %+v once a Secret of the generation is gone, want it to name the Secret", c)
	}
}

func TestAPassThatAnotherWriteOfTheStatefulSetOvertakesReadsItAgain(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, cp string
		write    func(t *testing.T, ns, cp string)
	}{
		{"another operator makes its own generation", "two-operators", func(t *testing.T, ns, cp string) {
			mustPass(t, operatorAt(k8s, revision), ns, cp)
		}},
		{"the members' controller records what it waits for", "two-controllers", func(t *testing.T, ns, cp string) {
			serve(t, ns, cp, etcdtest.Waits("a wait of this test"))
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ns, cp := namespace(t), row.cp
			createClass(t, newClass(cp, "Retain"))
			classTenant(t, ns, cp, cp)
			next := renewCertificates(t, ns, cp)
			var written *appsv1.StatefulSet
			var told *metav1.Condition
			ready := func() *metav1.Condition {
				return meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			}
			r := operatorAt(interceptor.NewClient(k8s, interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if written == nil && obj.GetName() == contract.EtcdCertificateSecretName(cp, contract.EtcdServerRole, next) {
						row.write(t, ns, cp)
						written, told = getEtcd(t, ns, cp), ready()
					}
					return c.Create(ctx, obj, opts...)
				},
			}), revision)
			mounted := func(when string) {
				for _, name := range engine.Secrets(getEtcd(t, ns, cp)) {
					if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &corev1.Secret{}); err != nil {
						t.Errorf("after %s the StatefulSet mounts Secret %s: %v", when, name, err)
					}
				}
			}
			result, err := passOf(t, r, ns, cp)
			if written == nil {
				t.Fatalf("the pass made no Secret of generation %d", next)
			}
			mounted("the pass")
			if now := getEtcd(t, ns, cp); now.ResourceVersion != written.ResourceVersion {
				t.Errorf("the pass wrote over the StatefulSet, which mounts %v now, and mounted %v", engine.Secrets(now), engine.Secrets(written))
			}
			if now := ready(); !reflect.DeepEqual(now, told) {
				t.Errorf("after the pass DatastoreReady is %+v, want it as it was, %+v", now, told)
			}
			wantConflict(t, result, err)

			mustPass(t, r, ns, cp)
			mounted("the next pass")
			if named := engine.CertificateGeneration(cp, getEtcd(t, ns, cp)); named < next {
				t.Errorf("after the next pass the StatefulSet names generation %d, want a new one", named)
			}
			if now := ready(); now.Status != metav1.ConditionTrue {
				t.Errorf("after the next pass DatastoreReady is %+v, want it True", now)
			}
		})
	}
}

func TestDatastoreClassNotFound(t *testing.T) {
	ns := namespace(t)
	create(t, controlPlane(ns, "named", "absent"))
	waitCondition(t, ns, "named", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass absent does not exist")

	create(t, controlPlane(ns, "unnamed", ""))
	waitCondition(t, ns, "unnamed", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound, "no DatastoreClass is annotated")

	pause(t, ns, "unnamed")
	for _, name := range []string{"default-a", "default-b"} {
		class := newClass(name, "Retain")
		class.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
		class.Spec.Storage.Size = resource.MustParse("17Gi")
		createClass(t, class)
		testenv.Eventually(t, func() error {
			return cached.Get(t.Context(), client.ObjectKeyFromObject(class), &lodiav1alpha1.DatastoreClass{})
		})
	}
	setPaused(t, ns, "unnamed", false)
	waitCondition(t, ns, "unnamed", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassAmbiguous, "2 DatastoreClasses are annotated")

	if err := k8s.Delete(t.Context(), newClass("default-b", "")); err != nil {
		t.Fatal(err)
	}
	waitEtcd(t, ns, "unnamed", func(etcd *appsv1.StatefulSet) error {
		if size := volume(etcd); size != "17Gi" {
			return fmt.Errorf("a claim of %s is not the default class's 17Gi", size)
		}
		return nil
	})
}

func serve(t *testing.T, ns, cp string, options ...etcdtest.Option) {
	t.Helper()
	if err := etcdtest.Serve(t.Context(), k8s, ns, cp, options...); err != nil {
		t.Fatal(err)
	}
	waitCachedStatefulSet(t, ns, cp)
}

func readyOn(t *testing.T, ns, cp string) {
	t.Helper()
	serve(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members serving")
}

func setStatefulSetStatus(t *testing.T, ns, cp string, mutate func(*appsv1.StatefulSetStatus)) {
	t.Helper()
	etcd := getEtcd(t, ns, cp)
	mutate(&etcd.Status)
	if err := k8s.Status().Update(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	waitCachedStatefulSet(t, ns, cp)
}

func waitCachedStatefulSet(t *testing.T, ns, cp string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		live, held := &appsv1.StatefulSet{}, &appsv1.StatefulSet{}
		key := client.ObjectKey{Namespace: ns, Name: contract.EtcdName(cp)}
		if err := k8s.Get(t.Context(), key, live); err != nil {
			return err
		}
		if err := cached.Get(t.Context(), key, held); err != nil {
			return err
		}
		if held.ResourceVersion != live.ResourceVersion {
			return fmt.Errorf("the cache holds StatefulSet %s at resourceVersion %s, want %s", key.Name, held.ResourceVersion, live.ResourceVersion)
		}
		return nil
	})
}

func TestDatastoreReadyIsQuorum(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reported"
	class := newClass("reported", "Retain")
	createClass(t, class)
	create(t, controlPlane(ns, cp, "reported"))
	waitEtcd(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet reported-etcd has 0 of 1 members serving; StatefulSet reported-etcd has 0 of 1 pods: see its events")
	serve(t, ns, cp, etcdtest.Down(0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning,
		"StatefulSet reported-etcd has 0 of 1 members serving; the etcd in Pod reported-etcd-0 runs, and does not answer yet; Pod reported-etcd-0: its etcd does not answer: timed out")

	serve(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "StatefulSet reported-etcd has quorum, 1 of 1 members serving")
	if got, want := getControlPlane(t, ns, cp).Status.Datastore, (lodiav1alpha1.DatastoreStatus{
		ClassRef:     lodiav1alpha1.DatastoreClassStatus{Name: "reported", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: 1}},
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(1)), ReadyReplicas: new(int32(1)), UpdatedReplicas: new(int32(1))},
	}); !reflect.DeepEqual(got, want) {
		t.Errorf("status.datastore %+v, want %+v", got, want)
	}

	rows := []struct {
		name    string
		mutate  func(*appsv1.StatefulSetStatus)
		updated string
	}{
		{"a generation not observed", func(s *appsv1.StatefulSetStatus) { s.ObservedGeneration-- }, "absent"},
		{"the member rolled, not available yet", func(s *appsv1.StatefulSetStatus) { s.AvailableReplicas = 0 }, "0"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			setStatefulSetStatus(t, ns, cp, row.mutate)
			settle(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "StatefulSet reported-etcd has quorum, 1 of 1 members serving")
			testenv.Eventually(t, func() error {
				updated := "absent"
				if u := getControlPlane(t, ns, cp).Status.Datastore.UpdatedReplicas; u != nil {
					updated = strconv.Itoa(int(*u))
				}
				if updated != row.updated {
					return fmt.Errorf("status.datastore.updatedReplicas is %s, want %s", updated, row.updated)
				}
				return nil
			})
			serve(t, ns, cp)
		})
	}

	serve(t, ns, cp, etcdtest.Down(0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "StatefulSet reported-etcd has 0 of 1 members serving")
	serve(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "StatefulSet reported-etcd has quorum, 1 of 1 members serving")
	if birth, err := engine.BirthOf(getEtcd(t, ns, cp)); err != nil || birth == nil || birth.From != etcdpage.FromEmpty {
		t.Errorf("the birth on record is %+v (%v) once the etcd has a volume, want the one that it was created with", birth, err)
	}

	etcd := getEtcd(t, ns, cp)
	held := client.MergeFrom(etcd.DeepCopy())
	etcd.Finalizers = append(etcd.Finalizers, "lodia.io/test")
	if err := k8s.Patch(t.Context(), etcd, held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet reported-etcd is being deleted")
	released := client.MergeFrom(etcd.DeepCopy())
	etcd.Finalizers = nil
	if err := k8s.Patch(t.Context(), etcd, released); err != nil {
		t.Fatal(err)
	}
	recreated := waitEtcd(t, ns, cp, func(e *appsv1.StatefulSet) error {
		if e.UID == etcd.UID {
			return errors.New("the deleted StatefulSet is still there")
		}
		return nil
	})
	if birth, err := engine.BirthOf(recreated); birth != nil || err != nil {
		t.Errorf("the StatefulSet made again beside a volume of its etcd records the birth %+v (%v), want none", birth, err)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet reported-etcd has 0 of 1 members serving")
}

func TestAPassFromAStaleCacheChangesNoEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "stale"
	createClass(t, newClass("stale", "Retain"))
	create(t, controlPlane(ns, cp, "stale"))
	predecessor := waitEtcd(t, ns, cp, nil)
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*appsv1.StatefulSet); ok {
				predecessor.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	refusal := refuseEtcds(t, ns)
	if err := k8s.Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &appsv1.StatefulSet{}))
	})
	result, err := passOf(t, builder(stale, stale, revision), ns, cp)
	wantConflict(t, result, err)

	refusal.lift(t)
	touch(t, ns, cp)
	recreated := waitEtcd(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "StatefulSet stale-etcd has 0 of 1 members serving")
	result, err = passOf(t, builder(stale, stale, revision), ns, cp)
	wantConflict(t, result, err)
	if etcd := getEtcd(t, ns, cp); etcd.ResourceVersion != recreated.ResourceVersion {
		t.Errorf("a pass from a cache that holds the replaced StatefulSet moved its replacement from resourceVersion %s to %s", recreated.ResourceVersion, etcd.ResourceVersion)
	}
}

func TestAFinalizingPassFromAStaleReadTouchesNoOtherEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "finalized"
	createClass(t, newClass("finalized", "Delete"))
	create(t, controlPlane(ns, cp, "finalized"))
	predecessor := waitEtcd(t, ns, cp, nil)
	takeAway(t, ns, cp)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &appsv1.StatefulSet{}))
	})
	foreign := plainSet(ns, cp+"-etcd")
	create(t, foreign)
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*appsv1.StatefulSet); ok {
				predecessor.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	stands := func(pass string) {
		t.Helper()
		etcd := &appsv1.StatefulSet{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(foreign), etcd); err != nil || etcd.UID != foreign.UID || !etcd.DeletionTimestamp.IsZero() {
			t.Errorf("%s deleted the StatefulSet standing under the name: %v, UID %s of %s, deletionTimestamp %v", pass, err, etcd.UID, foreign.UID, etcd.DeletionTimestamp)
		}
	}

	if _, err := passOf(t, builder(stale, stale, revision), ns, cp); !apierrors.IsConflict(err) {
		t.Errorf("a finalizing pass whose reads still return the deleted StatefulSet returned %v, want a conflict", err)
	}
	stands("a finalizing pass whose reads still return the deleted StatefulSet")

	create(t, ownClaim(getControlPlane(t, ns, cp), 0, "finalized"))
	if _, err := passOf(t, operatorAt(stale, revision), ns, cp); err != nil {
		t.Errorf("a finalizing pass from a cache that still holds the deleted StatefulSet returned %v", err)
	}
	stands("a finalizing pass from a cache that still holds the deleted StatefulSet")
	untouched(t, ns, contract.EtcdClaimName(cp, 0))
}

func TestReclaimingFromAStaleListDeletesNoOtherClaim(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reclaimed"
	createClass(t, newClass("reclaimed", "Delete"))
	create(t, controlPlane(ns, cp, "reclaimed"))
	etcd := waitEtcd(t, ns, cp, nil)
	name := contract.EtcdClaimName(cp, 0)
	create(t, ownClaim(getControlPlane(t, ns, cp), 0, "reclaimed"))
	predecessor := getClaim(t, ns, name)
	takeAway(t, ns, cp)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(etcd), &appsv1.StatefulSet{}))
	})
	removeClaim(t, ns, name)
	create(t, claim(ns, name, nil))
	successor := getClaim(t, ns, name)
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if claims, ok := list.(*corev1.PersistentVolumeClaimList); ok {
				claims.Items = []corev1.PersistentVolumeClaim{*predecessor.DeepCopy()}
			}
			return nil
		},
	})
	if _, err := passOf(t, builder(stale, stale, revision), ns, cp); !apierrors.IsConflict(err) {
		t.Errorf("a finalizing pass whose list still returns the reclaimed claim returned %v, want a conflict", err)
	}
	if pvc := getClaim(t, ns, name); pvc.UID != successor.UID || !pvc.DeletionTimestamp.IsZero() {
		t.Errorf("a finalizing pass whose list still returns the reclaimed claim deleted the one standing under its name: UID %s of %s, deletionTimestamp %v", pvc.UID, successor.UID, pvc.DeletionTimestamp)
	}
}

func TestHighAvailabilityOnAFormedEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "growing"
	createClass(t, newClass("growing", "Retain"))
	create(t, controlPlane(ns, cp, "growing"))
	waitEtcd(t, ns, cp, nil)
	readyOn(t, ns, cp)
	for _, step := range []struct {
		name            string
		ha              lodiav1alpha1.HighAvailability
		wanted, runs    int32
		spread          int
		said, oncetaken string
	}{
		{"added", lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}, 3, 1, 2, "has quorum, 1 of 3 members serving", "has quorum, 3 of 3 members serving"},
		{"taken off", lodiav1alpha1.HighAvailability{}, 1, 3, 0, "has quorum, 1 of 1 members serving", "has quorum, 1 of 1 members serving"},
	} {
		t.Run(step.name, func(t *testing.T) {
			setHighAvailability(t, ns, cp, step.ha)
			etcd := waitEtcd(t, ns, cp, func(etcd *appsv1.StatefulSet) error {
				if wanted, err := engine.WantedMembers(etcd); err != nil || wanted != step.wanted {
					return fmt.Errorf("the StatefulSet records %d wanted members (%w), want %d", wanted, err, step.wanted)
				}
				return nil
			})
			if spread := len(etcd.Spec.Template.Spec.TopologySpreadConstraints); *etcd.Spec.Replicas != step.runs || spread != step.spread {
				t.Errorf("the builder left %d replicas and spreads the members by %d constraints, want the %d that the members' controller has set and %d", *etcd.Spec.Replicas, spread, step.runs, step.spread)
			}
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, step.said)
			serve(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, step.oncetaken)
			if replicas := *getEtcd(t, ns, cp).Spec.Replicas; replicas != step.wanted {
				t.Errorf("the members' controller has set %d replicas, and %d stand", step.wanted, replicas)
			}
		})
	}
}

func setHighAvailability(t *testing.T, ns, cp string, ha lodiav1alpha1.HighAvailability) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := getControlPlane(t, ns, cp)
		fresh.Spec.HighAvailability = ha
		return k8s.Update(t.Context(), fresh)
	})
}

func claim(ns, name string, labels map[string]string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}
}

func classed(pvc *corev1.PersistentVolumeClaim, class string) *corev1.PersistentVolumeClaim {
	pvc.Annotations = map[string]string{lodiav1alpha1.DatastoreClassAnnotation: class}
	return pvc
}

func ownClaim(cp *lodiav1alpha1.ControlPlane, ordinal int, class string) *corev1.PersistentVolumeClaim {
	return classed(claim(cp.Namespace, contract.EtcdClaimName(cp.Name, ordinal), map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID)}), class)
}

func getClaim(t *testing.T, ns, name string) *corev1.PersistentVolumeClaim {
	t.Helper()
	pvc := &corev1.PersistentVolumeClaim{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, pvc); err != nil {
		t.Fatal(err)
	}
	return pvc
}

func removeClaim(t *testing.T, ns, name string) {
	t.Helper()
	pvc := getClaim(t, ns, name)
	if err := k8s.Delete(t.Context(), pvc); err != nil {
		t.Fatal(err)
	}
	pvc = getClaim(t, ns, name)
	patch := client.MergeFrom(pvc.DeepCopy())
	pvc.Finalizers = nil
	if err := k8s.Patch(t.Context(), pvc, patch); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &corev1.PersistentVolumeClaim{}))
	})
}

func gone(err error) error {
	switch {
	case err == nil:
		return errors.New("still there")
	case !apierrors.IsNotFound(err):
		return err
	}
	return nil
}

func untouched(t *testing.T, ns, name string) {
	t.Helper()
	if pvc := getClaim(t, ns, name); !pvc.DeletionTimestamp.IsZero() {
		t.Errorf("claim %s is being deleted", name)
	}
}

func deleted(t *testing.T, ns, name string) {
	t.Helper()
	pvc := &corev1.PersistentVolumeClaim{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, pvc); !apierrors.IsNotFound(err) && (err != nil || pvc.DeletionTimestamp.IsZero()) {
		t.Errorf("want claim %s deleted, got %v, deletionTimestamp %v", name, err, pvc.DeletionTimestamp)
	}
}

func TestVolumesExist(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("reused", "Delete"))
	create(t, claim(ns, "data-dev-etcd-0", nil))
	create(t, claim(ns, "data-dev-etcd-1", map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: "11111111-2222-3333-4444-555555555555"}))
	create(t, claim(ns, "data-dev-etcd-scratch", nil))
	create(t, controlPlane(ns, "dev", "reused"))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonVolumesExist,
		"data-dev-etcd-0, data-dev-etcd-1 of another ControlPlane stand where the etcd of dev would be created: delete them to start empty, or keep them, and this ControlPlane waits")
	if condition := meta.FindStatusCondition(getControlPlane(t, ns, "dev").Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); strings.Contains(condition.Message, "scratch") {
		t.Errorf("a claim that the StatefulSet does not attach holds it back: %s", condition.Message)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no StatefulSet on another ControlPlane's claims, got %v", err)
	}

	removeClaim(t, ns, "data-dev-etcd-0")
	removeClaim(t, ns, "data-dev-etcd-1")
	settle(t, ns, "dev")
	waitEtcd(t, ns, "dev", nil)
}

func TestForeignEtcd(t *testing.T) {
	t.Parallel()
	createClass(t, newClass("foreign", "Delete"))
	rows := []struct {
		name, cp string
		labels   map[string]string
		owners   []metav1.OwnerReference
		message  string
	}{
		{"no controller", "orphaned", nil, nil, "StatefulSet orphaned-etcd is not this ControlPlane's, it has no controller: delete it and its claims to start empty, or keep them, and this ControlPlane waits"},
		{"another ControlPlane", "succeeded", map[string]string{lodiav1alpha1.ControlPlaneLabel: "succeeded"}, []metav1.OwnerReference{{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "succeeded", UID: "11111111-2222-3333-4444-555555555555",
			Controller: new(true), BlockOwnerDeletion: new(true),
		}}, "StatefulSet succeeded-etcd is not this ControlPlane's, its controller is ControlPlane succeeded with UID 11111111-2222-3333-4444-555555555555"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ns := namespace(t)
			etcd := plainSet(ns, row.cp+"-etcd", row.owners...)
			etcd.Labels = row.labels
			create(t, etcd)
			create(t, controlPlane(ns, row.cp, "foreign"))
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonVolumesExist, row.message)
			if after := datastoreAsks(t, ns, row.cp); after != time.Minute {
				t.Errorf("a foreign StatefulSet requeues after %s, want a minute: nothing reports its deletion", after)
			}
			settle(t, ns, row.cp)
			if datastore := getControlPlane(t, ns, row.cp).Status.Datastore; datastore != (lodiav1alpha1.DatastoreStatus{}) {
				t.Errorf("status.datastore %+v describes an etcd of another ControlPlane", datastore)
			}
			if again := getEtcd(t, ns, row.cp); again.ResourceVersion != etcd.ResourceVersion {
				t.Errorf("the StatefulSet moved from resourceVersion %s to %s: owners %+v", etcd.ResourceVersion, again.ResourceVersion, again.OwnerReferences)
			}

			if err := k8s.Delete(t.Context(), getControlPlane(t, ns, row.cp)); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: row.cp}, &lodiav1alpha1.ControlPlane{}))
			})
			if again := getEtcd(t, ns, row.cp); again.ResourceVersion != etcd.ResourceVersion || !again.DeletionTimestamp.IsZero() {
				t.Errorf("the deletion touched the StatefulSet: resourceVersion %s to %s, deletionTimestamp %v", etcd.ResourceVersion, again.ResourceVersion, again.DeletionTimestamp)
			}
		})
	}
}

func TestStorageAtCreation(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("grown", "Retain"))
	create(t, controlPlane(ns, "grown", "grown"))
	waitEtcd(t, ns, "grown", nil)

	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "grown"}, class); err != nil {
		t.Fatal(err)
	}
	class.Spec.Storage = lodiav1alpha1.EtcdStorage{StorageClassName: "fast", Size: resource.MustParse("24Gi"), ReclaimPolicy: "Retain"}
	class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	if err := k8s.Update(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	grantClass(t, ns, "grown", "grown")
	etcd := waitEtcd(t, ns, "grown", func(etcd *appsv1.StatefulSet) error {
		if quota := engine.Quota(etcd).String(); quota != "3Gi" {
			return fmt.Errorf("quota %s, the class edit has not reached the StatefulSet", quota)
		}
		return nil
	})
	if class := etcd.Spec.VolumeClaimTemplates[0].Spec.StorageClassName; class != nil || volume(etcd) != "16Gi" {
		t.Errorf("the claims are of storage class %v with %s: the storage changed after the creation", class, volume(etcd))
	}
	if got := etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; got != "2" {
		t.Errorf("class generation %s recorded, want 2", got)
	}
}

func TestAClaimBeingDeletedStillHoldsTheDataOfItsEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "beside"
	createClass(t, newClass("beside", "Retain"))
	create(t, controlPlane(ns, cp, "beside"))
	previous := waitEtcd(t, ns, cp, nil)
	terminating := ownClaim(getControlPlane(t, ns, cp), 0, "beside")
	terminating.Finalizers = []string{"lodia.io/test"}
	create(t, terminating)
	t.Cleanup(func() {
		patch := client.MergeFrom(terminating.DeepCopy())
		terminating.Finalizers = nil
		if err := k8s.Patch(context.Background(), terminating, patch); err != nil {
			t.Error(err)
		}
	})
	if err := k8s.Delete(t.Context(), terminating); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), previous); err != nil {
		t.Fatal(err)
	}
	again := waitEtcd(t, ns, cp, func(again *appsv1.StatefulSet) error {
		if again.UID == previous.UID {
			return errors.New("the StatefulSet has not been created again yet")
		}
		return nil
	})
	if birth, err := engine.BirthOf(again); birth != nil || err != nil {
		t.Errorf("the StatefulSet made again beside a claim that is being deleted records the birth %+v (%v), want none", birth, err)
	}
	if pvc := getClaim(t, ns, terminating.Name); pvc.DeletionTimestamp.IsZero() {
		t.Errorf("claim %s is not being deleted", pvc.Name)
	}
}

func TestRecordedClass(t *testing.T) {
	ns := namespace(t)
	first := newClass("default-first", "Retain")
	first.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	first.Spec.Storage.Size = resource.MustParse("17Gi")
	createClass(t, first)
	create(t, controlPlane(ns, "dev", ""))
	etcd := waitEtcd(t, ns, "dev", nil)
	if got := etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation]; got != "default-first" {
		t.Fatalf("class %s recorded, want default-first", got)
	}
	create(t, ownClaim(getControlPlane(t, ns, "dev"), 0, "default-first"))
	settle(t, ns, "dev")

	second := newClass("default-second", "Delete")
	second.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	second.Spec.Storage.Size = resource.MustParse("18Gi")
	createClass(t, second)
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "default-first"}, first); err != nil {
		t.Fatal(err)
	}
	delete(first.Annotations, lodiav1alpha1.DefaultClassAnnotation)
	if err := k8s.Update(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, "dev")
	etcd = getEtcd(t, ns, "dev")
	if etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "default-first" || volume(etcd) != "17Gi" {
		t.Errorf("the StatefulSet follows class %s with %s, want default-first with 17Gi after the default moved", etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation], volume(etcd))
	}

	editClass(t, "default-first", func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	})
	grantClass(t, ns, "dev", "default-first")
	waitEtcd(t, ns, "dev", func(etcd *appsv1.StatefulSet) error {
		if got := engine.Quota(etcd).String(); got != "3Gi" {
			return fmt.Errorf("the StatefulSet's quota is %s after its recorded class was edited and granted, want 3Gi", got)
		}
		return nil
	})

	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
	})
	untouched(t, ns, "data-dev-etcd-0")
}

func datastoreAsks(t *testing.T, ns, name string) (after time.Duration) {
	t.Helper()
	r := operatorAt(k8s, revision)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cp := getControlPlane(t, ns, name)
		look, err := r.Datastore.Look(t.Context(), cp)
		if err != nil {
			return err
		}
		secrets := &metav1.PartialObjectMetadataList{}
		secrets.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
		if err := k8s.List(t.Context(), secrets, client.InNamespace(ns), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: name}); err != nil {
			return err
		}
		writes := objectwrite.Writer{Client: k8s, Live: k8s, Manager: contract.BuilderFieldManager, Memory: &objectwrite.Memory{}}.Pass(cp, false)
		certificates := r.PKI.Answer(t.Context(), cp, cp.Status.Endpoint, pki.Seen{Secrets: secrets.Items, NoEtcdYet: !look.HadEtcd(cp)}, &pki.Memory{})
		built := r.Datastore.Build(t.Context(), cp, writes, &datastore.Memory{}, look, secrets.Items, certificates)
		after = built.Again
		return errors.Join(certificates.Err, built.Err)
	}); err != nil {
		t.Fatal(err)
	}
	return after
}

func TestClassSurvivesTheEtcd(t *testing.T) {
	ns := namespace(t)
	first := newClass("survivor-first", "Retain")
	first.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	first.Spec.Storage.Size = resource.MustParse("17Gi")
	createClass(t, first)
	create(t, controlPlane(ns, "dev", ""))
	etcd := waitEtcd(t, ns, "dev", nil)
	create(t, ownClaim(getControlPlane(t, ns, "dev"), 0, "survivor-first"))
	settle(t, ns, "dev")

	second := newClass("survivor-second", "Delete")
	second.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	second.Spec.Storage.Size = resource.MustParse("18Gi")
	createClass(t, second)
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "survivor-first"}, first); err != nil {
		t.Fatal(err)
	}
	delete(first.Annotations, lodiav1alpha1.DefaultClassAnnotation)
	if err := k8s.Update(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	waitEtcd(t, ns, "dev", func(again *appsv1.StatefulSet) error {
		if again.UID == etcd.UID {
			return errors.New("the StatefulSet has not been created again yet")
		}
		if class, size := again.Annotations[lodiav1alpha1.DatastoreClassAnnotation], volume(again); class != "survivor-first" || size != "17Gi" {
			return fmt.Errorf("the StatefulSet created again follows class %s with %s, want survivor-first, which its claims record, with 17Gi", class, size)
		}
		return nil
	})

	if err := k8s.Delete(t.Context(), newClass("survivor-first", "")); err != nil {
		t.Fatal(err)
	}
	create(t, controlPlane(ns, "probe", "survivor-first"))
	waitCondition(t, ns, "probe", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass survivor-first does not exist")
	if err := k8s.Delete(t.Context(), getEtcd(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound,
		"DatastoreClass survivor-first, which the claims of this ControlPlane record, does not exist")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no StatefulSet while the class its claims record is gone, got %v", err)
	}
	if after := datastoreAsks(t, ns, "dev"); after != time.Minute {
		t.Errorf("a class the claims record and that is gone requeues after %s, want a minute: the claims are outside the cache", after)
	}

	createClass(t, newClass("survivor-first", "Retain"))
	waitEtcd(t, ns, "dev", func(again *appsv1.StatefulSet) error {
		if class := again.Annotations[lodiav1alpha1.DatastoreClassAnnotation]; class != "survivor-first" {
			return fmt.Errorf("the StatefulSet follows class %s, want survivor-first", class)
		}
		return nil
	})
}

func withoutCertificates(etcd *appsv1.StatefulSet) appsv1.StatefulSetSpec {
	spec := etcd.DeepCopy().Spec
	spec.Template.Spec.Volumes = slices.DeleteFunc(spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Secret != nil })
	return spec
}

func waitDeleted(t *testing.T, ns, cp string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if err := etcdtest.Collect(t.Context(), k8s, ns, cp); err != nil {
			return err
		}
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp}, &lodiav1alpha1.ControlPlane{}))
	})
}

func TestClassGone(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "kept"
	class := fullClass("vanishing")
	class.Spec.Storage.ReclaimPolicy = "Delete"
	createClass(t, class)
	create(t, controlPlane(ns, cp, "vanishing"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp)
	before := getEtcd(t, ns, cp)

	if err := k8s.Delete(t.Context(), newClass("vanishing", "")); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members serving")

	renewed := renewCertificates(t, ns, cp)
	after := waitEtcd(t, ns, cp, namesGeneration(renewed))
	if got, want := withoutCertificates(after), withoutCertificates(before); !reflect.DeepEqual(got, want) {
		t.Errorf("the StatefulSet's fields from the gone class moved:\n got %+v\nwant %+v", got, want)
	}
	for _, key := range []string{lodiav1alpha1.DatastoreClassAnnotation, lodiav1alpha1.DatastoreClassUIDAnnotation, lodiav1alpha1.DatastoreClassGenerationAnnotation} {
		if after.Annotations[key] != before.Annotations[key] {
			t.Errorf("annotation %s moved from %q to %q", key, before.Annotations[key], after.Annotations[key])
		}
	}
	readyOn(t, ns, cp)

	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	waitDeleted(t, ns, cp)
	untouched(t, ns, "data-kept-etcd-0")
}

func TestDeletion(t *testing.T) {
	t.Parallel()
	for _, policy := range []string{"Delete", "Retain"} {
		t.Run(policy, func(t *testing.T) {
			ns := namespace(t)
			className := "reclaim-" + strings.ToLower(policy)
			createClass(t, newClass(className, policy))
			create(t, controlPlane(ns, "dev", className))
			waitEtcd(t, ns, "dev", nil)
			readyOn(t, ns, "dev")
			etcd, cp := getEtcd(t, ns, "dev"), getControlPlane(t, ns, "dev")

			previous := cp.DeepCopy()
			previous.UID = "11111111-2222-3333-4444-555555555555"
			create(t, ownClaim(previous, 1, className))
			create(t, claim(ns, "someone-elses", nil))
			if pvc := getClaim(t, ns, "data-dev-etcd-0"); pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) || pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != className {
				t.Fatalf("the StatefulSet's claim carries labels %v and annotations %v, want the ControlPlane's UID %s and the class %s", pvc.Labels, pvc.Annotations, cp.UID, className)
			}

			held := client.MergeFrom(etcd.DeepCopy())
			etcd.Finalizers = append(etcd.Finalizers, "lodia.io/test")
			if err := k8s.Patch(t.Context(), etcd, held); err != nil {
				t.Fatal(err)
			}
			if err := k8s.Delete(t.Context(), cp); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				if etcd = getEtcd(t, ns, "dev"); etcd.DeletionTimestamp.IsZero() {
					return errors.New("the StatefulSet is not being deleted")
				}
				return nil
			})
			if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
				t.Fatal("the finalizer left before the StatefulSet was gone")
			}
			waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted: the StatefulSet goes, then its snapshots and its claims as the class says")
			if ready := getControlPlane(t, ns, "dev").Status.Datastore.ReadyReplicas; ptr.Deref(ready, 0) != 1 {
				t.Errorf("status.datastore.readyReplicas is %d while the StatefulSet that is going still has its member, want 1", ptr.Deref(ready, 0))
			}
			untouched(t, ns, "data-dev-etcd-0")
			untouched(t, ns, "data-dev-etcd-1")
			if err := k8s.Delete(t.Context(), waitPolicy(t, ns, "dev", nil)); err != nil {
				t.Fatal(err)
			}

			released := client.MergeFrom(etcd.DeepCopy())
			etcd.Finalizers = nil
			if err := k8s.Patch(t.Context(), etcd, released); err != nil {
				t.Fatal(err)
			}
			waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, "the StatefulSet is gone, and its claims go as the class says once its pods have ended: dev-etcd-0")
			untouched(t, ns, "data-dev-etcd-0")
			if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
				t.Fatal("the finalizer left before the pods were gone")
			}
			waitDeleted(t, ns, "dev")
			if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &appsv1.StatefulSet{})); err != nil {
				t.Errorf("the StatefulSet: %v", err)
			}
			if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &networkingv1.NetworkPolicy{})); err != nil {
				t.Errorf("a pass of the deletion wrote the NetworkPolicy again: %v", err)
			}
			if policy == "Delete" {
				deleted(t, ns, "data-dev-etcd-0")
			} else {
				untouched(t, ns, "data-dev-etcd-0")
			}
			untouched(t, ns, "data-dev-etcd-1")
			untouched(t, ns, "someone-elses")
		})
	}
}

func waitPolicy(t *testing.T, ns, cp string, check func(*networkingv1.NetworkPolicy) error) *networkingv1.NetworkPolicy {
	t.Helper()
	policy := &networkingv1.NetworkPolicy{}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, policy); err != nil {
			return err
		}
		if check != nil {
			return check(policy)
		}
		return nil
	})
	return policy
}

func policySpec(cp string) networkingv1.NetworkPolicySpec {
	return engine.NetworkPolicy(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: cp}}, operatorNamespace, network).Spec
}

func sameSpec(t *testing.T, got, want networkingv1.NetworkPolicySpec) {
	t.Helper()
	g, err := yaml.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	w, err := yaml.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(g, w) {
		t.Errorf("the NetworkPolicy's spec is\n%s\nwant\n%s", g, w)
	}
}

func TestNetworkPolicy(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const name = "plain"
	createClass(t, newClass("isolating", "Retain"))
	unblock := blockCertificates(t, ns, name)
	create(t, controlPlane(ns, name, "isolating"))
	waitCondition(t, ns, name, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for etcd's certificates")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "plain-etcd"}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no NetworkPolicy before the certificates, got %v", err)
	}

	unblock()
	policy := waitPolicy(t, ns, name, nil)
	sameSpec(t, policy.Spec, policySpec(name))
	if cp := getControlPlane(t, ns, name); !metav1.IsControlledBy(policy, cp) {
		t.Errorf("ownerReferences %+v, want the ControlPlane as the controller", policy.OwnerReferences)
	}
	settle(t, ns, name)
	if again := getPolicy(t, ns, name); again.ResourceVersion != policy.ResourceVersion {
		t.Fatalf("a further pass moved the NetworkPolicy from resourceVersion %s to %s", policy.ResourceVersion, again.ResourceVersion)
	}

	if err := k8s.Delete(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	again := waitPolicy(t, ns, name, func(p *networkingv1.NetworkPolicy) error {
		if p.UID == policy.UID {
			return errors.New("the deleted NetworkPolicy is still there")
		}
		return nil
	})
	sameSpec(t, again.Spec, policySpec(name))
}

func getPolicy(t *testing.T, ns, cp string) *networkingv1.NetworkPolicy {
	t.Helper()
	policy := &networkingv1.NetworkPolicy{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, policy); err != nil {
		t.Fatal(err)
	}
	return policy
}

func TestNetworkPolicyOfAnotherOwner(t *testing.T) {
	t.Parallel()
	createClass(t, newClass("policed", "Retain"))
	fence := metav1.OwnerReference{APIVersion: "example.com/v1", Kind: "Fence", Name: "edge", UID: "66666666-7777-8888-9999-000000000000", Controller: new(true)}
	rows := []struct {
		name, cp string
		labels   map[string]string
		owner    metav1.OwnerReference
		message  string
	}{
		{"a previous ControlPlane", "succeeded", map[string]string{lodiav1alpha1.ControlPlaneLabel: "succeeded"}, metav1.OwnerReference{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "succeeded", UID: "11111111-2222-3333-4444-555555555555",
			Controller: new(true), BlockOwnerDeletion: new(true),
		}, "NetworkPolicy succeeded-etcd is controlled by ControlPlane succeeded (UID 11111111-2222-3333-4444-555555555555)"},
		{"another controller, unlabelled", "fenced", nil, fence,
			"NetworkPolicy fenced-etcd is controlled by Fence edge (UID 66666666-7777-8888-9999-000000000000)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ns := namespace(t)
			foreign := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{
				Name: row.cp + "-etcd", Namespace: ns, Labels: row.labels, OwnerReferences: []metav1.OwnerReference{row.owner},
			}}
			create(t, foreign)
			create(t, controlPlane(ns, row.cp, "policed"))
			waitEtcd(t, ns, row.cp, namesGeneration(1))
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "0 of 1 members serving")
			serve(t, ns, row.cp)
			waitCondition(t, ns, row.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, row.message)
			if again := getPolicy(t, ns, row.cp); again.ResourceVersion != foreign.ResourceVersion {
				t.Fatalf("the NetworkPolicy another owner keeps moved from resourceVersion %s to %s: owners %+v", foreign.ResourceVersion, again.ResourceVersion, again.OwnerReferences)
			}

			if err := k8s.Delete(t.Context(), foreign); err != nil {
				t.Fatal(err)
			}
			settle(t, ns, row.cp)
			waitCondition(t, ns, row.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members serving")
			cp := getControlPlane(t, ns, row.cp)
			waitPolicy(t, ns, row.cp, func(p *networkingv1.NetworkPolicy) error {
				if !metav1.IsControlledBy(p, cp) {
					return fmt.Errorf("the NetworkPolicy is controlled by %v", metav1.GetControllerOf(p))
				}
				return nil
			})
		})
	}
}

func TestOwnerlessNetworkPolicyIsAdopted(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("adopting-policy", "Retain"))
	create(t, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "adopter-etcd", Namespace: ns},
		Spec: networkingv1.NetworkPolicySpec{
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     []networkingv1.NetworkPolicyIngressRule{{}},
		},
	})
	create(t, controlPlane(ns, "adopter", "adopting-policy"))
	cp := getControlPlane(t, ns, "adopter")
	policy := waitPolicy(t, ns, "adopter", func(p *networkingv1.NetworkPolicy) error {
		if !metav1.IsControlledBy(p, cp) {
			return fmt.Errorf("the NetworkPolicy is controlled by %v", metav1.GetControllerOf(p))
		}
		return nil
	})
	sameSpec(t, policy.Spec, policySpec("adopter"))
}

func applies(obj runtime.ApplyConfiguration, kind, name string) bool {
	o, ok := obj.(client.Object)
	return ok && o.GetObjectKind().GroupVersionKind().Kind == kind && o.GetName() == name
}

func TestAFailedNetworkPolicyCallKeepsTheConditionAndReportsWhatTheLookFound(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "flaky"
	createClass(t, newClass("flaking", "Retain"))
	create(t, controlPlane(ns, cp, "flaking"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp)
	waitPolicy(t, ns, cp, nil)
	takeAway(t, ns, cp)
	injected := errors.New("injected: the API server did not answer")
	const policy = cp + "-etcd"
	for _, row := range []struct {
		name  string
		funcs interceptor.Funcs
		err   error
	}{
		{"the read", interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*networkingv1.NetworkPolicy); ok && key.Name == policy {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		}}, injected},
		{"the apply, past its deadline", interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if applies(obj, "NetworkPolicy", policy) {
				return context.DeadlineExceeded
			}
			return c.Apply(ctx, obj, opts...)
		}}, context.DeadlineExceeded},
	} {
		t.Run(row.name, func(t *testing.T) {
			serve(t, ns, cp)
			if err := decide(t, operatorAt(k8s, revision), ns, cp); err != nil {
				t.Fatal(err)
			}
			taken := getControlPlane(t, ns, cp)
			if updated := taken.Status.Datastore.UpdatedReplicas; ptr.Deref(updated, 0) != 1 {
				t.Fatalf("status.datastore is %+v before the pass that fails, want the member counted as updated", taken.Status.Datastore)
			}
			edited := taken.DeepCopy()
			edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: fmt.Sprintf("edit-%d", taken.Generation)}
			if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
				t.Fatal(err)
			}
			setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
			failing := interceptor.NewClient(k8s, row.funcs)
			if err := decide(t, builder(failing, failing, revision), ns, cp); !errors.Is(err, row.err) {
				t.Fatalf("the pass returned %v, want %v", err, row.err)
			}
			status := getControlPlane(t, ns, cp).Status
			was, c := meta.FindStatusCondition(taken.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady), meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			if !reflect.DeepEqual(c, was) {
				t.Errorf("a pass that failed after an edit left DatastoreReady %+v, want %+v as before it", c, was)
			}
			if updated := status.Datastore.UpdatedReplicas; updated == nil || *updated != 0 {
				t.Errorf("status.datastore is %+v, want no member updated, as the pass found the StatefulSet", status.Datastore)
			}
		})
	}
}

func TestARefusedPolicyKeepsTheGenerationThroughAnEdit(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp, policy = "walled-edit", "walled-edit-etcd"
	createClass(t, newClass("walling-edit", "Retain"))
	refused := refusePolicy(t, ns, policy)
	create(t, controlPlane(ns, cp, "walling-edit"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	serve(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members serving; the API server refuses NetworkPolicy "+policy+": "+refused.of(policy))
	taken := getControlPlane(t, ns, cp)
	edited := taken.DeepCopy()
	edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
		t.Fatal(err)
	}
	reconciler := operatorAt(k8s, revision)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, reconciler, ns, cp); !apistatus.Refused(err) {
			return fmt.Errorf("a pass whose NetworkPolicy %s is refused returned %w, want the refusal", policy, err)
		}
		got := getControlPlane(t, ns, cp)
		c := meta.FindStatusCondition(got.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if got.Generation == taken.Generation {
			return fmt.Errorf("the edit has not landed")
		}
		if c == nil || c.ObservedGeneration != taken.Generation {
			return fmt.Errorf("DatastoreReady is %+v at generation %d, want the generation %d it described before the edit", c, got.Generation, taken.Generation)
		}
		return nil
	})
}

func TestAClassThatWaitsKeepsItsNoteBesideARefusedPolicy(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp, class, policy = "held-walled", "holding-walled", "held-walled-etcd"
	createClass(t, newClass(class, "Retain"))
	create(t, controlPlane(ns, cp, class))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp)
	refused := refusePolicy(t, ns, policy)
	if err := k8s.Delete(t.Context(), waitPolicy(t, ns, cp, nil)); err != nil {
		t.Fatal(err)
	}
	editClass(t, class, quota("3Gi"))
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"has quorum, 1 of 1 members serving; the API server refuses NetworkPolicy "+policy+": "+refused.of(policy)+"; DatastoreClass "+class+" generation 2 is not applied yet: Progressing says what it waits for")
}
