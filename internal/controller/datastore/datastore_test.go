// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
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
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	k8s            client.WithWatch
	cached         client.Client
	apiReader      client.Reader
	asOperator     *rest.Config
	managerReads   *reads
	rehearsalReads *reads
	managerLatches *datastore.Latches
	etcd           string
)

type reads struct {
	client.Client
	mu        sync.Mutex
	etcdReady map[client.ObjectKey]druidv1alpha1.Condition
	begun     map[client.ObjectKey]types.UID
	paused    map[client.ObjectKey]int64
	passes    map[client.ObjectKey]int
	left      map[string]bool
	missed    map[client.ObjectKey]bool
}

func newReads(c client.Client) *reads {
	return &reads{Client: c, etcdReady: map[client.ObjectKey]druidv1alpha1.Condition{}, begun: map[client.ObjectKey]types.UID{}, paused: map[client.ObjectKey]int64{}, passes: map[client.ObjectKey]int{}, left: map[string]bool{}, missed: map[client.ObjectKey]bool{}}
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
	switch read := obj.(type) {
	case *druidv1alpha1.Etcd:
		if ready := druidv1alpha1.GetCondition(read, druidv1alpha1.ConditionTypeReady); ready != nil {
			r.etcdReady[key] = *ready
		}
	case *lodiav1alpha1.ControlPlane:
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

func (r *reads) readyOf(key client.ObjectKey) *druidv1alpha1.Condition {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ready, ok := r.etcdReady[key]; ok {
		return &ready
	}
	return nil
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

var newDruid = buildertest.Druid

func builder(c client.Client, reader client.Reader, operatorRevision string) *controlplane.Reconciler {
	b := buildertest.Builder(c, reader, operatorRevision)
	b.Datastore.EtcdClient, b.Datastore.Store, b.Parts.GatewayAPI = dialRestored, managerStore, false
	return buildertest.Drive(b)
}

func operatorAt(c client.Client, operatorRevision string) *controlplane.Reconciler {
	return builder(c, k8s, operatorRevision)
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the datastore tests")
	env := buildertest.Start(testenv.Options{Scheme: testenv.Scheme(druidv1alpha1.AddToScheme), EnforceOwnerReferences: true})
	k8s, etcd = env.Client, env.Etcd()
	if err := buildertest.Node(context.Background(), k8s, "node", "192.0.2.10"); err != nil {
		env.Fatal("node", err)
	}
	asOperator = env.AsController(controlplane.Name, "datastore")
	mgr := env.Manager(asOperator, false, operator.DiscoveryConfig{})
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		env.Fatal("records", err)
	}
	record, recording, reader := recorded()
	rehearsalRecord, rehearsalRecording, rehearsalReader := recorded()
	managerReads, rehearsalReads = newReads(recording), newReads(rehearsalRecording)
	built := builder(managerReads, reader, revision)
	built.Record, managerLatches = record, built.Datastore.Latches
	if err := built.SetupWithManager(mgr, 10); err != nil {
		env.Fatal("controller", err)
	}
	if err := (&datastore.BackupRehearsalReconciler{Client: rehearsalReads, Reader: rehearsalReader, Record: rehearsalRecord, Druid: newDruid(), Clock: clock.RealClock{}, Places: &rehearsal.Places{}}).SetupWithManager(mgr, 10); err != nil {
		env.Fatal("backup rehearsal reconciler", err)
	}
	ctx := env.StartManager(mgr)
	for _, obj := range []client.Object{&lodiav1alpha1.Backup{}, &druidv1alpha1.EtcdOpsTask{}, &druidv1alpha1.EtcdCopyBackupsTask{}, &batchv1.Job{}} {
		if _, err := mgr.GetCache().GetInformer(ctx, obj); err != nil {
			env.Fatal("informer", err)
		}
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
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi"), ReclaimPolicy: reclaimPolicy}},
	}
}

func fullClass(name, credentialsNamespace string) *lodiav1alpha1.DatastoreClass {
	return &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Etcd: &lodiav1alpha1.EtcdSettings{
				QuotaBackendBytes:  new(resource.MustParse("2Gi")),
				AutoCompactionMode: "revision", AutoCompactionRetention: "1000",
				DefragmentationSchedule: "0 3 * * *",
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
					SecretRef: lodiav1alpha1.SecretReference{Name: "s3", Namespace: credentialsNamespace},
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

func credentials(ns string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: ns},
		Data:       map[string][]byte{"accessKeyID": []byte("spike-access"), "secretAccessKey": []byte("spike-secret-key"), "s3ForcePathStyle": []byte("true")},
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

func getEtcd(t *testing.T, ns, cp string) *druidv1alpha1.Etcd {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, etcd); err != nil {
		t.Fatal(err)
	}
	return etcd
}

func waitEtcd(t *testing.T, ns, cp string, check func(*druidv1alpha1.Etcd) error) *druidv1alpha1.Etcd {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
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

func namedGeneration(etcd *druidv1alpha1.Etcd) (int, error) {
	if etcd.Spec.Etcd.ClientUrlTLS == nil || etcd.Spec.Etcd.PeerUrlTLS == nil || etcd.Spec.Backup.TLS == nil {
		return 0, fmt.Errorf("TLS is not set on client, peer and backup together: %+v", etcd.Spec)
	}
	var names []string
	generations := map[int]bool{}
	for _, tls := range []druidv1alpha1.TLSConfig{*etcd.Spec.Etcd.ClientUrlTLS, etcd.Spec.Etcd.PeerUrlTLS.TLSConfig, *etcd.Spec.Backup.TLS} {
		for _, ref := range []corev1.SecretReference{tls.TLSCASecretRef.SecretReference, tls.ServerTLSSecretRef, tls.ClientTLSSecretRef} {
			if ref.Name == "" {
				continue
			}
			names = append(names, ref.Name)
			generation, err := strconv.Atoi(ref.Name[strings.LastIndex(ref.Name, "-")+1:])
			if err != nil {
				return 0, fmt.Errorf("%s names no generation", ref.Name)
			}
			generations[generation] = true
		}
	}
	if len(generations) != 1 {
		return 0, fmt.Errorf("the TLS blocks mix generations: %s", strings.Join(names, ", "))
	}
	for generation := range generations {
		return generation, nil
	}
	return 0, nil
}

func namesGeneration(want int) func(*druidv1alpha1.Etcd) error {
	return func(etcd *druidv1alpha1.Etcd) error {
		got, err := namedGeneration(etcd)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("the Etcd names generation %d, want %d", got, want)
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

func tls(c *druidv1alpha1.TLSConfig) string {
	if c == nil {
		return ""
	}
	return fmt.Sprintf("ca %s/%s server %s client %s", c.TLSCASecretRef.Name, ptr.Deref(c.TLSCASecretRef.DataKey, ""), c.ServerTLSSecretRef.Name, c.ClientTLSSecretRef.Name)
}

func peerTLS(etcd *druidv1alpha1.Etcd) string {
	if etcd.Spec.Etcd.PeerUrlTLS == nil {
		return ""
	}
	return tls(&etcd.Spec.Etcd.PeerUrlTLS.TLSConfig)
}

func quantity(q *resource.Quantity) string {
	if q == nil {
		return ""
	}
	return q.String()
}

func resources(r *corev1.ResourceRequirements) string {
	if r == nil {
		return ""
	}
	return fmt.Sprintf("requests cpu=%s memory=%s limits memory=%s", r.Requests.Cpu(), r.Requests.Memory(), r.Limits.Memory())
}

func TestFinalizerAndEtcdFromClass(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	create(t, credentials(credentialsNamespace))
	mapped := fullClass("mapped", credentialsNamespace)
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
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd before the first certificate generation, got %v", err)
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
	tenantNamespace := &corev1.Namespace{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: ns}, tenantNamespace); err != nil {
		t.Fatal(err)
	}
	store := ptr.Deref(etcd.Spec.Backup.Store, druidv1alpha1.StoreSpec{})
	rows := []struct {
		field     string
		got, want any
	}{
		{"spec.replicas", etcd.Spec.Replicas, int32(1)},
		{"etcd.quotaBackendBytes → spec.etcd.quota", quantity(etcd.Spec.Etcd.Quota), "2Gi"},
		{"etcd.autoCompactionMode → spec.sharedConfig.autoCompactionMode", ptr.Deref(etcd.Spec.Common.AutoCompactionMode, ""), druidv1alpha1.Revision},
		{"etcd.autoCompactionRetention → spec.sharedConfig.autoCompactionRetention", ptr.Deref(etcd.Spec.Common.AutoCompactionRetention, ""), "1000"},
		{"etcd.defragmentationSchedule → spec.etcd.defragmentationSchedule", ptr.Deref(etcd.Spec.Etcd.DefragmentationSchedule, ""), "0 3 * * *"},
		{"etcd.resources → spec.etcd.resources", resources(etcd.Spec.Etcd.Resources), "requests cpu=30m memory=150M limits memory=2Gi"},
		{"etcd.sidecarResources over the defaults → spec.backup.resources", resources(etcd.Spec.Backup.Resources), "requests cpu=50m memory=200Mi limits memory=1536Mi"},
		{"etcd.resources' memory limit → spec.etcd.env", etcd.Spec.Etcd.EnvVar, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1932735276"}}},
		{"no GOMEMLIMIT → spec.backup.env", etcd.Spec.Backup.EnvVar, []corev1.EnvVar(nil)},
		{"storage.storageClassName → spec.storageClass", ptr.Deref(etcd.Spec.StorageClass, ""), "fast"},
		{"storage.size → spec.storageCapacity", quantity(etcd.Spec.StorageCapacity), "20Gi"},
		{"backup.store.provider → spec.backup.store.provider", ptr.Deref(store.Provider, ""), druidv1alpha1.StorageProvider("S3")},
		{"backup.store.bucket → spec.backup.store.container", ptr.Deref(store.Container, ""), "lodia-backups"},
		{"backup.store.prefix → spec.backup.store.prefix, the namespace's and the ControlPlane's UIDs below the class's prefix", store.Prefix, "prod/" + string(tenantNamespace.UID) + "/controlplanes/" + string(cp.UID)},
		{"backup.store.endpoint → spec.backup.store.endpointOverride", ptr.Deref(store.EndpointOverride, ""), "https://s3.example.test"},
		{"backup.store.secretRef → spec.backup.store.secretRef, the copy in the namespace", ptr.Deref(store.SecretRef, corev1.SecretReference{}).Name, "dev-etcd-backup"},
		{"backup.fullSnapshotSchedule → spec.backup.fullSnapshotSchedule", ptr.Deref(etcd.Spec.Backup.FullSnapshotSchedule, ""), "0 2 * * *"},
		{"backup.deltaSnapshotPeriod → spec.backup.deltaSnapshotPeriod", ptr.Deref(etcd.Spec.Backup.DeltaSnapshotPeriod, metav1.Duration{}).Duration, 5 * time.Minute},
		{"backup.retention.fullSnapshots → spec.backup.garbageCollectionPolicy", ptr.Deref(etcd.Spec.Backup.GarbageCollectionPolicy, ""), druidv1alpha1.GarbageCollectionPolicy("LimitBased")},
		{"backup.retention.fullSnapshots → spec.backup.maxBackupsLimitBasedGC", ptr.Deref(etcd.Spec.Backup.MaxBackupsLimitBasedGC, 0), int32(30)},
		{"placement.nodeSelector → spec.schedulingConstraints.affinity", etcd.Spec.SchedulingConstraints.Affinity, &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
				{Key: "node-role.example.com/control-planes", Operator: corev1.NodeSelectorOpIn, Values: []string{"true"}},
			}}}},
		}}},
		{"placement.tolerations → spec.schedulingConstraints.tolerations", etcd.Spec.SchedulingConstraints.Tolerations,
			[]corev1.Toleration{{Key: "control-planes", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}},
		{"placement.priorityClassName → spec.priorityClassName", ptr.Deref(etcd.Spec.PriorityClassName, ""), "control-plane"},
		{"generation 1 → spec.etcd.clientUrlTls", tls(etcd.Spec.Etcd.ClientUrlTLS), "ca dev-etcd-ca-1/" + lodiav1alpha1.CACertKey + " server dev-etcd-server-1 client dev-etcd-client-1"},
		{"generation 1 → spec.etcd.peerUrlTls", peerTLS(etcd), "ca dev-etcd-ca-1/" + lodiav1alpha1.CACertKey + " server dev-etcd-peer-1 client "},
		{"generation 1 → spec.backup.tls", tls(etcd.Spec.Backup.TLS), "ca dev-etcd-ca-1/" + lodiav1alpha1.CACertKey + " server dev-etcd-backup-restore-1 client dev-etcd-client-1"},
		{"the ControlPlane → metadata.labels", etcd.Labels[lodiav1alpha1.ControlPlaneLabel], "dev"},
		{"the ControlPlane → spec.labels", etcd.Spec.Labels[lodiav1alpha1.ControlPlaneLabel], "dev"},
		{"the ControlPlane → metadata.ownerReferences", etcd.OwnerReferences, []metav1.OwnerReference{{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "dev", UID: cp.UID, Controller: new(true), BlockOwnerDeletion: new(true),
		}}},
		{"the Etcd → status.datastore", cp.Status.Datastore, lodiav1alpha1.DatastoreStatus{
			ClassRef:     lodiav1alpha1.DatastoreClassStatus{Name: "mapped", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: mapped.UID, Generation: 1}},
			RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(1)), ReadyReplicas: new(int32(0))},
		}},
		{"the Etcd's store and recorded class → status.snapshots", cp.Status.Snapshots, lodiav1alpha1.SnapshotLocation{
			Provider: "S3", Endpoint: "https://s3.example.test", Bucket: "lodia-backups", Prefix: store.Prefix, DatastoreClassName: "mapped",
		}},
		{"the class → metadata.annotations[" + lodiav1alpha1.DatastoreClassAnnotation + "]", etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation], "mapped"},
		{"the class's UID → metadata.annotations[" + lodiav1alpha1.DatastoreClassUIDAnnotation + "]", etcd.Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation], string(mapped.UID)},
		{"the class's generation → metadata.annotations[" + lodiav1alpha1.DatastoreClassGenerationAnnotation + "]", etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation], "1"},
	}
	for _, row := range rows {
		t.Run(row.field, func(t *testing.T) {
			if !reflect.DeepEqual(row.got, row.want) {
				t.Errorf("got %+v, want %+v", row.got, row.want)
			}
		})
	}
}

func TestConditionsFromState(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("state", "Retain"))
	create(t, controlPlane(ns, "dev", "state"))

	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd dev-etcd")
	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*druidv1alpha1.Etcd); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}))
	if _, err := decide(t, builder(failing, failing, revision), ns, "dev"); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Etcd read fails returned %v, want the read's error", err)
	}
}

func TestEtcdRefused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("refused", "Retain"))
	refusal := refuseEtcds(t, ns)

	create(t, controlPlane(ns, "dev", "refused"))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonRefused,
		"the API server refuses Etcd dev-etcd on certificate generation 1 with the fields of DatastoreClass refused generation 1: "+refusal.of("dev-etcd"))
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd while the API server refuses it, got %v", err)
	}

	refusal.lift(t)
	touch(t, ns, "dev")
	waitEtcd(t, ns, "dev", namesGeneration(1))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd dev-etcd")
}

func TestARefusedApplyKeepsTheDatastoreThatRuns(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "kept"
	createClass(t, newClass("keeps-running", "Retain"))
	create(t, controlPlane(ns, cp, "keeps-running"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	reconciled(t, ns, cp)
	refuseEtcds(t, ns)
	renewCertificates(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members ready; the API server refuses Etcd "+cp+"-etcd on certificate generation 2")
	taken := getControlPlane(t, ns, cp)
	edited := taken.DeepCopy()
	edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
		t.Fatal(err)
	}
	reconciler := operatorAt(k8s, revision)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, reconciler, ns, cp); !apistatus.Refused(err) {
			return fmt.Errorf("a pass whose Etcd is refused returned %w", err)
		}
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.ObservedGeneration != taken.Generation {
			return fmt.Errorf("DatastoreReady is %+v after a pass at generation %d, want True Refused at %d", c, edited.Generation, taken.Generation)
		}
		return nil
	})
	got := getControlPlane(t, ns, cp)
	if ready := ptr.Deref(got.Status.Datastore.ReadyReplicas, 0); ready != 1 {
		t.Errorf("status.datastore.readyReplicas is %d while the API server refuses the Etcd, want the 1 that runs", ready)
	}
	if updated := ptr.Deref(got.Status.Datastore.UpdatedReplicas, 0); updated != 1 {
		t.Errorf("status.datastore.updatedReplicas is %d while the API server refuses the Etcd, want the 1 that runs the stored one", updated)
	}
}

func TestAPassReadsNoLeaseAndDialsNoEtcdOfATenantThatRestoresNothing(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "left-to-the-rehearsal"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	heldTenant(t, ns, cp, cp, nil)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionTrue {
		t.Fatalf("DatastoreReady is %+v before the pass, want it True", c)
	}
	r := builder(k8s, unread{k8s, "*v1.Lease"}, previousRevision)
	r.Datastore.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		t.Error("the pass dialled the etcd")
		return nil, errUnanswered
	}
	mustPass(t, r, ns, cp)
}

func TestACredentialsCopyTheAPIServerRefusesIsThePasssError(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "copy-refused"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("refused-copy", credentialsNamespace))
	create(t, controlPlane(ns, cp, "refused-copy"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	settle(t, ns, cp)
	takeAway(t, ns, cp)

	refused := refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}}, func() client.Object {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}}
	})
	if _, err := decide(t, operatorAt(k8s, revision), ns, cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose credentials copy is refused returned %v, want the refusal", err)
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"the API server refuses Secret "+cp+"-etcd-backup: "+refused.of(cp+"-etcd-backup")+"; DatastoreClass refused-copy is held: Secret "+cp+"-etcd-backup cannot be written")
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
	return refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{druidv1alpha1.SchemeGroupVersion.Group}, APIVersions: []string{"v1alpha1"}, Resources: []string{"etcds"}}, func() client.Object {
		return &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}, Spec: druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}}}
	})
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
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
			return fmt.Errorf("want no Etcd for a paused ControlPlane, got %w", err)
		}
		return nil
	})

	setPaused(t, ns, "dev", false)
	waitEtcd(t, ns, "dev", namesGeneration(1))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd dev-etcd")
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
			return errors.New("the Etcd of a paused ControlPlane is being deleted")
		}
		return namesGeneration(1)(etcd)
	})

	setPaused(t, ns, "dev", false)
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
	})
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{})); err != nil {
		t.Errorf("the Etcd: %v", err)
	}
}

func TestGenerationsMoveForward(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("forward", "Retain"))
	create(t, controlPlane(ns, "dev", "forward"))
	waitEtcd(t, ns, "dev", namesGeneration(1))
	readyOn(t, ns, "dev", 1)
	reconciled(t, ns, "dev")
	newest := renewCertificates(t, ns, "dev")
	waitEtcd(t, ns, "dev", namesGeneration(newest))

	putBack := takeSecret(t, ns, "dev-cakey-etcd")
	held := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: contract.EtcdCertificateSecretName("dev", contract.EtcdClientRole, newest)}, held); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(held.DeepCopy())
	held.Finalizers = []string{"lodia.io/test"}
	if err := k8s.Patch(t.Context(), held, patch); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, "dev")
	if err := namesGeneration(newest)(getEtcd(t, ns, "dev")); err != nil {
		t.Fatalf("a Secret of generation %d being deleted, generation 1 the newest complete: %v", newest, err)
	}

	putBack()
	readyOn(t, ns, "dev", newest)
	reconciled(t, ns, "dev")
	waitEtcd(t, ns, "dev", namesGeneration(newest+1))
	if err := k8s.Patch(t.Context(), held, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
		t.Fatal(err)
	}
}

func TestMountedSecretsMustExist(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "mounted"
	createClass(t, newClass("mounting", "Retain"))
	create(t, controlPlane(ns, cp, "mounting"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	reconciled(t, ns, cp)
	newest := renewCertificates(t, ns, cp)
	waitEtcd(t, ns, cp, namesGeneration(newest))
	readyOn(t, ns, cp, newest)

	putBack := takeSecret(t, ns, cp+"-cakey-etcd")
	lost := []string{contract.EtcdCertificateSecretName(cp, contract.EtcdClientRole, newest), contract.EtcdCertificateSecretName(cp, contract.EtcdServerRole, newest)}
	for _, name := range lost {
		buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, cp), name)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Secrets Etcd mounted-etcd mounts do not exist: "+strings.Join(lost, ", "))
	if err := namesGeneration(newest)(getEtcd(t, ns, cp)); err != nil {
		t.Fatalf("the Etcd left the generation it names for an older one: %v", err)
	}

	putBack()
	waitEtcd(t, ns, cp, namesGeneration(newest+1))
	readyOn(t, ns, cp, newest+1)
	takeSecret(t, ns, cp+"-cakey-etcd")
	terminating := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: contract.EtcdCertificateSecretName(cp, contract.EtcdCARole, newest+1)}, terminating); err != nil {
		t.Fatal(err)
	}
	held := client.MergeFrom(terminating.DeepCopy())
	terminating.Finalizers = []string{"lodia.io/test"}
	if err := k8s.Patch(t.Context(), terminating, held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), terminating); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	if err := k8s.Patch(t.Context(), terminating, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
		t.Fatal(err)
	}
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
	buildertest.DeleteSecret(t, k8s, getControlPlane(t, ns, cp), contract.EtcdCertificateSecretName(cp, contract.EtcdClientRole, next))
	mustPass(t, r, ns, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "mounts do not exist") {
		t.Errorf("DatastoreReady is %+v once a Secret of the generation is gone, want it to name the Secret", c)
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
		class.Spec.Storage.Size = resource.MustParse("9Gi")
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
	waitEtcd(t, ns, "unnamed", func(etcd *druidv1alpha1.Etcd) error {
		if size := quantity(etcd.Spec.StorageCapacity); size != "9Gi" {
			return fmt.Errorf("storageCapacity %s is not the default class's 9Gi", size)
		}
		return nil
	})
}

func TestBackupCredentialsCopied(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	createClass(t, fullClass("backed-up", credentialsNamespace))
	create(t, controlPlane(ns, "backed", "backed-up"))
	waitCondition(t, ns, "backed", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "DatastoreClass backed-up cannot be applied yet: its credentials Secret "+credentialsNamespace+"/s3 is missing")
	if after := datastoreAsks(t, ns, "backed"); after != time.Minute {
		t.Errorf("a class waiting on its credentials requeues after %s, want a minute: the class's Secret is outside the cache", after)
	}
	for _, name := range []string{"backed-etcd-compaction", "backed-etcd-copy"} {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &networkingv1.NetworkPolicy{}); err != nil {
			t.Errorf("NetworkPolicy %s while the class cannot be applied: %v, want it written before any Etcd", name, err)
		}
	}

	takeAway(t, ns, "backed")
	source := credentials(credentialsNamespace)
	create(t, source)
	if _, err := decide(t, operatorAt(k8s, revision), ns, "backed"); err != nil {
		t.Fatal(err)
	}
	if store := getEtcd(t, ns, "backed").Spec.Backup.Store; store == nil || ptr.Deref(store.SecretRef, corev1.SecretReference{}).Name != "backed-etcd-backup" {
		t.Errorf("the store does not name the copy: %+v", store)
	}
	cp := getControlPlane(t, ns, "backed")
	copied := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "backed-etcd-backup"}, copied); err != nil {
		t.Fatal(err)
	}
	want := source.Data
	want["region"] = []byte("eu-central-1")
	if !reflect.DeepEqual(copied.Data, want) {
		t.Errorf("data %q, want the class Secret's data with the region: %q", copied.Data, want)
	}
	if copied.Labels[lodiav1alpha1.ControlPlaneLabel] != "backed" {
		t.Errorf("labels %v lack %s=dev", copied.Labels, lodiav1alpha1.ControlPlaneLabel)
	}
	if len(copied.OwnerReferences) != 1 || copied.OwnerReferences[0].UID != cp.UID || !ptr.Deref(copied.OwnerReferences[0].Controller, false) {
		t.Errorf("ownerReferences %+v do not name the ControlPlane", copied.OwnerReferences)
	}

	ns = namespace(t)
	createClass(t, newClass("plain", "Retain"))
	create(t, controlPlane(ns, "plain", "plain"))
	etcd := waitEtcd(t, ns, "plain", nil)
	if etcd.Spec.Backup.Store != nil {
		t.Errorf("a class without backup.store rendered a store: %+v", etcd.Spec.Backup.Store)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "plain-etcd-backup"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("want no credentials copy without a store, got %v", err)
	}
}

func TestBackupPrefixHoldsNoName(t *testing.T) {
	t.Parallel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-v1"}}
	create(t, ns)
	credentialsNamespace := namespace(t)
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("nameless", credentialsNamespace))
	create(t, controlPlane(ns.Name, "v1", "nameless"))
	store := ptr.Deref(waitEtcd(t, ns.Name, "v1", nil).Spec.Backup.Store, druidv1alpha1.StoreSpec{})
	cp := getControlPlane(t, ns.Name, "v1")
	if want := "prod/" + string(ns.UID) + "/controlplanes/" + string(cp.UID); store.Prefix != want {
		t.Fatalf("ControlPlane v1 in namespace team-v1 has the backup prefix %q, want %q", store.Prefix, want)
	}

	injected := errors.New("injected: the API server did not answer")
	failing := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Namespace); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := decide(t, builder(failing, failing, revision), ns.Name, "v1"); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Namespace read fails returned %v, want the read's error", err)
	}
}

func readyOn(t *testing.T, ns, cp string, generation int) {
	t.Helper()
	runStatefulSet(t, ns, cp, generation)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Annotations[lodiav1alpha1.EtcdFormedAnnotation] != string(etcd.UID) || etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation] == "" {
			return fmt.Errorf("the manager has yet to write the mark or the request of Etcd %s: %v", etcd.Name, etcd.Annotations)
		}
		return nil
	})
}

func TestHeldClass(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "held"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("holding", credentialsNamespace))
	create(t, controlPlane(ns, cp, "holding"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)

	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "holding"}, class); err != nil {
		t.Fatal(err)
	}
	class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("3Gi"))
	if err := k8s.Update(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	grantClass(t, ns, cp, "holding")
	reconciled(t, ns, cp)
	renewed := renewCertificates(t, ns, cp)
	etcd := waitEtcd(t, ns, cp, namesGeneration(renewed))
	if quota, recorded := quantity(etcd.Spec.Etcd.Quota), etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; quota != "2Gi" || recorded != "1" {
		t.Errorf("quota %s from class generation %s: the held class's edit reached the Etcd", quota, recorded)
	}
	runStatefulSet(t, ns, cp, renewed)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound,
		"has quorum, 1 of 1 members ready; DatastoreClass holding is held: its credentials Secret "+credentialsNamespace+"/s3 is missing")
	reconciled(t, ns, cp)
	if after := datastoreAsks(t, ns, cp); after != time.Minute {
		t.Errorf("a held class requeues after %s, want a minute: the class's Secret is outside the cache", after)
	}

	takeAway(t, ns, cp)
	create(t, credentials(credentialsNamespace))
	r := operatorAt(k8s, revision)
	if _, err := decide(t, r, ns, cp); err != nil {
		t.Fatal(err)
	}
	if quota := quantity(getEtcd(t, ns, cp).Spec.Etcd.Quota); quota != "3Gi" {
		t.Errorf("quota %s: the class edit has not been applied since its Secret is back", quota)
	}
	answer(t, ns, cp)
	setEtcdStatus(t, ns, cp)
	mustPass(t, r, ns, cp)
	if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "has quorum, 1 of 1 members ready") {
		t.Errorf("DatastoreReady says %q, want the class no longer held", message)
	}
}

func TestSnapshotsFollowTheEtcdsStore(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "snapshotted"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("snapshotting", credentialsNamespace))
	create(t, controlPlane(ns, cp, "snapshotting"))
	waitEtcd(t, ns, cp, nil)
	reports := func(bucket string) lodiav1alpha1.SnapshotLocation {
		t.Helper()
		var location lodiav1alpha1.SnapshotLocation
		testenv.Eventually(t, func() error {
			store := ptr.Deref(getEtcd(t, ns, cp).Spec.Backup.Store, druidv1alpha1.StoreSpec{})
			if got := ptr.Deref(store.Container, ""); got != bucket {
				return fmt.Errorf("the Etcd's store names bucket %q, want %q", got, bucket)
			}
			location = lodiav1alpha1.SnapshotLocation{Provider: "S3", Endpoint: "https://s3.example.test", Bucket: bucket, Prefix: store.Prefix, DatastoreClassName: "snapshotting"}
			if status := getControlPlane(t, ns, cp).Status; status.Datastore.DesiredReplicas == nil || status.Snapshots != location {
				return fmt.Errorf("status.datastore is %+v and status.snapshots %+v, want snapshots %+v", status.Datastore, status.Snapshots, location)
			}
			return nil
		})
		return location
	}
	first := reports("lodia-backups")
	if want := "prod/" + string(namespaceUID(t, ns)) + "/controlplanes/" + string(getControlPlane(t, ns, cp).UID); first.Prefix != want {
		t.Errorf("status.snapshots.prefix is %q, want %q", first.Prefix, want)
	}

	moveStore := func(bucket string) {
		t.Helper()
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			class := &lodiav1alpha1.DatastoreClass{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Name: "snapshotting"}, class); err != nil {
				return err
			}
			class.Spec.Backup.Store.Bucket = bucket
			return k8s.Update(t.Context(), class)
		}); err != nil {
			t.Fatal(err)
		}
		grantClass(t, ns, cp, "snapshotting")
	}
	moveStore("lodia-backups-2")
	reports("lodia-backups-2")

	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	moveStore("lodia-backups-3")
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "DatastoreClass snapshotting is held: its credentials Secret "+credentialsNamespace+"/s3 is missing")
	reports("lodia-backups-2")

	createClass(t, newClass("storeless", "Retain"))
	create(t, controlPlane(ns, "storeless", "storeless"))
	waitEtcd(t, ns, "storeless", nil)
	testenv.Eventually(t, func() error {
		status := getControlPlane(t, ns, "storeless").Status
		switch {
		case status.Datastore.DesiredReplicas == nil:
			return errors.New("no status.datastore yet")
		case status.Snapshots != (lodiav1alpha1.SnapshotLocation{}):
			return fmt.Errorf("a class without a store reports snapshots %+v", status.Snapshots)
		}
		return nil
	})
}

func TestTheCredentialsCopyIsPutBackAndRefreshedAlsoWhileItIsDeleted(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "copied"
	source := credentials(credentialsNamespace)
	create(t, source)
	createClass(t, fullClass("copying", credentialsNamespace))
	create(t, controlPlane(ns, cp, "copying"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)

	first := getCopy(t, ns, cp)
	if !controllerutil.ContainsFinalizer(first, lodiav1alpha1.DatastoreFinalizer) {
		t.Fatalf("the copy holds finalizers %v, want %s", first.Finalizers, lodiav1alpha1.DatastoreFinalizer)
	}
	edited := client.MergeFrom(first.DeepCopy())
	first.Data["secretAccessKey"] = []byte("somebody's")
	if err := k8s.Patch(t.Context(), first, edited); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if got := getCopy(t, ns, cp).Data["secretAccessKey"]; string(got) != "spike-secret-key" {
			return fmt.Errorf("the copy that somebody changed holds %q, want the class's key", got)
		}
		return nil
	})

	takeAway(t, ns, cp)
	pass := func() *corev1.Secret {
		t.Helper()
		if _, err := decide(t, operatorAt(k8s, revision), ns, cp); err != nil {
			t.Fatal(err)
		}
		return getCopy(t, ns, cp)
	}
	first = getCopy(t, ns, cp)
	another := client.MergeFrom(first.DeepCopy())
	first.Finalizers = append(first.Finalizers, "lodia.io/test")
	if err := k8s.Patch(t.Context(), first, another); err != nil {
		t.Fatal(err)
	}
	source.Data["secretAccessKey"] = []byte("rotated")
	if err := k8s.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	copied := pass()
	if copied.UID != first.UID || copied.DeletionTimestamp.IsZero() || string(copied.Data["secretAccessKey"]) != "rotated" || !controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer) {
		t.Errorf("the copy has UID %s, deletionTimestamp %v and finalizers %v and holds %q, want the deleted one, held and refreshed", copied.UID, copied.DeletionTimestamp, copied.Finalizers, copied.Data["secretAccessKey"])
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")

	released := client.MergeFrom(copied.DeepCopy())
	copied.Finalizers = []string{"lodia.io/test"}
	if err := k8s.Patch(t.Context(), copied, released); err != nil {
		t.Fatal(err)
	}
	source.Data["secretAccessKey"] = []byte("rotated again")
	if err := k8s.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if copied = pass(); copied.UID != first.UID || string(copied.Data["secretAccessKey"]) != "rotated again" || !slices.Equal(copied.Finalizers, []string{"lodia.io/test"}) {
		t.Errorf("the copy has UID %s, holds %q and finalizers %v, want the terminating one refreshed without %s", copied.UID, copied.Data["secretAccessKey"], copied.Finalizers, lodiav1alpha1.DatastoreFinalizer)
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	releaseByHand(t, copied)
}

func TestPredecessorsCopy(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "successor"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("succeeding", credentialsNamespace))
	leftover := func() *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: cp + "-etcd-backup", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: cp, UID: "11111111-2222-3333-4444-555555555555",
					Controller: new(true), BlockOwnerDeletion: new(true),
				}},
			},
			Data: map[string][]byte{"accessKeyID": []byte("the predecessor's")},
		}
	}
	predecessors := leftover()
	create(t, predecessors)
	create(t, controlPlane(ns, cp, "succeeding"))
	const kept = "Secret successor-etcd-backup is controlled by ControlPlane successor (UID 11111111-2222-3333-4444-555555555555); Lodia writes its own once that is gone"
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, kept)
	settle(t, ns, cp)
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd while a predecessor's copy stands, got %v", err)
	}
	if again := getCopy(t, ns, cp); again.ResourceVersion != predecessors.ResourceVersion {
		t.Fatalf("the predecessor's copy moved from resourceVersion %s to %s", predecessors.ResourceVersion, again.ResourceVersion)
	}

	held := client.MergeFrom(predecessors.DeepCopy())
	predecessors.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
	if err := k8s.Patch(t.Context(), predecessors, held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), predecessors); err != nil {
		t.Fatal(err)
	}
	waitEtcd(t, ns, cp, namesGeneration(1))
	if owners := getCopy(t, ns, cp).OwnerReferences; len(owners) != 1 || owners[0].UID != getControlPlane(t, ns, cp).UID {
		t.Fatalf("the copy's owners are %+v, want the ControlPlane", owners)
	}

	described := getControlPlane(t, ns, cp).Generation
	pause(t, ns, cp)
	own := getCopy(t, ns, cp)
	if err := k8s.Delete(t.Context(), own); err != nil {
		t.Fatal(err)
	}
	consistently(t, func() error {
		if copied := getCopy(t, ns, cp); copied.UID != own.UID || copied.DeletionTimestamp.IsZero() {
			return fmt.Errorf("the deleted copy is %s with deletionTimestamp %v, want %s held", copied.UID, copied.DeletionTimestamp, own.UID)
		}
		return nil
	})
	if err := k8s.Patch(t.Context(), own, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd-backup"}, &corev1.Secret{}))
	})
	predecessors = leftover()
	create(t, predecessors)
	setPaused(t, ns, cp, false)
	waitConditionAt(t, ns, cp, described, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "; DatastoreClass succeeding is held: Secret successor-etcd-backup cannot be written")
	renewed := loseCertificate(t, ns, cp)
	waitEtcd(t, ns, cp, namesGeneration(renewed))
	if again := getCopy(t, ns, cp); again.ResourceVersion != predecessors.ResourceVersion {
		t.Errorf("the predecessor's copy moved from resourceVersion %s to %s", predecessors.ResourceVersion, again.ResourceVersion)
	}
	runStatefulSet(t, ns, cp, renewed)
	setEtcdStatus(t, ns, cp)
	waitConditionAt(t, ns, cp, described, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "has quorum, 1 of 1 members ready; "+kept)
	if err := k8s.Delete(t.Context(), predecessors); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
}

func getCopy(t *testing.T, ns, cp string) *corev1.Secret {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd-backup"}, secret); err != nil {
		t.Fatal(err)
	}
	return secret
}

func certificateVolumes(cp string, generation int) []corev1.Volume {
	var volumes []corev1.Volume
	for _, certificate := range contract.EtcdCertificateRoles() {
		volumes = append(volumes, corev1.Volume{Name: string(certificate), VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: contract.EtcdCertificateSecretName(cp, certificate, generation)}}})
	}
	return volumes
}

func runStatefulSet(t *testing.T, ns, cp string, generation int) {
	t.Helper()
	sts, err := druidtest.StatefulSet(t.Context(), k8s, getEtcd(t, ns, cp))
	if err != nil {
		t.Fatal(err)
	}
	sts.Spec.Template.Spec.Volumes = certificateVolumes(cp, generation)
	if err := k8s.Update(t.Context(), sts); err != nil {
		t.Fatal(err)
	}
	setStatefulSetStatus(t, ns, cp, nil)
}

func setStatefulSetStatus(t *testing.T, ns, cp string, mutate func(*appsv1.StatefulSetStatus)) {
	t.Helper()
	sts, err := druidtest.StatefulSet(t.Context(), k8s, getEtcd(t, ns, cp))
	if err != nil {
		t.Fatal(err)
	}
	sts.Status = appsv1.StatefulSetStatus{ObservedGeneration: sts.Generation, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1, CurrentReplicas: 1, UpdatedReplicas: 1, CurrentRevision: "rev", UpdateRevision: "rev"}
	if mutate != nil {
		mutate(&sts.Status)
	}
	if err := k8s.Status().Update(t.Context(), sts); err != nil {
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

func setEtcdStatus(t *testing.T, ns, cp string, options ...druidtest.Option) {
	t.Helper()
	if err := druidtest.SetStatus(t.Context(), k8s, ns, cp, options...); err != nil {
		t.Fatal(err)
	}
	waitCachedStatefulSet(t, ns, cp)
}

func TestDatastoreReadyIsQuorum(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reported"
	class := newClass("reported", "Retain")
	createClass(t, class)
	create(t, controlPlane(ns, cp, "reported"))
	waitEtcd(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd reported-etcd yet")
	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd reported-etcd has 0 of 1 members ready")
	if etcd := getEtcd(t, ns, cp); metav1.HasAnnotation(etcd.ObjectMeta, lodiav1alpha1.EtcdFormedAnnotation) {
		t.Errorf("an etcd that never had a ready member is annotated %v", etcd.Annotations)
	}
	reconciled(t, ns, cp)

	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd reported-etcd has quorum, 1 of 1 members ready")
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Annotations[lodiav1alpha1.EtcdFormedAnnotation] != string(etcd.UID) {
			return fmt.Errorf("an etcd with a ready member is annotated %v, want %s with its UID %s", etcd.Annotations, lodiav1alpha1.EtcdFormedAnnotation, etcd.UID)
		}
		return nil
	})
	if got, want := getControlPlane(t, ns, cp).Status.Datastore, (lodiav1alpha1.DatastoreStatus{
		ClassRef:     lodiav1alpha1.DatastoreClassStatus{Name: "reported", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: 1}},
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(1)), ReadyReplicas: new(int32(1)), UpdatedReplicas: new(int32(1))},
	}); !reflect.DeepEqual(got, want) {
		t.Errorf("status.datastore %+v, want %+v", got, want)
	}

	rows := []struct {
		name    string
		etcd    []druidtest.Option
		sts     func(*appsv1.StatefulSetStatus)
		updated string
	}{
		{"AllMembersUpdated False", []druidtest.Option{druidtest.NotAllUpdated()}, nil, "1"},
		{"last errors", []druidtest.Option{druidtest.LastError("ERR_SYNC_CLIENT_SERVICE", "the server could not answer")}, nil, "1"},
		{"a StatefulSet generation not observed", nil, func(s *appsv1.StatefulSetStatus) { s.ObservedGeneration-- }, "absent"},
		{"the member rolled, not ready yet", nil, func(s *appsv1.StatefulSetStatus) { s.AvailableReplicas = 0 }, "0"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			setEtcdStatus(t, ns, cp, row.etcd...)
			setStatefulSetStatus(t, ns, cp, row.sts)
			settle(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd reported-etcd has quorum, 1 of 1 members ready")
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
			setEtcdStatus(t, ns, cp)
			setStatefulSetStatus(t, ns, cp, nil)
		})
	}

	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "Etcd reported-etcd has 0 of 1 members ready")
	setStatefulSetStatus(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd reported-etcd has quorum, 1 of 1 members ready")

	etcd := getEtcd(t, ns, cp)
	held := client.MergeFrom(etcd.DeepCopy())
	etcd.Finalizers = append(etcd.Finalizers, "lodia.io/test")
	if err := k8s.Patch(t.Context(), etcd, held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd reported-etcd is being deleted")
	released := client.MergeFrom(etcd.DeepCopy())
	etcd.Finalizers = nil
	if err := k8s.Patch(t.Context(), etcd, released); err != nil {
		t.Fatal(err)
	}
	recreated := waitEtcd(t, ns, cp, func(e *druidv1alpha1.Etcd) error {
		if e.UID == etcd.UID {
			return errors.New("the deleted Etcd is still there")
		}
		return nil
	})
	if metav1.HasAnnotation(recreated.ObjectMeta, lodiav1alpha1.EtcdFormedAnnotation) {
		t.Errorf("the recreated Etcd starts annotated %v", recreated.Annotations)
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd reported-etcd")

	copied := client.MergeFrom(recreated.DeepCopy())
	metav1.SetMetaDataAnnotation(&recreated.ObjectMeta, lodiav1alpha1.EtcdFormedAnnotation, string(etcd.UID))
	if err := k8s.Patch(t.Context(), recreated, copied); err != nil {
		t.Fatal(err)
	}
	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd reported-etcd has 0 of 1 members ready")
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
			if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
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
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &druidv1alpha1.Etcd{}))
	})
	if _, err := decide(t, builder(stale, stale, revision), ns, cp); !apierrors.IsConflict(err) {
		t.Fatalf("a pass from a cache that still holds the deleted Etcd returned %v, want a conflict", err)
	}

	refusal.lift(t)
	touch(t, ns, cp)
	recreated := waitEtcd(t, ns, cp, requestedAs("1/"+revision, true))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1 of Etcd stale-etcd")
	if _, err := decide(t, builder(stale, stale, revision), ns, cp); !apierrors.IsInvalid(err) {
		t.Fatalf("a pass from a cache that holds the replaced Etcd returned %v, want the UID refused", err)
	}
	if etcd := getEtcd(t, ns, cp); etcd.ResourceVersion != recreated.ResourceVersion {
		t.Errorf("a pass from a cache that holds the replaced Etcd moved its replacement from resourceVersion %s to %s", recreated.ResourceVersion, etcd.ResourceVersion)
	}
}

func TestAFinalizingPassFromAStaleReadTouchesNoOtherEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "finalized"
	createClass(t, newClass("finalized", "Retain"))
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
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &druidv1alpha1.Etcd{}))
	})
	foreign := &druidv1alpha1.Etcd{
		ObjectMeta: metav1.ObjectMeta{Name: cp + "-etcd", Namespace: ns},
		Spec:       druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}},
	}
	create(t, foreign)
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
				predecessor.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	stands := func(pass string) {
		t.Helper()
		etcd := &druidv1alpha1.Etcd{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(foreign), etcd); err != nil || etcd.UID != foreign.UID || !etcd.DeletionTimestamp.IsZero() {
			t.Errorf("%s deleted the Etcd standing under the name: %v, UID %s of %s, deletionTimestamp %v", pass, err, etcd.UID, foreign.UID, etcd.DeletionTimestamp)
		}
	}

	if _, err := passOf(t, builder(stale, stale, revision), ns, cp); !apierrors.IsConflict(err) {
		t.Errorf("a finalizing pass whose reads still return the deleted Etcd returned %v, want a conflict", err)
	}
	stands("a finalizing pass whose reads still return the deleted Etcd")

	name := cp + "-etcd-" + cp + "-etcd-0"
	create(t, claim(ns, name, nil))
	if _, err := passOf(t, operatorAt(stale, revision), ns, cp); err != nil {
		t.Errorf("a finalizing pass from a cache that still holds the deleted Etcd returned %v", err)
	}
	stands("a finalizing pass from a cache that still holds the deleted Etcd")
	if pvc := getClaim(t, ns, name); pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != "" || pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "" {
		t.Errorf("a finalizing pass from a cache that still holds the deleted Etcd labelled the claim of the Etcd standing under the name: labels %v, annotations %v", pvc.Labels, pvc.Annotations)
	}
}

func TestReclaimingFromAStaleListDeletesNoOtherClaim(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reclaimed"
	createClass(t, newClass("reclaimed", "Delete"))
	create(t, controlPlane(ns, cp, "reclaimed"))
	etcd := waitEtcd(t, ns, cp, nil)
	name := cp + "-etcd-" + cp + "-etcd-0"
	create(t, claim(ns, name, druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)))
	settle(t, ns, cp)
	predecessor := getClaim(t, ns, name)
	if predecessor.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(getControlPlane(t, ns, cp).UID) {
		t.Fatalf("the StatefulSet's claim carries labels %v, want the ControlPlane's UID", predecessor.Labels)
	}
	takeAway(t, ns, cp)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), etcd); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKeyFromObject(etcd), &druidv1alpha1.Etcd{}))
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

func TestThreeMembersWithHighAvailability(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "ha"
	createClass(t, newClass("ha", "Retain"))
	ha := controlPlane(ns, cp, "ha")
	ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	create(t, ha)
	etcd := waitEtcd(t, ns, cp, nil)
	members := map[string]string{"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": cp + "-etcd", "app.kubernetes.io/name": cp + "-etcd"}
	var spread []string
	for _, c := range etcd.Spec.SchedulingConstraints.TopologySpreadConstraints {
		spread = append(spread, fmt.Sprintf("%s %d %s %d %s %v %v", c.TopologyKey, c.MaxSkew, c.WhenUnsatisfiable, ptr.Deref(c.MinDomains, 0), ptr.Deref(c.NodeTaintsPolicy, ""), c.LabelSelector.MatchLabels, c.MatchLabelKeys))
	}
	if want := []string{
		fmt.Sprintf("kubernetes.io/hostname 1 DoNotSchedule 3 Honor %v []", members),
		fmt.Sprintf("topology.kubernetes.io/zone 1 DoNotSchedule 3 Honor %v []", members),
	}; etcd.Spec.Replicas != 3 || !slices.Equal(spread, want) {
		t.Errorf("the Etcd asks for %d members spread by %q, want 3 spread by %q", etcd.Spec.Replicas, spread, want)
	}
	if value, ok := etcd.Annotations["resources.druid.gardener.cloud/allow-unhealthy-pod-eviction"]; !ok || value != "" {
		t.Errorf("the Etcd's annotations are %v, want etcd-druid's allow-unhealthy-pod-eviction", etcd.Annotations)
	}

	quorate := func(ready int32) {
		t.Helper()
		setEtcdStatus(t, ns, cp, druidtest.Members(3, ready), druidtest.Member(1, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"), druidtest.Member(2, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
	}
	quorate(0)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd ha-etcd has 0 of 3 members ready")
	runStatefulSet(t, ns, cp, 1)
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
		s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = 3, 3, 3, 3, 3
	})
	quorate(3)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd ha-etcd has quorum, 3 of 3 members ready")
	quorate(2)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd ha-etcd has quorum, 2 of 3 members ready")
	quorate(1)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd ha-etcd has quorum, 1 of 3 members ready")
	quorate(0)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "Etcd ha-etcd has 0 of 3 members ready")
	quorate(3)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd ha-etcd has quorum, 3 of 3 members ready")

	policy := getPolicy(t, ns, cp)
	if want := "[from 1 peers to [2379] from 1 peers to [2379] from 1 peers to [2379 2380] from 1 peers to [2379] from 1 peers to [2379]]"; describeIngress(policy) != want {
		t.Errorf("the NetworkPolicy of three members admits %s, want %s", describeIngress(policy), want)
	}

	update := func(change func(*lodiav1alpha1.ControlPlane)) {
		t.Helper()
		testenv.Eventually(t, func() error {
			fresh := getControlPlane(t, ns, cp)
			change(fresh)
			return k8s.Update(t.Context(), fresh)
		})
	}
	setEtcdStatus(t, ns, cp, druidtest.Members(3, 1), druidtest.Scale(druidv1alpha1.ScaleOperationReasonScalingOut))
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd ha-etcd has quorum, 1 of 3 members ready, while etcd-druid scales it")
	update(func(fresh *lodiav1alpha1.ControlPlane) {
		fresh.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
	})
	settle(t, ns, cp)
	if etcd := getEtcd(t, ns, cp); etcd.Spec.Replicas != 3 {
		t.Errorf("the Etcd asks for %d members while etcd-druid scales it, want the 3 it scales to", etcd.Spec.Replicas)
	}
	setEtcdStatus(t, ns, cp, druidtest.Members(3, 3))
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if _, ok := etcd.Annotations["resources.druid.gardener.cloud/allow-unhealthy-pod-eviction"]; etcd.Spec.Replicas != 1 || ok || len(etcd.Spec.SchedulingConstraints.TopologySpreadConstraints) != 0 {
			return fmt.Errorf("the Etcd asks for %d members, annotated %v, spread by %+v", etcd.Spec.Replicas, etcd.Annotations, etcd.Spec.SchedulingConstraints.TopologySpreadConstraints)
		}
		return nil
	})
}

func TestHighAvailabilityOnAFormedEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "growing"
	createClass(t, newClass("growing", "Retain"))
	create(t, controlPlane(ns, cp, "growing"))
	waitEtcd(t, ns, cp, nil)
	if _, err := druidtest.MemberPod(t.Context(), k8s, ns, cp, 0); err != nil {
		t.Fatal(err)
	}
	runStatefulSet(t, ns, cp, 1)
	druid := func(members, ready, pods int32, scaling string) {
		t.Helper()
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = pods, ready, ready, pods, pods
		})
		options := []druidtest.Option{druidtest.Members(pods, ready)}
		for i := 1; i < int(members); i++ {
			options = append(options, druidtest.Member(i, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
		}
		setEtcdStatus(t, ns, cp, append(options, druidtest.Scale(scaling))...)
	}
	druid(1, 1, 1, "")
	reconciled(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd growing-etcd has quorum, 1 of 1 members ready")
	highAvailability := func(ha lodiav1alpha1.HighAvailability) {
		t.Helper()
		testenv.Eventually(t, func() error {
			fresh := getControlPlane(t, ns, cp)
			fresh.Spec.HighAvailability = ha
			return k8s.Update(t.Context(), fresh)
		})
	}

	highAvailability(lodiav1alpha1.HighAvailability{FailureTolerance: "Node"})
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Spec.Replicas != 3 {
			return fmt.Errorf("the Etcd asks for %d members", etcd.Spec.Replicas)
		}
		return nil
	})
	for _, step := range []struct {
		name                 string
		members, ready, pods int32
		scaling, want        string
	}{
		{"etcd-druid starts the scale-out", 1, 1, 3, druidv1alpha1.ScaleOperationReasonScalingOut, "has quorum, 1 of 3 members ready, while etcd-druid scales it"},
		{"two learners joined, which fail the readiness read", 3, 1, 3, druidv1alpha1.ScaleOperationReasonScalingOut, "has quorum, 1 of 3 members ready, while etcd-druid scales it"},
		{"the scale-out is complete before the learners are promoted", 3, 1, 3, "", "has quorum, 1 of 3 members ready"},
		{"the learners are promoted", 3, 3, 3, "", "has quorum, 3 of 3 members ready"},
	} {
		t.Run("on: "+step.name, func(t *testing.T) {
			druid(step.members, step.ready, step.pods, step.scaling)
			testenv.Eventually(t, func() error {
				c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
				if want := "Etcd growing-etcd " + step.want; c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonReady || c.Message != want {
					return fmt.Errorf("DatastoreReady is %+v, want True Ready %q", c, want)
				}
				return nil
			})
		})
	}
}

func TestEtcdDruidKeepsTheClientPortThroughAScaleIn(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "shrinking"
	createClass(t, newClass("shrinking", "Retain"))
	ha := controlPlane(ns, cp, "shrinking")
	ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	create(t, ha)
	waitEtcd(t, ns, cp, nil)
	runStatefulSet(t, ns, cp, 1)
	druid := func(members, ready, pods int32, scaling string) {
		t.Helper()
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = pods, ready, ready, pods, pods
		})
		options := []druidtest.Option{druidtest.Members(pods, ready)}
		for i := 1; i < int(members); i++ {
			options = append(options, druidtest.Member(i, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
		}
		setEtcdStatus(t, ns, cp, append(options, druidtest.Scale(scaling))...)
	}
	druid(3, 3, 3, "")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")

	testenv.Eventually(t, func() error {
		fresh := getControlPlane(t, ns, cp)
		fresh.Spec.HighAvailability = lodiav1alpha1.HighAvailability{}
		return k8s.Update(t.Context(), fresh)
	})
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Spec.Replicas != 1 {
			return fmt.Errorf("the Etcd asks for %d members", etcd.Spec.Replicas)
		}
		return nil
	})
	for _, step := range []struct {
		name                 string
		members, ready, pods int32
		scaling              string
	}{
		{"etcd-druid starts the scale-in", 3, 3, 3, druidv1alpha1.ScaleOperationReasonScalingIn},
		{"its status lists only the member the spec asks for", 1, 3, 3, druidv1alpha1.ScaleOperationReasonScalingIn},
		{"it has removed the surplus members and their pods", 1, 1, 1, druidv1alpha1.ScaleOperationReasonScalingIn},
		{"its member list completes the scale-in", 1, 1, 1, ""},
	} {
		t.Run(step.name, func(t *testing.T) {
			druid(step.members, step.ready, step.pods, step.scaling)
			settle(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
			sameSpec(t, getPolicy(t, ns, cp).Spec, policySpec(cp, false))
			if m := getControlPlane(t, ns, cp).Status.Datastore.RolloutCount; ptr.Deref(m.ReadyReplicas, 0) > ptr.Deref(m.DesiredReplicas, 0) {
				t.Errorf("status.datastore counts %v ready of %v", m.ReadyReplicas, m.DesiredReplicas)
			}
			if etcd := getEtcd(t, ns, cp); etcd.Spec.Replicas != 1 {
				t.Errorf("the Etcd asks for %d members, want the 1 etcd-druid scales it to", etcd.Spec.Replicas)
			}
		})
	}
}

func TestAddingHighAvailabilityWaitsForASettledEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "toggled"
	createClass(t, newClass("toggled", "Retain"))
	create(t, controlPlane(ns, cp, "toggled"))
	waitEtcd(t, ns, cp, nil)
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	reconciled(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")

	t.Run("the lone member restarting on the current spec holds it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.CurrentRevision = 0, 0, 0, "old"
		})
		setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"})
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a held highAvailability lets a certificate generation through", func(t *testing.T) {
		waitEtcd(t, ns, cp, namesGeneration(loseCertificate(t, ns, cp)))
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a request that etcd-druid has not served holds it", func(t *testing.T) {
		waitEtcd(t, ns, cp, requestedAs("2/"+revision, true))
		setStatefulSetStatus(t, ns, cp, nil)
		setEtcdStatus(t, ns, cp)
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a StatefulSet its controller has not observed holds it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.ObservedGeneration-- })
		answer(t, ns, cp)
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a settled etcd takes it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, nil)
		expectMembers(t, ns, cp, 3, true)
	})
}

func TestRemovingHighAvailabilityBacksOutOfAMemberThatNeverComesUp(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "stuck"
	createClass(t, newClass("stuck", "Retain"))
	ha := controlPlane(ns, cp, "stuck")
	ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	create(t, ha)
	waitEtcd(t, ns, cp, nil)
	for ordinal := range 3 {
		if _, err := druidtest.MemberPod(t.Context(), k8s, ns, cp, ordinal); err != nil {
			t.Fatal(err)
		}
	}
	runStatefulSet(t, ns, cp, 1)
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
		s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = 3, 2, 2, 3, 3
	})
	druid := func(scaling string) {
		t.Helper()
		setEtcdStatus(t, ns, cp, druidtest.Members(3, 2), druidtest.Scale(scaling))
	}
	druid(druidv1alpha1.ScaleOperationReasonScalingOut)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 2 of 3 members ready, while etcd-druid scales it")

	t.Run("etcd-druid's scale in progress holds the removal", func(t *testing.T) {
		setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{})
		expectMembers(t, ns, cp, 3, true)
		c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if want := "Etcd stuck-etcd has quorum, 2 of 3 members ready, while etcd-druid scales it"; c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonReady || c.Message != want {
			t.Errorf("DatastoreReady is %+v, want True Ready %q", c, want)
		}
	})
	t.Run("a completed scale lets it through though a member never came up", func(t *testing.T) {
		druid("")
		expectMembers(t, ns, cp, 1, false)
	})
}

func TestRemovingHighAvailabilityWaitsForTheMemberEtcdDruidKeeps(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "kept"
	createClass(t, newClass("kept", "Retain"))
	ha := controlPlane(ns, cp, "kept")
	ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	create(t, ha)
	waitEtcd(t, ns, cp, nil)
	for ordinal := range 3 {
		if _, err := druidtest.MemberPod(t.Context(), k8s, ns, cp, ordinal); err != nil {
			t.Fatal(err)
		}
	}
	runStatefulSet(t, ns, cp, 1)
	druid := func(ready int32, first druidv1alpha1.EtcdMemberConditionStatus, reason string) {
		t.Helper()
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = 3, ready, ready, 3, 3
		})
		options := []druidtest.Option{druidtest.Members(3, ready), druidtest.Member(0, first, reason)}
		for i := 1; i < 3; i++ {
			options = append(options, druidtest.Member(i, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
		}
		if first == "" {
			options = append(options, druidtest.Unlisted(0))
		}
		setEtcdStatus(t, ns, cp, options...)
	}
	druid(2, druidv1alpha1.EtcdMemberStatusNotReady, "ContainersNotReady")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd kept-etcd has quorum, 2 of 3 members ready")

	t.Run("the member etcd-druid keeps, not ready, holds the removal", func(t *testing.T) {
		setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{})
		expectMembers(t, ns, cp, 3, true)
		waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
			"Etcd kept-etcd has quorum, 2 of 3 members ready; removing highAvailability waits for etcd-druid to list member kept-etcd-0, the one it keeps, as ready")
		if m := getControlPlane(t, ns, cp).Status.Datastore.RolloutCount; ptr.Deref(m.DesiredReplicas, 0) != 3 || ptr.Deref(m.ReadyReplicas, 0) != 2 {
			t.Errorf("status.datastore counts %v ready of %v, want 2 of 3", m.ReadyReplicas, m.DesiredReplicas)
		}
	})
	t.Run("missing from etcd-druid's member list, it holds it", func(t *testing.T) {
		druid(2, "", "")
		expectMembers(t, ns, cp, 3, true)
	})
	t.Run("listed unknown, its lease expired, it holds it though its pod is ready", func(t *testing.T) {
		druid(3, druidv1alpha1.EtcdMemberStatusUnknown, "LeaseExpired")
		expectMembers(t, ns, cp, 3, true)
	})
	t.Run("listed ready, it lets it through", func(t *testing.T) {
		druid(3, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded")
		waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
			if etcd.Spec.Replicas != 1 {
				return fmt.Errorf("the Etcd asks for %d members", etcd.Spec.Replicas)
			}
			return nil
		})
		expectMembers(t, ns, cp, 1, false)
	})
}

func TestDatastoreReadyAsksForTheMembersThatRefuseEachOtherToBeDeletedAtOnce(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "apart"
	createClass(t, newClass("apart", "Retain"))
	ha := controlPlane(ns, cp, "apart")
	ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	create(t, ha)
	waitEtcd(t, ns, cp, nil)
	rolled := func(updated int32) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if err := druidtest.Serve(t.Context(), k8s, ns, cp); err != nil {
				return err
			}
			etcd := getEtcd(t, ns, cp)
			request := etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation]
			if druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta) || !strings.HasPrefix(request, fmt.Sprintf("%d/", etcd.Generation)) {
				return fmt.Errorf("generation %d of the Etcd is not served yet, the last request is %q", etcd.Generation, request)
			}
			return nil
		})
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = 3, 2, 2, 3-updated, updated
		})
	}
	rolled(3)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "2 of 3 members ready")
	rolled(1)
	settle(t, ns, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); strings.Contains(c.Message, "delete") {
		t.Errorf("in a roll that ends by itself DatastoreReady says %q", c.Message)
	}

	next, err := certs.NewCA("etcd-ca@2", time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(next.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(next.Key)
	if err != nil {
		t.Fatal(err)
	}
	record := &corev1.Secret{}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-cakey-etcd"}, record); err != nil {
			return err
		}
		record.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: cert, lodiav1alpha1.TLSPrivateKeyKey: key, "replaced.crt": record.Data[lodiav1alpha1.TLSCertKey]}
		return k8s.Update(t.Context(), record)
	})
	for _, role := range contract.EtcdCertificateRoles() {
		if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdCertificateSecretName(cp, role, 1), Namespace: ns}}); err != nil {
			t.Fatal(err)
		}
	}
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if name := etcd.Spec.Etcd.ClientUrlTLS.ServerTLSSecretRef.Name; name == cp+"-etcd-server-1" {
			return errors.New("the Etcd still names the generation that is lost")
		}
		return nil
	})
	settle(t, ns, cp)
	rolled(1)
	const note = "the members of Etcd apart-etcd refuse each other's certificates until all have restarted: delete its pods, all at once"
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, note)
	rolled(3)
	testenv.Eventually(t, func() error {
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || strings.Contains(c.Message, "delete") {
			return fmt.Errorf("once every member has restarted DatastoreReady is %+v", c)
		}
		return nil
	})
}

func setHighAvailability(t *testing.T, ns, cp string, ha lodiav1alpha1.HighAvailability) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := getControlPlane(t, ns, cp)
		fresh.Spec.HighAvailability = ha
		return k8s.Update(t.Context(), fresh)
	})
}

func expectMembers(t *testing.T, ns, cp string, want int32, spread bool) {
	t.Helper()
	settle(t, ns, cp)
	etcd := getEtcd(t, ns, cp)
	_, annotated := etcd.Annotations["resources.druid.gardener.cloud/allow-unhealthy-pod-eviction"]
	if constraints := etcd.Spec.SchedulingConstraints.TopologySpreadConstraints; etcd.Spec.Replicas != want || annotated != spread || (len(constraints) > 0) != spread {
		t.Errorf("the Etcd asks for %d members, annotated %v, spread by %+v; want %d members, spread and annotated: %t", etcd.Spec.Replicas, etcd.Annotations, constraints, want, spread)
	}
	fresh := getControlPlane(t, ns, cp)
	asked := int32(1)
	if fresh.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		asked = 3
	}
	condition := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if condition == nil || strings.Contains(condition.Message, "highAvailability waits for Etcd "+cp+"-etcd to settle: every member on its current spec and available, etcd-druid's last scale completed") != (want < asked) {
		t.Errorf("DatastoreReady is %+v, want the wait noted: %t", condition, want < asked)
	}
}

func describeIngress(policy *networkingv1.NetworkPolicy) string {
	var rules []string
	for _, rule := range policy.Spec.Ingress {
		var ports []string
		for _, port := range rule.Ports {
			ports = append(ports, port.Port.String())
		}
		rules = append(rules, fmt.Sprintf("from %d peers to %v", len(rule.From), ports))
	}
	return fmt.Sprint(rules)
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
	etcdLabels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: "dev-etcd"})
	previous := maps.Clone(etcdLabels)
	previous[lodiav1alpha1.ControlPlaneUIDLabel] = "11111111-2222-3333-4444-555555555555"
	create(t, claim(ns, "dev-etcd-dev-etcd-0", nil))
	create(t, claim(ns, "dev-etcd-dev-etcd-1", previous))
	create(t, claim(ns, "dev-etcd-scratch", etcdLabels))
	create(t, controlPlane(ns, "dev", "reused"))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonVolumesExist,
		"dev-etcd-dev-etcd-0, dev-etcd-dev-etcd-1 of another ControlPlane stand where the etcd of dev would be created: delete them to start empty, or keep them, and this ControlPlane waits")
	if condition := meta.FindStatusCondition(getControlPlane(t, ns, "dev").Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); strings.Contains(condition.Message, "dev-etcd-scratch") {
		t.Errorf("a claim the StatefulSet does not attach blocks the Etcd: %s", condition.Message)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd on another ControlPlane's claims, got %v", err)
	}

	removeClaim(t, ns, "dev-etcd-dev-etcd-0")
	removeClaim(t, ns, "dev-etcd-dev-etcd-1")
	settle(t, ns, "dev")
	waitEtcd(t, ns, "dev", nil)
	cp := getControlPlane(t, ns, "dev")

	create(t, claim(ns, "dev-etcd-dev-etcd-0", nil))
	settle(t, ns, "dev")
	pvc := getClaim(t, ns, "dev-etcd-dev-etcd-0")
	if pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) || pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "reused" {
		t.Errorf("the StatefulSet's claim carries labels %v and annotations %v, want the ControlPlane's UID %s and the class reused", pvc.Labels, pvc.Annotations, cp.UID)
	}
	if pvc := getClaim(t, ns, "dev-etcd-scratch"); pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != "" {
		t.Errorf("a claim the StatefulSet does not attach was labelled: %v", pvc.Labels)
	}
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
		{"no controller", "orphaned", nil, nil, "Etcd orphaned-etcd is not this ControlPlane's, it has no controller: delete it and its claims to start empty, or keep them, and this ControlPlane waits"},
		{"another ControlPlane", "succeeded", map[string]string{lodiav1alpha1.ControlPlaneLabel: "succeeded"}, []metav1.OwnerReference{{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "succeeded", UID: "11111111-2222-3333-4444-555555555555",
			Controller: new(true), BlockOwnerDeletion: new(true),
		}}, "Etcd succeeded-etcd is not this ControlPlane's, its controller is ControlPlane succeeded with UID 11111111-2222-3333-4444-555555555555"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ns := namespace(t)
			etcd := &druidv1alpha1.Etcd{
				ObjectMeta: metav1.ObjectMeta{Name: row.cp + "-etcd", Namespace: ns, Labels: row.labels, OwnerReferences: row.owners},
				Spec:       druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}},
			}
			create(t, etcd)
			create(t, controlPlane(ns, row.cp, "foreign"))
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonVolumesExist, row.message)
			if after := datastoreAsks(t, ns, row.cp); after != time.Minute {
				t.Errorf("a foreign Etcd requeues after %s, want a minute: nothing reports its deletion", after)
			}
			settle(t, ns, row.cp)
			if datastore := getControlPlane(t, ns, row.cp).Status.Datastore; datastore != (lodiav1alpha1.DatastoreStatus{}) {
				t.Errorf("status.datastore %+v describes an Etcd of another ControlPlane", datastore)
			}
			if again := getEtcd(t, ns, row.cp); again.ResourceVersion != etcd.ResourceVersion {
				t.Errorf("the Etcd moved from resourceVersion %s to %s: owners %+v", etcd.ResourceVersion, again.ResourceVersion, again.OwnerReferences)
			}

			if err := k8s.Delete(t.Context(), getControlPlane(t, ns, row.cp)); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: row.cp}, &lodiav1alpha1.ControlPlane{}))
			})
			if again := getEtcd(t, ns, row.cp); again.ResourceVersion != etcd.ResourceVersion || !again.DeletionTimestamp.IsZero() {
				t.Errorf("the deletion touched the Etcd: resourceVersion %s to %s, deletionTimestamp %v", etcd.ResourceVersion, again.ResourceVersion, again.DeletionTimestamp)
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
	class.Spec.Storage = lodiav1alpha1.EtcdStorage{StorageClassName: "fast", Size: resource.MustParse("6Gi"), ReclaimPolicy: "Retain"}
	class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	if err := k8s.Update(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	grantClass(t, ns, "grown", "grown")
	etcd := waitEtcd(t, ns, "grown", func(etcd *druidv1alpha1.Etcd) error {
		if quota := quantity(etcd.Spec.Etcd.Quota); quota != "3Gi" {
			return fmt.Errorf("quota %s, the class edit has not reached the Etcd", quota)
		}
		return nil
	})
	if etcd.Spec.StorageClass != nil || quantity(etcd.Spec.StorageCapacity) != "8Gi" {
		t.Errorf("storageClass %v, storageCapacity %s: storage changed after creation", etcd.Spec.StorageClass, quantity(etcd.Spec.StorageCapacity))
	}
	if got := etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; got != "2" {
		t.Errorf("class generation %s recorded, want 2", got)
	}
}

func TestQuotaFitsTheVolume(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "quota"
	class := newClass("quota", "Retain")
	class.Spec.Storage.Size = resource.MustParse("20Gi")
	createClass(t, class)
	create(t, controlPlane(ns, cp, "quota"))
	if quota := quantity(waitEtcd(t, ns, cp, nil).Spec.Etcd.Quota); quota != "4Gi" {
		t.Errorf("a class without etcd renders quota %q, want 4Gi", quota)
	}

	edit := func(quota string) {
		t.Helper()
		class := &lodiav1alpha1.DatastoreClass{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Name: "quota"}, class); err != nil {
			t.Fatal(err)
		}
		class.Spec.Storage.Size = resource.MustParse("24Gi")
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse(quota)), DefragmentationSchedule: "0 4 * * *"}
		if err := k8s.Update(t.Context(), class); err != nil {
			t.Fatal(err)
		}
		grantClass(t, ns, cp, "quota")
	}
	recorded := func(generation string) func(*druidv1alpha1.Etcd) error {
		return func(etcd *druidv1alpha1.Etcd) error {
			if recorded := etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; recorded != generation {
				return fmt.Errorf("class generation %s recorded, want %s", recorded, generation)
			}
			return nil
		}
	}
	edit("12Gi")
	etcd := waitEtcd(t, ns, cp, recorded("2"))
	if quota, capacity, schedule := quantity(etcd.Spec.Etcd.Quota), quantity(etcd.Spec.StorageCapacity), ptr.Deref(etcd.Spec.Etcd.DefragmentationSchedule, ""); quota != "10Gi" || capacity != "20Gi" || schedule != "0 4 * * *" {
		t.Errorf("quota %s, storageCapacity %s, defragmentation %q: want the quota capped at half the 20Gi volume of an Etcd that has not formed and the rest of the edit applied", quota, capacity, schedule)
	}
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
		"has quorum, 1 of 1 members ready; DatastoreClass quota's quota 12Gi is capped at 10Gi: it needs 24Gi of volume and Etcd quota-etcd's is 20Gi")

	refusal := refuseEtcds(t, ns)
	edit("11Gi")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"has quorum, 1 of 1 members ready; the API server refuses Etcd quota-etcd on certificate generation 1 with the fields of DatastoreClass quota generation 3: "+refusal.of("quota-etcd")+"; DatastoreClass quota's quota 11Gi is capped at 10Gi: it needs 22Gi of volume and Etcd quota-etcd's is 20Gi")
	refusal.lift(t)

	edit("10Gi")
	if quota := quantity(waitEtcd(t, ns, cp, recorded("4")).Spec.Etcd.Quota); quota != "10Gi" {
		t.Errorf("quota %s: half the volume is not applied", quota)
	}
	setEtcdStatus(t, ns, cp)
	testenv.Eventually(t, func() error {
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Message != "Etcd quota-etcd has quorum, 1 of 1 members ready" {
			return fmt.Errorf("DatastoreReady %+v, want the quota no longer capped", c)
		}
		return nil
	})
}

func TestQuotaFitsRetainedClaims(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "regrow"
	createClass(t, newClass("regrow", "Retain"))
	create(t, controlPlane(ns, cp, "regrow"))
	labels := druidv1alpha1.GetDefaultLabels(waitEtcd(t, ns, cp, nil).ObjectMeta)
	first := claim(ns, "regrow-etcd-regrow-etcd-0", labels)
	first.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8Gi")
	create(t, first)
	settle(t, ns, cp)

	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "regrow"}, class); err != nil {
		t.Fatal(err)
	}
	class.Spec.Storage.Size = resource.MustParse("24Gi")
	class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("12Gi"))}
	if err := k8s.Update(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	grantClass(t, ns, cp, "regrow")
	recreated := func(quota, capacity, note string) {
		t.Helper()
		previous := waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
			if recorded := etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; recorded != "2" {
				return fmt.Errorf("class generation %s recorded, want 2", recorded)
			}
			return nil
		})
		if err := k8s.Delete(t.Context(), previous); err != nil {
			t.Fatal(err)
		}
		waitEtcd(t, ns, cp, func(again *druidv1alpha1.Etcd) error {
			if again.UID == previous.UID {
				return errors.New("the Etcd has not been created again yet")
			}
			if again.Generation != 1 {
				return fmt.Errorf("the Etcd created again is at generation %d, want the spec of its creating apply", again.Generation)
			}
			if got, size := quantity(again.Spec.Etcd.Quota), quantity(again.Spec.StorageCapacity); got != quota || size != capacity {
				return fmt.Errorf("the Etcd created again over the claims has quota %s and storageCapacity %s, want %s and %s", got, size, quota, capacity)
			}
			return nil
		})
		testenv.Eventually(t, func() error {
			if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || !strings.HasSuffix(c.Message, "; "+note) {
				return fmt.Errorf("DatastoreReady %+v, want it to end with %q", c, note)
			}
			return nil
		})
	}
	recreated("4Gi", "8Gi", "DatastoreClass regrow's quota 12Gi is capped at 4Gi: it needs 24Gi of volume and Etcd regrow-etcd's is 8Gi")

	grown := getClaim(t, ns, "regrow-etcd-regrow-etcd-0")
	grown.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}
	if err := k8s.Status().Update(t.Context(), grown); err != nil {
		t.Fatal(err)
	}
	labels = maps.Clone(labels)
	labels[lodiav1alpha1.ControlPlaneUIDLabel] = string(getControlPlane(t, ns, cp).UID)
	second := classed(claim(ns, "regrow-etcd-regrow-etcd-1", labels), "regrow")
	second.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("9Gi")
	create(t, second)
	third := classed(claim(ns, "regrow-etcd-regrow-etcd-2", labels), "regrow")
	third.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("11Gi")
	create(t, third)
	recreated("4608Mi", "9Gi", "DatastoreClass regrow's quota 12Gi is capped at 4608Mi: it needs 24Gi of volume and Etcd regrow-etcd's is 9Gi")

	odd := classed(claim(ns, "regrow-etcd-regrow-etcd-3", labels), "regrow")
	odd.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8589934593")
	create(t, odd)
	recreated("4294967296", "8589934593", "DatastoreClass regrow's quota 12Gi is capped at 4294967296: it needs 24Gi of volume and Etcd regrow-etcd's is 8589934593")
}

func TestTerminatingClaimBesideALiveOne(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "beside"
	createClass(t, newClass("beside", "Retain"))
	create(t, controlPlane(ns, cp, "beside"))
	previous := waitEtcd(t, ns, cp, nil)
	labels := druidv1alpha1.GetDefaultLabels(previous.ObjectMeta)
	labels[lodiav1alpha1.ControlPlaneUIDLabel] = string(getControlPlane(t, ns, cp).UID)
	terminating := classed(claim(ns, "beside-etcd-beside-etcd-0", labels), "beside")
	terminating.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("2Gi")
	terminating.Finalizers = []string{"lodia.io/test"}
	create(t, terminating)
	t.Cleanup(func() {
		patch := client.MergeFrom(terminating.DeepCopy())
		terminating.Finalizers = nil
		if err := k8s.Patch(context.Background(), terminating, patch); err != nil {
			t.Error(err)
		}
	})
	live := classed(claim(ns, "beside-etcd-beside-etcd-1", labels), "beside")
	live.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("6Gi")
	create(t, live)
	if err := k8s.Delete(t.Context(), terminating); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), previous); err != nil {
		t.Fatal(err)
	}

	waitEtcd(t, ns, cp, func(again *druidv1alpha1.Etcd) error {
		if again.UID == previous.UID {
			return errors.New("the Etcd has not been created again yet")
		}
		if again.Generation != 1 {
			return fmt.Errorf("the Etcd created again is at generation %d, want the spec of its creating apply", again.Generation)
		}
		if got, size := quantity(again.Spec.Etcd.Quota), quantity(again.Spec.StorageCapacity); got != "3Gi" || size != "6Gi" {
			return fmt.Errorf("the Etcd created again beside a terminating 2Gi claim and a live 6Gi one has quota %s and storageCapacity %s, want 3Gi and 6Gi", got, size)
		}
		return nil
	})
	const note = "DatastoreClass beside's quota 4Gi is capped at 3Gi: it needs 8Gi of volume and Etcd beside-etcd's is 6Gi"
	testenv.Eventually(t, func() error {
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || !strings.HasSuffix(c.Message, "; "+note) {
			return fmt.Errorf("DatastoreReady %+v, want it to end with %q", c, note)
		}
		return nil
	})
	if pvc := getClaim(t, ns, terminating.Name); pvc.DeletionTimestamp.IsZero() {
		t.Errorf("claim %s is not being deleted", pvc.Name)
	}
}

func TestRecordedClass(t *testing.T) {
	ns := namespace(t)
	first := newClass("default-first", "Retain")
	first.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	first.Spec.Storage.Size = resource.MustParse("9Gi")
	createClass(t, first)
	create(t, controlPlane(ns, "dev", ""))
	etcd := waitEtcd(t, ns, "dev", nil)
	if got := etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation]; got != "default-first" {
		t.Fatalf("class %s recorded, want default-first", got)
	}
	create(t, claim(ns, "dev-etcd-dev-etcd-0", druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)))
	settle(t, ns, "dev")

	second := newClass("default-second", "Delete")
	second.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	second.Spec.Storage.Size = resource.MustParse("10Gi")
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
	if etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "default-first" || quantity(etcd.Spec.StorageCapacity) != "9Gi" {
		t.Errorf("the Etcd follows class %s with %s, want default-first with 9Gi after the default moved", etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation], quantity(etcd.Spec.StorageCapacity))
	}
	if pvc := getClaim(t, ns, "dev-etcd-dev-etcd-0"); pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "default-first" {
		t.Errorf("the claim records class %s, want default-first", pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation])
	}

	editClass(t, "default-first", func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	})
	grantClass(t, ns, "dev", "default-first")
	waitEtcd(t, ns, "dev", func(etcd *druidv1alpha1.Etcd) error {
		if got := quantity(etcd.Spec.Etcd.Quota); got != "3Gi" {
			return fmt.Errorf("the Etcd's quota is %s after its recorded class was edited and granted, want 3Gi", got)
		}
		return nil
	})

	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
	})
	untouched(t, ns, "dev-etcd-dev-etcd-0")
}

func datastoreAsks(t *testing.T, ns, name string) (after time.Duration) {
	t.Helper()
	r := operatorAt(k8s, revision)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cp, memory := getControlPlane(t, ns, name), &datastore.Memory{}
		look, err := r.Datastore.Look(t.Context(), cp, memory)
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
		built := r.Datastore.Build(t.Context(), cp, writes, memory, look, secrets.Items, certificates)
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
	first.Spec.Storage.Size = resource.MustParse("9Gi")
	createClass(t, first)
	create(t, controlPlane(ns, "dev", ""))
	etcd := waitEtcd(t, ns, "dev", nil)
	create(t, claim(ns, "dev-etcd-dev-etcd-0", druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)))
	settle(t, ns, "dev")

	second := newClass("survivor-second", "Delete")
	second.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	second.Spec.Storage.Size = resource.MustParse("10Gi")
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
	waitEtcd(t, ns, "dev", func(again *druidv1alpha1.Etcd) error {
		if again.UID == etcd.UID {
			return errors.New("the Etcd has not been created again yet")
		}
		if class, size := again.Annotations[lodiav1alpha1.DatastoreClassAnnotation], quantity(again.Spec.StorageCapacity); class != "survivor-first" || size != "1Gi" {
			return fmt.Errorf("the Etcd created again follows class %s with %s, want survivor-first, which its claims record, with their 1Gi", class, size)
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
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd while the class its claims record is gone, got %v", err)
	}
	if after := datastoreAsks(t, ns, "dev"); after != time.Minute {
		t.Errorf("a class the claims record and that is gone requeues after %s, want a minute: the claims are outside the cache", after)
	}

	createClass(t, newClass("survivor-first", "Retain"))
	waitEtcd(t, ns, "dev", func(again *druidv1alpha1.Etcd) error {
		if class := again.Annotations[lodiav1alpha1.DatastoreClassAnnotation]; class != "survivor-first" {
			return fmt.Errorf("the Etcd follows class %s, want survivor-first", class)
		}
		return nil
	})
}

func withoutTLS(etcd *druidv1alpha1.Etcd) druidv1alpha1.EtcdSpec {
	spec := etcd.Spec.DeepCopy()
	spec.Etcd.ClientUrlTLS, spec.Etcd.PeerUrlTLS, spec.Backup.TLS = nil, nil, nil
	return *spec
}

func TestClassGone(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "kept"
	create(t, credentials(credentialsNamespace))
	class := fullClass("vanishing", credentialsNamespace)
	class.Spec.Storage.ReclaimPolicy = "Delete"
	createClass(t, class)
	create(t, controlPlane(ns, cp, "vanishing"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	create(t, claim(ns, "kept-etcd-kept-etcd-0", nil))
	reconciled(t, ns, cp)
	settle(t, ns, cp)
	before := getEtcd(t, ns, cp)

	if err := k8s.Delete(t.Context(), newClass("vanishing", "")); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")

	renewed := renewCertificates(t, ns, cp)
	after := waitEtcd(t, ns, cp, namesGeneration(renewed))
	if got, want := withoutTLS(after), withoutTLS(before); !reflect.DeepEqual(got, want) {
		t.Errorf("the Etcd's fields from the gone class moved:\n got %+v\nwant %+v", got, want)
	}
	for _, key := range []string{lodiav1alpha1.DatastoreClassAnnotation, lodiav1alpha1.DatastoreClassUIDAnnotation, lodiav1alpha1.DatastoreClassGenerationAnnotation} {
		if after.Annotations[key] != before.Annotations[key] {
			t.Errorf("annotation %s moved from %q to %q", key, before.Annotations[key], after.Annotations[key])
		}
	}
	runStatefulSet(t, ns, cp, renewed)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "Etcd kept-etcd has quorum, 1 of 1 members ready")

	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp}, &lodiav1alpha1.ControlPlane{}))
	})
	untouched(t, ns, "kept-etcd-kept-etcd-0")
}

func TestDeletionBeforeLabelling(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	createClass(t, newClass("unlabelled", "Delete"))
	create(t, controlPlane(ns, "dev", "unlabelled"))
	reconciler := operatorAt(k8s, revision)
	buildertest.Decide(t, reconciler, getControlPlane(t, ns, "dev"))
	mustPass(t, reconciler, ns, "dev")
	getEtcd(t, ns, "dev")

	create(t, claim(ns, "dev-etcd-dev-etcd-0", druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: "dev-etcd"})))
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, reconciler, ns, "dev"); err != nil {
			return err
		}
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
	})
	deleted(t, ns, "dev-etcd-dev-etcd-0")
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
			readyOn(t, ns, "dev", 1)
			etcd, cp := getEtcd(t, ns, "dev"), getControlPlane(t, ns, "dev")

			etcdLabels := druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)
			previous := maps.Clone(etcdLabels)
			previous[lodiav1alpha1.ControlPlaneUIDLabel] = "11111111-2222-3333-4444-555555555555"
			create(t, claim(ns, "dev-etcd-dev-etcd-0", etcdLabels))
			create(t, claim(ns, "dev-etcd-dev-etcd-1", previous))
			create(t, claim(ns, "someone-elses", nil))
			settle(t, ns, "dev")
			if pvc := getClaim(t, ns, "dev-etcd-dev-etcd-0"); pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) || pvc.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != className {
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
					return errors.New("the Etcd is not being deleted")
				}
				return nil
			})
			if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
				t.Fatal("the finalizer left before the Etcd was gone")
			}
			waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting, "the ControlPlane is being deleted")
			if ready := getControlPlane(t, ns, "dev").Status.Datastore.ReadyReplicas; ptr.Deref(ready, 0) != 1 {
				t.Errorf("status.datastore.readyReplicas is %d while the Etcd that is going still has its member, want 1", ptr.Deref(ready, 0))
			}
			untouched(t, ns, "dev-etcd-dev-etcd-0")
			untouched(t, ns, "dev-etcd-dev-etcd-1")
			for _, name := range []string{"dev-etcd", "dev-etcd-compaction", "dev-etcd-copy"} {
				if err := k8s.Delete(t.Context(), waitPolicyNamed(t, ns, name, nil)); err != nil {
					t.Fatal(err)
				}
			}

			released := client.MergeFrom(etcd.DeepCopy())
			etcd.Finalizers = nil
			if err := k8s.Patch(t.Context(), etcd, released); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev"}, &lodiav1alpha1.ControlPlane{}))
			})
			if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{})); err != nil {
				t.Errorf("the Etcd: %v", err)
			}
			for _, name := range []string{"dev-etcd", "dev-etcd-compaction", "dev-etcd-copy"} {
				if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &networkingv1.NetworkPolicy{})); err != nil {
					t.Errorf("a pass of the deletion wrote the NetworkPolicy %s again: %v", name, err)
				}
			}
			if policy == "Delete" {
				deleted(t, ns, "dev-etcd-dev-etcd-0")
			} else {
				untouched(t, ns, "dev-etcd-dev-etcd-0")
			}
			untouched(t, ns, "dev-etcd-dev-etcd-1")
			untouched(t, ns, "someone-elses")
		})
	}
}

func waitPolicy(t *testing.T, ns, cp string, check func(*networkingv1.NetworkPolicy) error) *networkingv1.NetworkPolicy {
	t.Helper()
	return waitPolicyNamed(t, ns, cp+"-etcd", check)
}

func waitPolicyNamed(t *testing.T, ns, name string, check func(*networkingv1.NetworkPolicy) error) *networkingv1.NetworkPolicy {
	t.Helper()
	policy := &networkingv1.NetworkPolicy{}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, policy); err != nil {
			return err
		}
		if check != nil {
			return check(policy)
		}
		return nil
	})
	return policy
}

func policySpec(cp string, store bool) networkingv1.NetworkPolicySpec {
	members := &metav1.LabelSelector{MatchLabels: map[string]string{
		"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": cp + "-etcd", "app.kubernetes.io/name": cp + "-etcd",
	}}
	clientService := &metav1.LabelSelector{MatchLabels: map[string]string{
		"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": cp + "-etcd", "app.kubernetes.io/component": "etcd-statefulset",
	}}
	apiServer := &metav1.LabelSelector{MatchLabels: map[string]string{"lodia.io/control-plane": cp, "app.kubernetes.io/name": "kube-apiserver"}}
	rehearsal := &metav1.LabelSelector{MatchLabels: map[string]string{"lodia.io/control-plane": cp, "app.kubernetes.io/name": "rehearsal"}}
	tcp := func(port int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(port))}
	}
	memberPorts := []networkingv1.NetworkPolicyPort{tcp(2379), tcp(2380)}
	druidPorts := []networkingv1.NetworkPolicyPort{tcp(2379)}
	if store {
		memberPorts = append(memberPorts, tcp(8080))
		druidPorts = append(druidPorts, tcp(8080))
	}
	return networkingv1.NetworkPolicySpec{
		PodSelector: *members,
		Ingress: []networkingv1.NetworkPolicyIngressRule{
			{From: []networkingv1.NetworkPolicyPeer{{PodSelector: apiServer}}, Ports: []networkingv1.NetworkPolicyPort{tcp(2379)}},
			{From: []networkingv1.NetworkPolicyPeer{{PodSelector: rehearsal}}, Ports: []networkingv1.NetworkPolicyPort{tcp(2379)}},
			{From: []networkingv1.NetworkPolicyPeer{{PodSelector: members}}, Ports: memberPorts},
			{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": druidtest.Namespace}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"gardener.cloud/role": "etcd-druid"}},
				}},
				Ports: druidPorts,
			},
			{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": operatorNamespace}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "lodia"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{tcp(2379)},
			},
		},
		Egress:      slices.Concat([]networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{PodSelector: clientService}}, Ports: memberPorts}}, network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress),
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
	}
}

func jobPolicySpecs(cp string) map[string]networkingv1.NetworkPolicySpec {
	return map[string]networkingv1.NetworkPolicySpec{
		cp + "-etcd-compaction": {
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{
				"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": cp + "-etcd", "app.kubernetes.io/name": cp + "-etcd-compactor",
			}},
			Egress:      slices.Concat(network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress),
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
		cp + "-etcd-copy": {
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"lodia.io/control-plane": cp, "app.kubernetes.io/name": "etcd-copy"}},
			Egress:      slices.Concat(network.DNS(), network.Public(), network.StoreEgress),
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
		cp + "-etcd-rehearsal": {
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"lodia.io/control-plane": cp, "lodia.io/rehearsal": "restore"}},
			Egress: slices.Concat(network.DNS(), network.Public(), network.StoreEgress, []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": cp + "-etcd", "app.kubernetes.io/component": "etcd-statefulset",
				}}}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(2379))}},
			}}),
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}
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
	ns, credentialsNamespace := namespace(t), namespace(t)
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("isolating", credentialsNamespace))
	createClass(t, newClass("isolating-plain", "Retain"))
	unblock := map[string]func(){}
	for _, name := range []string{"backed", "plain", "backed-ha", "plain-ha"} {
		unblock[name] = blockCertificates(t, ns, name)
	}
	create(t, controlPlane(ns, "backed", "isolating"))
	create(t, controlPlane(ns, "plain", "isolating-plain"))
	for name, class := range map[string]string{"backed-ha": "isolating", "plain-ha": "isolating-plain"} {
		ha := controlPlane(ns, name, class)
		ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
		create(t, ha)
	}
	waitCondition(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for etcd's certificates")
	for _, name := range []string{"plain-etcd", "plain-etcd-compaction", "plain-etcd-copy"} {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
			t.Fatalf("want no NetworkPolicy %s before the certificates, got %v", name, err)
		}
	}

	for _, row := range []struct {
		cp    string
		store bool
	}{{"backed", true}, {"plain", false}, {"backed-ha", true}, {"plain-ha", false}} {
		t.Run(row.cp, func(t *testing.T) {
			unblock[row.cp]()
			policy := waitPolicy(t, ns, row.cp, nil)
			cp := getControlPlane(t, ns, row.cp)
			sameSpec(t, policy.Spec, policySpec(row.cp, row.store))
			if want := map[string]string{"lodia.io/control-plane": row.cp}; !reflect.DeepEqual(policy.Labels, want) {
				t.Errorf("labels %v, want %v", policy.Labels, want)
			}
			if want := []metav1.OwnerReference{{
				APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: row.cp, UID: cp.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}}; !reflect.DeepEqual(policy.OwnerReferences, want) {
				t.Errorf("ownerReferences %+v, want %+v", policy.OwnerReferences, want)
			}

			settle(t, ns, row.cp)
			if again := getPolicy(t, ns, row.cp); again.ResourceVersion != policy.ResourceVersion {
				t.Fatalf("a further pass moved the NetworkPolicy from resourceVersion %s to %s", policy.ResourceVersion, again.ResourceVersion)
			}

			if err := k8s.Delete(t.Context(), policy); err != nil {
				t.Fatal(err)
			}
			again := waitPolicy(t, ns, row.cp, func(p *networkingv1.NetworkPolicy) error {
				if p.UID == policy.UID {
					return errors.New("the deleted NetworkPolicy is still there")
				}
				return nil
			})
			sameSpec(t, again.Spec, policySpec(row.cp, row.store))

			for name, spec := range jobPolicySpecs(row.cp) {
				job := waitPolicyNamed(t, ns, name, nil)
				sameSpec(t, job.Spec, spec)
				if want := map[string]string{"lodia.io/control-plane": row.cp}; !reflect.DeepEqual(job.Labels, want) {
					t.Errorf("%s's labels %v, want %v", name, job.Labels, want)
				}
				if want := []metav1.OwnerReference{{
					APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: row.cp, UID: cp.UID, Controller: new(true), BlockOwnerDeletion: new(true),
				}}; !reflect.DeepEqual(job.OwnerReferences, want) {
					t.Errorf("%s's ownerReferences %+v, want %+v", name, job.OwnerReferences, want)
				}
				if err := k8s.Delete(t.Context(), job); err != nil {
					t.Fatal(err)
				}
				again := waitPolicyNamed(t, ns, name, func(p *networkingv1.NetworkPolicy) error {
					if p.UID == job.UID {
						return fmt.Errorf("the deleted NetworkPolicy %s is still there", name)
					}
					return nil
				})
				sameSpec(t, again.Spec, spec)
			}
		})
	}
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
		name, cp, policy string
		labels           map[string]string
		owner            metav1.OwnerReference
		message          string
	}{
		{"a previous ControlPlane", "succeeded", "succeeded-etcd", map[string]string{lodiav1alpha1.ControlPlaneLabel: "succeeded"}, metav1.OwnerReference{
			APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "succeeded", UID: "11111111-2222-3333-4444-555555555555",
			Controller: new(true), BlockOwnerDeletion: new(true),
		}, "NetworkPolicy succeeded-etcd is controlled by ControlPlane succeeded (UID 11111111-2222-3333-4444-555555555555)"},
		{"another controller, unlabelled", "fenced", "fenced-etcd", nil, fence,
			"NetworkPolicy fenced-etcd is controlled by Fence edge (UID 66666666-7777-8888-9999-000000000000)"},
		{"another controller's, of the compaction Job", "fenced-job", "fenced-job-etcd-compaction", nil, fence,
			"NetworkPolicy fenced-job-etcd-compaction is controlled by Fence edge (UID 66666666-7777-8888-9999-000000000000)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ns := namespace(t)
			foreign := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{
				Name: row.policy, Namespace: ns, Labels: row.labels, OwnerReferences: []metav1.OwnerReference{row.owner},
			}}
			create(t, foreign)
			create(t, controlPlane(ns, row.cp, "policed"))
			waitEtcd(t, ns, row.cp, namesGeneration(1))
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not taken up generation 1")
			runStatefulSet(t, ns, row.cp, 1)
			setEtcdStatus(t, ns, row.cp)
			reconciled(t, ns, row.cp)
			waitCondition(t, ns, row.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, row.message)
			again := &networkingv1.NetworkPolicy{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: row.policy}, again); err != nil {
				t.Fatal(err)
			}
			if again.ResourceVersion != foreign.ResourceVersion {
				t.Fatalf("the NetworkPolicy another owner keeps moved from resourceVersion %s to %s: owners %+v", foreign.ResourceVersion, again.ResourceVersion, again.OwnerReferences)
			}

			if err := k8s.Delete(t.Context(), foreign); err != nil {
				t.Fatal(err)
			}
			settle(t, ns, row.cp)
			waitCondition(t, ns, row.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
			cp := getControlPlane(t, ns, row.cp)
			waitPolicyNamed(t, ns, row.policy, func(p *networkingv1.NetworkPolicy) error {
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
	sameSpec(t, policy.Spec, policySpec("adopter", false))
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
	readyOn(t, ns, cp, 1)
	reconciled(t, ns, cp)
	waitPolicy(t, ns, cp, nil)
	takeAway(t, ns, cp)
	injected := errors.New("injected: the API server did not answer")
	lagging := func(failPolicy string) func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*networkingv1.NetworkPolicy); ok && key.Name == failPolicy {
				return injected
			}
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if sts, ok := obj.(*appsv1.StatefulSet); ok {
				sts.Status.UpdatedReplicas = 0
			}
			return nil
		}
	}
	for _, policy := range []string{cp + "-etcd", cp + "-etcd-compaction", cp + "-etcd-copy"} {
		for _, row := range []struct {
			name  string
			funcs interceptor.Funcs
			err   error
		}{
			{"the read", interceptor.Funcs{Get: lagging(policy)}, injected},
			{"the apply, past its deadline", interceptor.Funcs{Get: lagging(""), Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if applies(obj, "NetworkPolicy", policy) {
					return context.DeadlineExceeded
				}
				return c.Apply(ctx, obj, opts...)
			}}, context.DeadlineExceeded},
		} {
			t.Run(policy+", "+row.name, func(t *testing.T) {
				if _, err := decide(t, operatorAt(k8s, revision), ns, cp); err != nil {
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
				failing := interceptor.NewClient(k8s, row.funcs)
				if _, err := decide(t, builder(failing, failing, revision), ns, cp); !errors.Is(err, row.err) {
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
}

func TestARefusedPolicyKeepsTheGenerationThroughAnEdit(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		cp, policy string
	}{{"walled-edit", "etcd"}, {"walled-compaction", "etcd-compaction"}} {
		t.Run(row.cp, func(t *testing.T) {
			ns, cp, policy, class := namespace(t), row.cp, row.policy, "walling-"+strings.TrimPrefix(row.cp, "walled-")
			createClass(t, newClass(class, "Retain"))
			refused := refusePolicy(t, ns, cp+"-"+policy)
			create(t, controlPlane(ns, cp, class))
			waitEtcd(t, ns, cp, namesGeneration(1))
			runStatefulSet(t, ns, cp, 1)
			setEtcdStatus(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members ready; the API server refuses NetworkPolicy "+cp+"-"+policy+": "+refused.of(cp+"-"+policy))
			taken := getControlPlane(t, ns, cp)
			edited := taken.DeepCopy()
			edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
			if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
				t.Fatal(err)
			}
			reconciler := operatorAt(k8s, revision)
			testenv.Eventually(t, func() error {
				if _, err := passOf(t, reconciler, ns, cp); !apistatus.Refused(err) {
					return fmt.Errorf("a pass whose NetworkPolicy %s-%s is refused returned %w, want the refusal", cp, policy, err)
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
		})
	}
}

func TestAHeldClassKeepsItsNoteBesideARefusedJobPolicy(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "held-walled"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("holding-walled", credentialsNamespace))
	create(t, controlPlane(ns, cp, "holding-walled"))
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	refused := refusePolicy(t, ns, cp+"-etcd-compaction")
	if err := k8s.Delete(t.Context(), &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cp + "-etcd-compaction"}}); err != nil {
		t.Fatal(err)
	}
	editClass(t, "holding-walled", func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("3Gi"))
	})
	grantClass(t, ns, cp, "holding-walled")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"has quorum, 1 of 1 members ready; the API server refuses NetworkPolicy held-walled-etcd-compaction: "+refused.of("held-walled-etcd-compaction")+"; DatastoreClass holding-walled is held: its credentials Secret "+credentialsNamespace+"/s3 is missing")
}
