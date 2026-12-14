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
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/watch"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/datastore/datastoretest"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	k8s            client.WithWatch
	cached         client.Client
	apiReader      client.Reader
	asDatastore    *rest.Config
	managerReads   *reads
	managerLatches *datastore.Latches
	etcd           string
)

type reads struct {
	client.Client
	mu        sync.Mutex
	etcdReady map[client.ObjectKey]druidv1alpha1.Condition
	paused    map[client.ObjectKey]int64
	left      map[string]bool
}

func (r *reads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && r.leaves(key.Namespace) {
		return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), key.Name)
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
		if ptr.Deref(read.Spec.Paused, false) {
			r.paused[key] = max(r.paused[key], read.Generation)
		}
	}
	return nil
}

func (r *reads) leave(ns string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.left[ns] = true
}

func (r *reads) leaves(ns string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.left[ns]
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

const (
	druidNamespace    = "druid-system"
	druidDeployment   = "etcd-druid"
	druidVersion      = "v0.39.2"
	operatorNamespace = "lodia-system"
	revision          = "v0.0.0-test+running"
	previousRevision  = "v0.0.0-test+previous"
)

var (
	network          = egress.Default()
	defaultResources = operator.DefaultConfig().Defaults.Resources
)

func newDruid() *etcddruid.Engine {
	return &etcddruid.Engine{Namespace: druidNamespace, Deployment: druidDeployment, Version: druidVersion, StatusSync: time.Hour}
}

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the datastore controller tests")
	druid, err := druidtest.CRDs()
	if err != nil {
		fmt.Fprintln(os.Stderr, "etcd-druid CRDs:", err)
		os.Exit(1)
	}
	env := testenv.Start(testenv.Options{
		Scheme:                 testenv.Scheme(druidv1alpha1.AddToScheme),
		CRDs:                   druid,
		EnforceOwnerReferences: true,
	})
	k8s, etcd = env.Client, env.Etcd()
	asDatastore = env.AsController("datastore")
	if err := runDruid(context.Background()); err != nil {
		env.Fatal("etcd-druid's Deployment", err)
	}
	mgr := env.Manager(asDatastore, false, operator.DiscoveryConfig{})
	managerReads = &reads{Client: mgr.GetClient(), etcdReady: map[client.ObjectKey]druidv1alpha1.Condition{}, paused: map[client.ObjectKey]int64{}, left: map[string]bool{}}
	managerLatches = datastore.NewLatches()
	if err := (&datastore.Reconciler{Client: managerReads, Reader: mgr.GetAPIReader(), Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, EtcdClient: dialRestored, Clock: clock.RealClock{}, Latches: managerLatches, Store: managerStore}).SetupWithManager(mgr, 10); err != nil {
		env.Fatal("controller", err)
	}
	ctx := env.StartManager(mgr)
	for _, obj := range []client.Object{&lodiav1alpha1.Backup{}, &druidv1alpha1.EtcdOpsTask{}, &druidv1alpha1.EtcdCopyBackupsTask{}} {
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
	if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		grant(t, cp, revision)
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), cp); err != nil {
			t.Fatal(err)
		}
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
	cp := getControlPlane(t, ns, name)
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
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/lifecycle"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func runDruid(ctx context.Context) error {
	labels := map[string]string{"app.kubernetes.io/name": druidDeployment}
	druid := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: druidDeployment, Namespace: druidNamespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd-druid", Image: "europe-docker.pkg.dev/gardener-project/releases/gardener/etcd-druid:" + druidVersion}}},
			},
		},
	}
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: druidNamespace}},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "lodia-etcd-druid", Namespace: druidNamespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{appsv1.GroupName}, Resources: []string{"deployments"}, ResourceNames: []string{druidDeployment}, Verbs: []string{"get"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "lodia-etcd-druid", Namespace: druidNamespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "lodia-etcd-druid"},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: "lodia-datastore"}},
		},
		druid,
	} {
		if err := k8s.Create(ctx, obj); err != nil {
			return err
		}
	}
	druid.Status = appsv1.DeploymentStatus{ObservedGeneration: druid.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	return k8s.Status().Update(ctx, druid)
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
			Version:            "v1.37.1",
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

func writeGeneration(t *testing.T, ns, cp string, generation int, only ...contract.EtcdCertificateRole) {
	t.Helper()
	secrets, err := datastoretest.Generation(getControlPlane(t, ns, cp), generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-ca-bundle"}, &corev1.Secret{}); apierrors.IsNotFound(err) {
		create(t, caBundle(t, ns, cp, time.Now()))
	}
	for _, secret := range secrets {
		if len(only) > 0 && !slices.ContainsFunc(only, func(certificate contract.EtcdCertificateRole) bool {
			return secret.Name == contract.EtcdCertificateSecretName(cp, certificate, generation)
		}) {
			continue
		}
		create(t, secret)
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
	generation := getControlPlane(t, ns, name).Generation
	testenv.Eventually(t, func() error {
		if read := managerReads.pausedAt(client.ObjectKey{Namespace: ns, Name: name}); read < generation {
			return fmt.Errorf("the suite's manager has read the ControlPlane paused at generation %d, want %d", read, generation)
		}
		return nil
	})
}

func waitCondition(t *testing.T, ns, name string, status metav1.ConditionStatus, reason, message string) {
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
		case condition.ObservedGeneration != cp.Generation:
			return fmt.Errorf("observedGeneration %d, generation %d", condition.ObservedGeneration, cp.Generation)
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
		condition := meta.FindStatusCondition(current.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if condition == nil || condition.ObservedGeneration != cp.Generation {
			return fmt.Errorf("generation %d not yet reported: %+v", cp.Generation, condition)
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
	create(t, controlPlane(ns, "dev", "mapped"))

	testenv.Eventually(t, func() error {
		if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
			return fmt.Errorf("the finalizer %s is not on the ControlPlane", lodiav1alpha1.DatastoreFinalizer)
		}
		return nil
	})
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for a complete generation of the etcd certificates")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd before the first certificate generation, got %v", err)
	}

	writeGeneration(t, ns, "dev", 1)
	etcd := waitEtcd(t, ns, "dev", namesGeneration(1))
	var cp *lodiav1alpha1.ControlPlane
	testenv.Eventually(t, func() error {
		if cp = getControlPlane(t, ns, "dev"); len(cp.Status.Datastore.EtcdServers) == 0 {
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
		{"etcd.resources' memory limit → spec.etcd.env", etcd.Spec.Etcd.EnvVar, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1932735276"}, {Name: "GOGC", Value: "50"}}},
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
			EtcdServers:  []lodiav1alpha1.HostPort{{Host: "dev-etcd-client." + ns + ".svc", Port: 2379}},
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

func TestAClassWithoutEtcdSettingsTakesTheDefaultsAndALimitAloneNoMemoryRequest(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("without-etcd-settings", "Delete"))
	limited := newClass("limited", "Delete")
	limited.Spec.Etcd = &lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")}}}
	createClass(t, limited)
	create(t, controlPlane(ns, "plain", "without-etcd-settings"))
	create(t, controlPlane(ns, "limited", "limited"))
	writeGeneration(t, ns, "plain", 1)
	writeGeneration(t, ns, "limited", 1)
	plain, limit := waitEtcd(t, ns, "plain", namesGeneration(1)), waitEtcd(t, ns, "limited", namesGeneration(1))
	gc := corev1.EnvVar{Name: "GOGC", Value: "50"}
	for _, row := range []struct {
		field     string
		got, want any
	}{
		{"the defaults → spec.etcd.resources", resources(plain.Spec.Etcd.Resources), "requests cpu=50m memory=128Mi limits memory=8Gi"},
		{"the defaults → spec.backup.resources", resources(plain.Spec.Backup.Resources), "requests cpu=50m memory=128Mi limits memory=8Gi"},
		{"the default memory limit → spec.etcd.env", plain.Spec.Etcd.EnvVar, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "7730941131"}, gc}},
		{"a memory limit alone → spec.etcd.resources without a memory request", resources(limit.Spec.Etcd.Resources), "requests cpu=50m memory=0 limits memory=4Gi"},
		{"a memory limit alone → spec.etcd.env", limit.Spec.Etcd.EnvVar, []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "3865470561"}, gc}},
	} {
		t.Run(row.field, func(t *testing.T) {
			if !reflect.DeepEqual(row.got, row.want) {
				t.Errorf("got %+v, want %+v", row.got, row.want)
			}
		})
	}
	if _, set := limit.Spec.Etcd.Resources.Requests[corev1.ResourceMemory]; set {
		t.Errorf("a class naming a memory limit alone renders a memory request %v", limit.Spec.Etcd.Resources.Requests)
	}
}

func TestConditionsFromState(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("state", "Retain"))
	events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns))
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	create(t, controlPlane(ns, "dev", "state"))
	var first *metav1.Condition
	for first == nil {
		select {
		case event := <-events.ResultChan():
			if cp, ok := event.Object.(*lodiav1alpha1.ControlPlane); ok && event.Type == watch.Modified {
				first = meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("no DatastoreReady condition was written")
		}
	}
	if first.Status != metav1.ConditionUnknown || first.Reason != lodiav1alpha1.ReasonReconciling {
		t.Errorf("the first DatastoreReady is %s/%s %q, want Unknown/%s", first.Status, first.Reason, first.Message, lodiav1alpha1.ReasonReconciling)
	}

	writeGeneration(t, ns, "dev", 1)
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd dev-etcd")
	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*druidv1alpha1.Etcd); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}))
	reconciler := &datastore.Reconciler{Client: failing, Reader: failing, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "dev"}}); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Etcd read fails returned %v, want the read's error", err)
	}
}

func TestEtcdRefused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("refused", "Retain"))
	binding := refuseEtcds(t, ns)

	create(t, controlPlane(ns, "dev", "refused"))
	writeGeneration(t, ns, "dev", 1)
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonRefused,
		"the API server refuses Etcd dev-etcd on certificate generation 1 with the fields of DatastoreClass refused generation 1; the reason is in Lodia's log")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd while the API server refuses it, got %v", err)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	waitEtcd(t, ns, "dev", namesGeneration(1))
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd dev-etcd")
}

// A refused apply over an etcd that serves keeps DatastoreReady True with the refusal, at the generation it took up through an edit.
func TestARefusedApplyKeepsTheDatastoreThatRuns(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "kept"
	createClass(t, newClass("keeps-running", "Retain"))
	create(t, controlPlane(ns, cp, "keeps-running"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	running := getControlPlane(t, ns, cp).Status.Datastore
	if len(running.EtcdServers) == 0 || len(running.EtcdServers) != 1 {
		t.Fatalf("a running Etcd left status.datastore %+v", running)
	}

	refuseEtcds(t, ns)
	writeGeneration(t, ns, cp, 2)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members ready; the API server refuses Etcd "+cp+"-etcd on certificate generation 2")
	taken := getControlPlane(t, ns, cp)
	edited := taken.DeepCopy()
	edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
		t.Fatal(err)
	}
	reconciler := &datastore.Reconciler{Client: k8s, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	testenv.Eventually(t, func() error {
		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !apistatus.Refused(err) {
			return fmt.Errorf("a pass whose Etcd is refused returned %w", err)
		}
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.ObservedGeneration != taken.Generation {
			return fmt.Errorf("DatastoreReady is %+v after a pass at generation %d, want True Refused at %d", c, edited.Generation, taken.Generation)
		}
		return nil
	})
	got := getControlPlane(t, ns, cp)
	if len(got.Status.Datastore.EtcdServers) == 0 || !reflect.DeepEqual(got.Status.Datastore.EtcdServers, running.EtcdServers) {
		t.Errorf("a refused apply left status.datastore %+v, want the running Etcd's endpoints %+v", got.Status.Datastore, running.EtcdServers)
	}
	if backup := meta.FindStatusCondition(got.Status.Conditions, lodiav1alpha1.ConditionBackupReady); backup == nil || backup.Reason != lodiav1alpha1.ReasonNoBackupStore {
		t.Errorf("a refused apply left BackupReady %+v, want the running Etcd's NoBackupStore", backup)
	}
}

func TestACredentialsCopyTheAPIServerRefusesIsThePasssError(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "copy-refused"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("refused-copy", credentialsNamespace))
	create(t, controlPlane(ns, cp, "refused-copy"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)

	refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}}, func() client.Object {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}}
	})
	reconciler := &datastore.Reconciler{Client: k8s, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !apistatus.Refused(err) {
		t.Fatalf("a pass whose credentials copy is refused returned %v, want the refusal, which the log then holds", err)
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "DatastoreClass refused-copy is held: the API server refuses "+cp+"-etcd-backup; the reason is in Lodia's log")
}

func TestARefusalWhoseStatusApplyMeetsAnotherWriteIsStillThePasssError(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "copy-conflicted"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("conflicted-copy", credentialsNamespace))
	create(t, controlPlane(ns, cp, "conflicted-copy"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	managerReads.leave(ns)
	refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}}, func() client.Object {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}}
	})
	plane := getControlPlane(t, ns, cp)
	reconciler := &datastore.Reconciler{Client: k8s, Reader: afterRead(func() { rewrite(t, plane) }), Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	if result, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !apistatus.Refused(err) {
		t.Fatalf("a pass whose credentials copy is refused and whose status apply met another write returned %+v, %v, want the refusal", result, err)
	}
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Message != "another manager's" {
		t.Errorf("DatastoreReady is %+v, want the other manager's write left as it is", c)
	}
}

func refuseEtcds(t *testing.T, ns string) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	return refuse(t, ns, admissionregistrationv1.Rule{APIGroups: []string{druidv1alpha1.SchemeGroupVersion.Group}, APIVersions: []string{"v1alpha1"}, Resources: []string{"etcds"}}, func() client.Object {
		return &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}, Spec: druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}}}
	})
}

func refuse(t *testing.T, ns string, rule admissionregistrationv1.Rule, probe func() client.Object) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	return refuseUnless(t, ns, "refuse-"+rule.Resources[0]+"-in-"+ns, rule, "object.metadata.namespace != '"+ns+"'", probe)
}

func refusePolicy(t *testing.T, ns, name string) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	return refuseUnless(t, ns, "refuse-"+name+"-in-"+ns, admissionregistrationv1.Rule{APIGroups: []string{networkingv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"networkpolicies"}}, "object.metadata.namespace != '"+ns+"' || !(object.metadata.name in ['"+name+"', 'probe'])", func() client.Object {
		return &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}}
	})
}

func refuseUnless(t *testing.T, ns, name string, rule admissionregistrationv1.Rule, expression string, probe func() client.Object) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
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
	return binding
}

func TestPaused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("paused", "Delete"))
	paused := controlPlane(ns, "dev", "paused")
	paused.Spec.Paused = new(true)
	create(t, paused)
	writeGeneration(t, ns, "dev", 1)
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
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd dev-etcd")
	if !controllerutil.ContainsFinalizer(getControlPlane(t, ns, "dev"), lodiav1alpha1.DatastoreFinalizer) {
		t.Fatal("the finalizer is not on the unpaused ControlPlane")
	}

	pause(t, ns, "dev")
	writeGeneration(t, ns, "dev", 2)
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

func TestNewestCompleteGeneration(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("generations", "Retain"))
	create(t, controlPlane(ns, "dev", "generations"))
	writeGeneration(t, ns, "dev", 1)
	waitEtcd(t, ns, "dev", namesGeneration(1))

	writeGeneration(t, ns, "dev", 2, contract.EtcdCARole, contract.EtcdServerRole, contract.EtcdPeerRole, contract.EtcdBackupRestoreRole)
	settle(t, ns, "dev")
	if err := namesGeneration(1)(getEtcd(t, ns, "dev")); err != nil {
		t.Fatalf("four of five Secrets of generation 2: %v", err)
	}

	secrets, err := datastoretest.Generation(getControlPlane(t, ns, "dev"), 2)
	if err != nil {
		t.Fatal(err)
	}
	terminating := secrets[slices.IndexFunc(secrets, func(s *corev1.Secret) bool {
		return s.Name == contract.EtcdCertificateSecretName("dev", contract.EtcdClientRole, 2)
	})]
	label := terminating.Labels[lodiav1alpha1.EtcdCertificatesLabel]
	delete(terminating.Labels, lodiav1alpha1.EtcdCertificatesLabel)
	terminating.Finalizers = []string{"lodia.io/test"}
	create(t, terminating)
	if err := k8s.Delete(t.Context(), terminating); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(terminating), terminating); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(terminating.DeepCopy())
	terminating.Labels[lodiav1alpha1.EtcdCertificatesLabel] = label
	if err := k8s.Patch(t.Context(), terminating, patch); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, "dev")
	if err := namesGeneration(1)(getEtcd(t, ns, "dev")); err != nil {
		t.Fatalf("the fifth Secret of generation 2 being deleted: %v", err)
	}
	patch = client.MergeFrom(terminating.DeepCopy())
	terminating.Finalizers = nil
	if err := k8s.Patch(t.Context(), terminating, patch); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		err := k8s.Get(t.Context(), client.ObjectKeyFromObject(terminating), &corev1.Secret{})
		switch {
		case err == nil:
			return errors.New("the terminating Secret is still there")
		case !apierrors.IsNotFound(err):
			return err
		}
		return nil
	})

	writeGeneration(t, ns, "dev", 2, contract.EtcdClientRole)
	etcd := waitEtcd(t, ns, "dev", namesGeneration(2))

	settle(t, ns, "dev")
	if again := getEtcd(t, ns, "dev"); again.ResourceVersion != etcd.ResourceVersion {
		t.Fatalf("a further reconcile moved the Etcd from resourceVersion %s to %s", etcd.ResourceVersion, again.ResourceVersion)
	}
}

func TestGenerationsMoveForward(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("forward", "Retain"))
	create(t, controlPlane(ns, "dev", "forward"))
	writeGeneration(t, ns, "dev", 1)
	writeGeneration(t, ns, "dev", 2)
	waitEtcd(t, ns, "dev", namesGeneration(2))

	held := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: contract.EtcdCertificateSecretName("dev", contract.EtcdClientRole, 2)}, held); err != nil {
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
	if err := namesGeneration(2)(getEtcd(t, ns, "dev")); err != nil {
		t.Fatalf("a Secret of generation 2 being deleted, generation 1 the newest complete: %v", err)
	}

	writeGeneration(t, ns, "dev", 3)
	waitEtcd(t, ns, "dev", namesGeneration(3))
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(held), held); err != nil {
		t.Fatal(err)
	}
	patch = client.MergeFrom(held.DeepCopy())
	held.Finalizers = nil
	if err := k8s.Patch(t.Context(), held, patch); err != nil {
		t.Fatal(err)
	}
}

func TestOnlyItsOwnGenerationsCount(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("owned", "Retain"))
	create(t, controlPlane(ns, "dev", "owned"))
	writeWith := func(generation int, owners []metav1.OwnerReference) {
		secrets, err := datastoretest.Generation(getControlPlane(t, ns, "dev"), generation)
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range secrets {
			secret.OwnerReferences = owners
			create(t, secret)
		}
	}
	writeWith(1, []metav1.OwnerReference{{
		APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: "dev", UID: "11111111-2222-3333-4444-555555555555",
		Controller: new(true), BlockOwnerDeletion: new(true),
	}})
	writeWith(2, nil)
	settle(t, ns, "dev")
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for a complete generation of the etcd certificates")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no Etcd on a predecessor's or an unowned generation, got %v", err)
	}

	writeGeneration(t, ns, "dev", 3)
	waitEtcd(t, ns, "dev", namesGeneration(3))
}

func TestMountedSecretsMustExist(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "mounted"
	createClass(t, newClass("mounting", "Retain"))
	create(t, controlPlane(ns, cp, "mounting"))
	writeGeneration(t, ns, cp, 1)
	writeGeneration(t, ns, cp, 2)
	waitEtcd(t, ns, cp, namesGeneration(2))
	readyOn(t, ns, cp, 2)

	for _, certificate := range contract.EtcdCertificateRoles() {
		if err := k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: contract.EtcdCertificateSecretName(cp, certificate, 2)}}); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning,
		"Secrets Etcd mounted-etcd mounts do not exist: mounted-etcd-backup-restore-2, mounted-etcd-ca-2, mounted-etcd-client-2, mounted-etcd-peer-2, mounted-etcd-server-2")
	if err := namesGeneration(2)(getEtcd(t, ns, cp)); err != nil {
		t.Fatalf("the Etcd left the generation it names for an older one: %v", err)
	}

	writeGeneration(t, ns, cp, 3)
	waitEtcd(t, ns, cp, namesGeneration(3))
	readyOn(t, ns, cp, 3)
	terminating := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: contract.EtcdCertificateSecretName(cp, contract.EtcdCARole, 3)}, terminating); err != nil {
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
	released := client.MergeFrom(terminating.DeepCopy())
	terminating.Finalizers = nil
	if err := k8s.Patch(t.Context(), terminating, released); err != nil {
		t.Fatal(err)
	}
}

func TestDatastoreClassNotFound(t *testing.T) {
	ns := namespace(t)
	create(t, controlPlane(ns, "named", "absent"))
	waitCondition(t, ns, "named", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass absent does not exist")

	create(t, controlPlane(ns, "unnamed", ""))
	waitCondition(t, ns, "unnamed", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassNotFound, "no DatastoreClass is annotated")

	for _, name := range []string{"default-a", "default-b"} {
		class := newClass(name, "Retain")
		class.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
		class.Spec.Storage.Size = resource.MustParse("9Gi")
		createClass(t, class)
	}
	waitCondition(t, ns, "unnamed", metav1.ConditionFalse, lodiav1alpha1.ReasonDatastoreClassAmbiguous, "2 DatastoreClasses are annotated")

	if err := k8s.Delete(t.Context(), newClass("default-b", "")); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, "unnamed", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for a complete generation")
	writeGeneration(t, ns, "unnamed", 1)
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
	writeGeneration(t, ns, "backed", 1)
	waitCondition(t, ns, "backed", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "DatastoreClass backed-up cannot be applied yet: its credentials Secret "+credentialsNamespace+"/s3 is missing")
	if after := reconcileNow(t, ns, "backed"); after != time.Minute {
		t.Errorf("a class waiting on its credentials requeues after %s, want a minute: the class's Secret is outside the cache", after)
	}
	for _, name := range []string{"backed-etcd-compaction", "backed-etcd-copy"} {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, &networkingv1.NetworkPolicy{}); err != nil {
			t.Errorf("NetworkPolicy %s while the class cannot be applied: %v, want it written before any Etcd", name, err)
		}
	}

	source := credentials(credentialsNamespace)
	create(t, source)
	settle(t, ns, "backed")
	waitEtcd(t, ns, "backed", func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Spec.Backup.Store == nil || ptr.Deref(etcd.Spec.Backup.Store.SecretRef, corev1.SecretReference{}).Name != "backed-etcd-backup" {
			return fmt.Errorf("the store does not name the copy: %+v", etcd.Spec.Backup.Store)
		}
		return nil
	})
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

	createClass(t, newClass("plain", "Retain"))
	create(t, controlPlane(ns, "plain", "plain"))
	writeGeneration(t, ns, "plain", 1)
	etcd := waitEtcd(t, ns, "plain", nil)
	if etcd.Spec.Backup.Store != nil {
		t.Errorf("a class without backup.store rendered a store: %+v", etcd.Spec.Backup.Store)
	}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "plain-etcd-backup"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("want no credentials copy without a store, got %v", err)
	}
}

const snapshotParser = "https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapstore/snapshot.go#L34-L59"

func snapshotPrefix(key string) string {
	for _, version := range []string{"v1/", "v2/"} {
		if i := strings.LastIndex(key, version); i >= 0 {
			return key[:i+len(version)]
		}
	}
	return ""
}

func TestBackupPrefixHoldsNoName(t *testing.T) {
	t.Parallel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-v1"}}
	create(t, ns)
	credentialsNamespace := namespace(t)
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("nameless", credentialsNamespace))
	create(t, controlPlane(ns.Name, "v1", "nameless"))
	writeGeneration(t, ns.Name, "v1", 1)
	store := ptr.Deref(waitEtcd(t, ns.Name, "v1", nil).Spec.Backup.Store, druidv1alpha1.StoreSpec{})
	cp := getControlPlane(t, ns.Name, "v1")
	if want := "prod/" + string(ns.UID) + "/controlplanes/" + string(cp.UID); store.Prefix != want {
		t.Fatalf("ControlPlane v1 in namespace team-v1 has the backup prefix %q, want %q", store.Prefix, want)
	}
	for _, c := range []struct{ key, prefix string }{
		{store.Prefix + "/v2/Full-00000000-00000052-1761500000.gz", store.Prefix + "/v2/"},
		{store.Prefix + "/v2/Incr-00000053-00000071-1761500010.gz", store.Prefix + "/v2/"},
		{"prod/team-v1/v1/" + string(cp.UID) + "/v2/Full-00000000-00000052-1761500000.gz", "prod/team-v1/v1/"},
	} {
		if got := snapshotPrefix(c.key); got != c.prefix {
			t.Errorf("etcd-backup-restore v0.45.3 reads %s under %q, want %q (%s)", c.key, got, c.prefix, snapshotParser)
		}
	}

	injected := errors.New("injected: the API server did not answer")
	failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Namespace); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}))
	reconciler := &datastore.Reconciler{Client: failing, Reader: failing, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns.Name, Name: "v1"}}); !errors.Is(err, injected) {
		t.Fatalf("a pass whose Namespace read fails returned %v, want the read's error", err)
	}
}

func readyOn(t *testing.T, ns, cp string, generation int) {
	t.Helper()
	runStatefulSet(t, ns, cp, generation)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
}

func TestHeldClass(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "held"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("holding", credentialsNamespace))
	create(t, controlPlane(ns, cp, "holding"))
	writeGeneration(t, ns, cp, 1)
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
	writeGeneration(t, ns, cp, 2)
	etcd := waitEtcd(t, ns, cp, namesGeneration(2))
	if quota, recorded := quantity(etcd.Spec.Etcd.Quota), etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; quota != "2Gi" || recorded != "1" {
		t.Errorf("quota %s from class generation %s: the held class's edit reached the Etcd", quota, recorded)
	}
	runStatefulSet(t, ns, cp, 2)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound,
		"has quorum, 1 of 1 members ready; DatastoreClass holding is held: its credentials Secret "+credentialsNamespace+"/s3 is missing")
	reconciled(t, ns, cp)
	if after := reconcileNow(t, ns, cp); after != time.Minute {
		t.Errorf("a held class requeues after %s, want a minute: the class's Secret is outside the cache", after)
	}

	create(t, credentials(credentialsNamespace))
	settle(t, ns, cp)
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if quota := quantity(etcd.Spec.Etcd.Quota); quota != "3Gi" {
			return fmt.Errorf("quota %s: the class edit has not been applied since its Secret is back", quota)
		}
		return nil
	})
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); strings.Contains(c.Message, "is held") {
		t.Errorf("the class is still reported held: %s", c.Message)
	}
}

func TestSnapshotsFollowTheEtcdsStore(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "snapshotted"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("snapshotting", credentialsNamespace))
	create(t, controlPlane(ns, cp, "snapshotting"))
	writeGeneration(t, ns, cp, 1)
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
			if status := getControlPlane(t, ns, cp).Status; len(status.Datastore.EtcdServers) == 0 || status.Snapshots != location {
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
	writeGeneration(t, ns, "storeless", 1)
	waitEtcd(t, ns, "storeless", nil)
	testenv.Eventually(t, func() error {
		status := getControlPlane(t, ns, "storeless").Status
		switch {
		case len(status.Datastore.EtcdServers) == 0:
			return errors.New("no status.datastore yet")
		case status.Snapshots != (lodiav1alpha1.SnapshotLocation{}):
			return fmt.Errorf("a class without a store reports snapshots %+v", status.Snapshots)
		}
		return nil
	})
}

func TestBackupCopyFollowsItsEvents(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "copied"
	source := credentials(credentialsNamespace)
	create(t, source)
	createClass(t, fullClass("copying", credentialsNamespace))
	create(t, controlPlane(ns, cp, "copying"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	key := client.ObjectKey{Namespace: ns, Name: cp + "-etcd-backup"}

	first := getCopy(t, ns, cp)
	if !controllerutil.ContainsFinalizer(first, lodiav1alpha1.DatastoreFinalizer) {
		t.Fatalf("the copy holds finalizers %v, want %s", first.Finalizers, lodiav1alpha1.DatastoreFinalizer)
	}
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
	copied := &corev1.Secret{}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), key, copied); err != nil {
			return err
		}
		if copied.UID != first.UID || copied.DeletionTimestamp.IsZero() || string(copied.Data["secretAccessKey"]) != "rotated" {
			return fmt.Errorf("the copy has UID %s, deletionTimestamp %v and holds %q, want the deleted one, terminating and refreshed", copied.UID, copied.DeletionTimestamp, copied.Data["secretAccessKey"])
		}
		return nil
	})
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	consistently(t, func() error {
		if err := k8s.Get(t.Context(), key, copied); err != nil {
			return fmt.Errorf("the copy a person deleted went while its ControlPlane exists: %w", err)
		}
		return nil
	})

	released := client.MergeFrom(copied.DeepCopy())
	copied.Finalizers = []string{"lodia.io/test"}
	if err := k8s.Patch(t.Context(), copied, released); err != nil {
		t.Fatal(err)
	}
	source.Data["secretAccessKey"] = []byte("rotated again")
	if err := k8s.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := k8s.Get(t.Context(), key, copied); err != nil {
			return err
		}
		if copied.UID != first.UID || string(copied.Data["secretAccessKey"]) != "rotated again" || !slices.Equal(copied.Finalizers, []string{"lodia.io/test"}) {
			return fmt.Errorf("the copy has UID %s, holds %q and finalizers %v, want the terminating one refreshed without %s", copied.UID, copied.Data["secretAccessKey"], copied.Finalizers, lodiav1alpha1.DatastoreFinalizer)
		}
		return nil
	})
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
	writeGeneration(t, ns, cp, 1)
	const controlledBy = "successor-etcd-backup is controlled by ControlPlane successor with UID 11111111-2222-3333-4444-555555555555"
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "DatastoreClass succeeding cannot be applied yet: "+controlledBy)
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
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "; DatastoreClass succeeding is held: "+controlledBy)
	writeGeneration(t, ns, cp, 2)
	waitEtcd(t, ns, cp, namesGeneration(2))
	if again := getCopy(t, ns, cp); again.ResourceVersion != predecessors.ResourceVersion {
		t.Errorf("the predecessor's copy moved from resourceVersion %s to %s", predecessors.ResourceVersion, again.ResourceVersion)
	}
	runStatefulSet(t, ns, cp, 2)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "has quorum, 1 of 1 members ready; DatastoreClass succeeding is held: "+controlledBy)
	if err := k8s.Delete(t.Context(), predecessors); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
}

func TestOwnerlessCopyIsAdopted(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "adopter"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("adopting", credentialsNamespace))
	create(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: cp + "-etcd-backup", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp}}})
	create(t, controlPlane(ns, cp, "adopting"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	copied := getCopy(t, ns, cp)
	if owners := copied.OwnerReferences; len(owners) != 1 || owners[0].UID != getControlPlane(t, ns, cp).UID || !ptr.Deref(owners[0].Controller, false) {
		t.Errorf("the copy's owners are %+v, want the ControlPlane as its controller", owners)
	}
	if got := string(copied.Data["secretAccessKey"]); got != "spike-secret-key" {
		t.Errorf("the adopted copy holds secretAccessKey %q, want the class Secret's", got)
	}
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
	sts := &appsv1.StatefulSet{}
	err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, sts)
	switch {
	case apierrors.IsNotFound(err):
		labels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: cp + "-etcd"})
		create(t, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: cp + "-etcd", Namespace: ns, Labels: labels},
			Spec: appsv1.StatefulSetSpec{
				Replicas:    new(int32(1)),
				Selector:    &metav1.LabelSelector{MatchLabels: labels},
				ServiceName: cp + "-etcd-peer",
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: labels},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "etcd"}}, Volumes: certificateVolumes(cp, generation)},
				},
			},
		})
	case err != nil:
		t.Fatal(err)
	default:
		sts.Spec.Template.Spec.Volumes = certificateVolumes(cp, generation)
		if err := k8s.Update(t.Context(), sts); err != nil {
			t.Fatal(err)
		}
	}
	setStatefulSetStatus(t, ns, cp, nil)
}

func setStatefulSetStatus(t *testing.T, ns, cp string, mutate func(*appsv1.StatefulSetStatus)) {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, sts); err != nil {
		t.Fatal(err)
	}
	sts.Status = appsv1.StatefulSetStatus{ObservedGeneration: sts.Generation, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1, CurrentReplicas: 1, UpdatedReplicas: 1, CurrentRevision: "rev", UpdateRevision: "rev"}
	if mutate != nil {
		mutate(&sts.Status)
	}
	if err := k8s.Status().Update(t.Context(), sts); err != nil {
		t.Fatal(err)
	}
}

func setEtcdStatus(t *testing.T, ns, cp string, options ...druidtest.Option) {
	t.Helper()
	if err := druidtest.SetStatus(t.Context(), k8s, ns, cp, options...); err != nil {
		t.Fatal(err)
	}
}

func TestDatastoreReadyIsQuorum(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reported"
	class := newClass("reported", "Retain")
	createClass(t, class)
	create(t, controlPlane(ns, cp, "reported"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd reported-etcd, observedGeneration 0")
	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd reported-etcd has 0 of 1 members ready")
	if etcd := getEtcd(t, ns, cp); metav1.HasAnnotation(etcd.ObjectMeta, lodiav1alpha1.EtcdFormedAnnotation) {
		t.Errorf("an etcd that never had a ready member is annotated %v", etcd.Annotations)
	}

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
		EtcdServers:  []lodiav1alpha1.HostPort{{Host: "reported-etcd-client." + ns + ".svc", Port: 2379}},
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
		{"a generation not observed", []druidtest.Option{druidtest.Unobserved()}, nil, "absent"},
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

	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "Etcd reported-etcd has 0 of 1 members ready")
	setEtcdStatus(t, ns, cp)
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
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd reported-etcd")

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
	grantClass(t, ns, cp, "stale")
	writeGeneration(t, ns, cp, 1)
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
	pass := func(c client.WithWatch) error {
		_, err := (&datastore.Reconciler{Client: c, Reader: c, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}).Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}})
		return err
	}

	binding := refuseEtcds(t, ns)
	if err := k8s.Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		return gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &druidv1alpha1.Etcd{}))
	})
	if err := pass(stale); !apierrors.IsConflict(err) {
		t.Fatalf("a pass from a cache that still holds the deleted Etcd returned %v, want a conflict", err)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	recreated := waitEtcd(t, ns, cp, requestedAs("1/"+revision, true))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1 of Etcd stale-etcd")
	if err := pass(noControlPlaneWrite(t, stale)); !apierrors.IsInvalid(err) {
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
	writeGeneration(t, ns, cp, 1)
	predecessor := waitEtcd(t, ns, cp, nil)
	pause(t, ns, cp)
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
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				plane.Spec.Paused = new(false)
			}
			return nil
		},
	})
	stands := func(pass string) {
		t.Helper()
		etcd := &druidv1alpha1.Etcd{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(foreign), etcd); err != nil || etcd.UID != foreign.UID || !etcd.DeletionTimestamp.IsZero() {
			t.Errorf("%s deleted the Etcd standing under the name: %v, UID %s of %s, deletionTimestamp %v", pass, err, etcd.UID, foreign.UID, etcd.DeletionTimestamp)
		}
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}

	if _, err := (&datastore.Reconciler{Client: stale, Reader: stale, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}).Reconcile(t.Context(), request); !apierrors.IsConflict(err) {
		t.Errorf("a finalizing pass whose reads still return the deleted Etcd returned %v, want a conflict", err)
	}
	stands("a finalizing pass whose reads still return the deleted Etcd")

	name := cp + "-etcd-" + cp + "-etcd-0"
	create(t, claim(ns, name, nil))
	if _, err := (&datastore.Reconciler{Client: stale, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}).Reconcile(t.Context(), request); err != nil {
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
	writeGeneration(t, ns, cp, 1)
	etcd := waitEtcd(t, ns, cp, nil)
	name := cp + "-etcd-" + cp + "-etcd-0"
	create(t, claim(ns, name, druidv1alpha1.GetDefaultLabels(etcd.ObjectMeta)))
	settle(t, ns, cp)
	predecessor := getClaim(t, ns, name)
	if predecessor.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(getControlPlane(t, ns, cp).UID) {
		t.Fatalf("the StatefulSet's claim carries labels %v, want the ControlPlane's UID", predecessor.Labels)
	}
	pause(t, ns, cp)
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
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				plane.Spec.Paused = new(false)
			}
			return nil
		},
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
	if _, err := (&datastore.Reconciler{Client: stale, Reader: stale, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}).Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !apierrors.IsConflict(err) {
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
	writeGeneration(t, ns, cp, 1)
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

	runStatefulSet(t, ns, cp, 1)
	quorate := func(ready int32) {
		t.Helper()
		setEtcdStatus(t, ns, cp, druidtest.Members(3, ready), druidtest.Member(1, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"), druidtest.Member(2, druidv1alpha1.EtcdMemberStatusReady, "LeaseSucceeded"))
	}
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
		s.Replicas, s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.UpdatedReplicas = 3, 3, 3, 3, 3
	})
	quorate(0)
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "Etcd ha-etcd has 0 of 3 members ready")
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
	writeGeneration(t, ns, cp, 1)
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
	druid(1, 1, 1, "")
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

	highAvailability(lodiav1alpha1.HighAvailability{})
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
		{"etcd-druid starts the scale-in", 1, 3, 3, druidv1alpha1.ScaleOperationReasonScalingIn},
		{"it has removed the surplus members and their pods", 1, 1, 1, druidv1alpha1.ScaleOperationReasonScalingIn},
		{"its member list completes the scale-in", 1, 1, 1, ""},
	} {
		t.Run("off: "+step.name, func(t *testing.T) {
			druid(step.members, step.ready, step.pods, step.scaling)
			settle(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
			if etcd := getEtcd(t, ns, cp); etcd.Spec.Replicas != 1 {
				t.Errorf("the Etcd asks for %d members, want 1", etcd.Spec.Replicas)
			}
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
	writeGeneration(t, ns, cp, 1)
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
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, nil)
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")

	t.Run("the lone member restarting on the current spec holds it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
			s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.CurrentRevision = 0, 0, 0, "old"
		})
		setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"})
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a held highAvailability lets a certificate generation through", func(t *testing.T) {
		writeGeneration(t, ns, cp, 2)
		waitEtcd(t, ns, cp, namesGeneration(2))
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("an Etcd etcd-druid has not observed holds it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, nil)
		expectMembers(t, ns, cp, 1, false)
	})
	t.Run("a StatefulSet its controller has not observed holds it", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.ObservedGeneration-- })
		setEtcdStatus(t, ns, cp)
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
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, nil)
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
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, nil)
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

func TestAHeldScaleOutResumesOnceTheStatefulSetSettles(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "resumes"
	createClass(t, newClass("resumes", "Retain"))
	create(t, controlPlane(ns, cp, "resumes"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, nil)
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) {
		s.ReadyReplicas, s.AvailableReplicas, s.CurrentReplicas, s.CurrentRevision = 0, 0, 0, "old"
	})
	setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"})
	expectMembers(t, ns, cp, 1, false)

	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, operatorAt(k8s, revision), ns, cp)
	waitEtcd(t, ns, cp, func(etcd *druidv1alpha1.Etcd) error {
		if etcd.Spec.Replicas != 3 {
			return fmt.Errorf("the Etcd asks for %d members after the StatefulSet settled", etcd.Spec.Replicas)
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
	writeGeneration(t, ns, "dev", 1)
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
			writeGeneration(t, ns, row.cp, 1)
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonVolumesExist, row.message)
			if after := reconcileNow(t, ns, row.cp); after != time.Minute {
				t.Errorf("a foreign Etcd requeues after %s, want a minute: nothing reports its deletion", after)
			}
			settle(t, ns, row.cp)
			if datastore := getControlPlane(t, ns, row.cp).Status.Datastore; len(datastore.EtcdServers) > 0 {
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
	writeGeneration(t, ns, "grown", 1)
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
	writeGeneration(t, ns, cp, 1)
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

	binding := refuseEtcds(t, ns)
	edit("11Gi")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"has quorum, 1 of 1 members ready; the API server refuses Etcd quota-etcd on certificate generation 1 with the fields of DatastoreClass quota generation 3; the reason is in Lodia's log; DatastoreClass quota's quota 11Gi is capped at 10Gi: it needs 22Gi of volume and Etcd quota-etcd's is 20Gi")
	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}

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
	writeGeneration(t, ns, cp, 1)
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
	second := claim(ns, "regrow-etcd-regrow-etcd-1", labels)
	second.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("9Gi")
	create(t, second)
	third := claim(ns, "regrow-etcd-regrow-etcd-2", labels)
	third.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("11Gi")
	create(t, third)
	recreated("4608Mi", "9Gi", "DatastoreClass regrow's quota 12Gi is capped at 4608Mi: it needs 24Gi of volume and Etcd regrow-etcd's is 9Gi")

	odd := claim(ns, "regrow-etcd-regrow-etcd-3", labels)
	odd.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8589934593")
	create(t, odd)
	recreated("4294967296", "8589934593", "DatastoreClass regrow's quota 12Gi is capped at 4294967296: it needs 24Gi of volume and Etcd regrow-etcd's is 8589934593")
}

func TestTerminatingClaimIsSkipped(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "restart"
	createClass(t, newClass("restart", "Retain"))
	create(t, controlPlane(ns, cp, "restart"))
	writeGeneration(t, ns, cp, 1)
	previous := waitEtcd(t, ns, cp, nil)
	labels := druidv1alpha1.GetDefaultLabels(previous.ObjectMeta)
	labels[lodiav1alpha1.ControlPlaneUIDLabel] = string(getControlPlane(t, ns, cp).UID)
	terminating := claim(ns, "restart-etcd-restart-etcd-0", labels)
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
		if got, size := quantity(again.Spec.Etcd.Quota), quantity(again.Spec.StorageCapacity); got != "4Gi" || size != "8Gi" {
			return fmt.Errorf("the Etcd created again beside a terminating 2Gi claim has quota %s and storageCapacity %s, want the class's 4Gi and 8Gi", got, size)
		}
		return nil
	})
	if pvc := getClaim(t, ns, terminating.Name); pvc.DeletionTimestamp.IsZero() {
		t.Errorf("claim %s is not being deleted", pvc.Name)
	}
}

func TestTerminatingClaimBesideALiveOne(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "beside"
	createClass(t, newClass("beside", "Retain"))
	create(t, controlPlane(ns, cp, "beside"))
	writeGeneration(t, ns, cp, 1)
	previous := waitEtcd(t, ns, cp, nil)
	labels := druidv1alpha1.GetDefaultLabels(previous.ObjectMeta)
	labels[lodiav1alpha1.ControlPlaneUIDLabel] = string(getControlPlane(t, ns, cp).UID)
	terminating := claim(ns, "beside-etcd-beside-etcd-0", labels)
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
	live := claim(ns, "beside-etcd-beside-etcd-1", labels)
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
	writeGeneration(t, ns, "dev", 1)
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

func reconcileNow(t *testing.T, ns, name string) time.Duration {
	t.Helper()
	for range 10 {
		result, err := (&datastore.Reconciler{Client: k8s, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches(), Store: managerStore}).Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
		if err != nil {
			t.Fatal(err)
		}
		if result.RequeueAfter != time.Second {
			return result.RequeueAfter
		}
	}
	t.Fatal("ten passes in a row met another write")
	return 0
}

func TestClassSurvivesTheEtcd(t *testing.T) {
	ns := namespace(t)
	first := newClass("survivor-first", "Retain")
	first.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	first.Spec.Storage.Size = resource.MustParse("9Gi")
	createClass(t, first)
	create(t, controlPlane(ns, "dev", ""))
	writeGeneration(t, ns, "dev", 1)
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
	if after := reconcileNow(t, ns, "dev"); after != time.Minute {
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
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
	create(t, claim(ns, "kept-etcd-kept-etcd-0", nil))
	settle(t, ns, cp)
	before := getEtcd(t, ns, cp)

	if err := k8s.Delete(t.Context(), newClass("vanishing", "")); err != nil {
		t.Fatal(err)
	}
	settle(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")

	writeGeneration(t, ns, cp, 2)
	after := waitEtcd(t, ns, cp, namesGeneration(2))
	if got, want := withoutTLS(after), withoutTLS(before); !reflect.DeepEqual(got, want) {
		t.Errorf("the Etcd's fields from the gone class moved:\n got %+v\nwant %+v", got, want)
	}
	for _, key := range []string{lodiav1alpha1.DatastoreClassAnnotation, lodiav1alpha1.DatastoreClassUIDAnnotation, lodiav1alpha1.DatastoreClassGenerationAnnotation} {
		if after.Annotations[key] != before.Annotations[key] {
			t.Errorf("annotation %s moved from %q to %q", key, before.Annotations[key], after.Annotations[key])
		}
	}
	runStatefulSet(t, ns, cp, 2)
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
	ns := namespace(t)
	createClass(t, newClass("unlabelled", "Delete"))
	create(t, controlPlane(ns, "dev", "unlabelled"))
	writeGeneration(t, ns, "dev", 1)
	waitEtcd(t, ns, "dev", nil)
	refuseEtcds(t, ns)
	reconciler := &datastore.Reconciler{Client: k8s, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "dev"}}); !apistatus.Refused(err) {
		t.Fatalf("a pass returned %v, want the refusal: a pass whose apply is not refused labels the claim", err)
	}
	waitCondition(t, ns, "dev", metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "; the API server refuses Etcd dev-etcd")

	create(t, claim(ns, "dev-etcd-dev-etcd-0", druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: "dev-etcd"})))
	if pvc := getClaim(t, ns, "dev-etcd-dev-etcd-0"); pvc.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != "" {
		t.Fatalf("a pass labelled the claim before the deletion: %v", pvc.Labels)
	}
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "dev")); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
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
			writeGeneration(t, ns, "dev", 1)
			etcd := waitEtcd(t, ns, "dev", nil)
			cp := getControlPlane(t, ns, "dev")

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
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": druidNamespace}},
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
	create(t, controlPlane(ns, "backed", "isolating"))
	create(t, controlPlane(ns, "plain", "isolating-plain"))
	for name, class := range map[string]string{"backed-ha": "isolating", "plain-ha": "isolating-plain"} {
		ha := controlPlane(ns, name, class)
		ha.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
		create(t, ha)
	}
	waitCondition(t, ns, "plain", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, "waiting for a complete generation")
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
			writeGeneration(t, ns, row.cp, 1)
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
		}, "another owner keeps NetworkPolicy succeeded-etcd by ControlPlane succeeded (UID 11111111-2222-3333-4444-555555555555)"},
		{"another controller, unlabelled", "fenced", "fenced-etcd", nil, fence,
			"another owner keeps NetworkPolicy fenced-etcd by Fence edge (UID 66666666-7777-8888-9999-000000000000)"},
		{"another controller's, of the compaction Job", "fenced-job", "fenced-job-etcd-compaction", nil, fence,
			"another owner keeps NetworkPolicy fenced-job-etcd-compaction by Fence edge (UID 66666666-7777-8888-9999-000000000000)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ns := namespace(t)
			foreign := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{
				Name: row.policy, Namespace: ns, Labels: row.labels, OwnerReferences: []metav1.OwnerReference{row.owner},
			}}
			create(t, foreign)
			create(t, controlPlane(ns, row.cp, "policed"))
			writeGeneration(t, ns, row.cp, 1)
			waitEtcd(t, ns, row.cp, namesGeneration(1))
			waitCondition(t, ns, row.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1")
			runStatefulSet(t, ns, row.cp, 1)
			setEtcdStatus(t, ns, row.cp)
			reconciled(t, ns, row.cp)
			waitCondition(t, ns, row.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, row.message)
			if after := reconcileNow(t, ns, row.cp); after != time.Minute {
				t.Errorf("a NetworkPolicy another owner keeps requeues after %s, want a minute: an unlabelled one is outside the cache", after)
			}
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
	writeGeneration(t, ns, "adopter", 1)
	cp := getControlPlane(t, ns, "adopter")
	policy := waitPolicy(t, ns, "adopter", func(p *networkingv1.NetworkPolicy) error {
		if !metav1.IsControlledBy(p, cp) {
			return fmt.Errorf("the NetworkPolicy is controlled by %v", metav1.GetControllerOf(p))
		}
		return nil
	})
	sameSpec(t, policy.Spec, policySpec("adopter", false))
}

func TestNetworkPolicyRefused(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "walled"
	createClass(t, newClass("walling", "Retain"))
	binding := refusePolicy(t, ns, cp+"-etcd")
	create(t, controlPlane(ns, cp, "walling"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	waitCondition(t, ns, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, "etcd-druid has not observed generation 1")
	runStatefulSet(t, ns, cp, 1)
	setEtcdStatus(t, ns, cp)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members ready; the API server refuses NetworkPolicy walled-etcd; the reason is in Lodia's log")
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: cp + "-etcd"}, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
		t.Fatalf("want no NetworkPolicy while the API server refuses it, got %v", err)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	waitPolicy(t, ns, cp, nil)
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum, 1 of 1 members ready")
}

func TestAFailedNetworkPolicyCallLeavesTheStatus(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "flaky"
	createClass(t, newClass("flaking", "Retain"))
	create(t, controlPlane(ns, cp, "flaking"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	waitPolicy(t, ns, cp, nil)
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
				if p, ok := obj.(*networkingv1ac.NetworkPolicyApplyConfiguration); ok && *p.GetName() == policy {
					return context.DeadlineExceeded
				}
				return c.Apply(ctx, obj, opts...)
			}}, context.DeadlineExceeded},
		} {
			t.Run(policy+", "+row.name, func(t *testing.T) {
				failing := noControlPlaneWrite(t, interceptor.NewClient(k8s, row.funcs))
				reconciler := &datastore.Reconciler{Client: failing, Reader: failing, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
				if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !errors.Is(err, row.err) {
					t.Fatalf("the pass returned %v, want %v", err, row.err)
				}
			})
		}
	}
}

// A refused NetworkPolicy keeps DatastoreReady at the generation it describes through an edit.
func TestARefusedPolicyKeepsTheGenerationThroughAnEdit(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		cp, policy string
		store      bool
	}{{"walled-edit", "etcd", false}, {"walled-compaction", "etcd-compaction", false}, {"walled-stored", "etcd-compaction", true}} {
		t.Run(row.cp, func(t *testing.T) {
			ns, cp, policy, class := namespace(t), row.cp, row.policy, "walling-"+strings.TrimPrefix(row.cp, "walled-")
			if row.store {
				credentialsNamespace := namespace(t)
				create(t, credentials(credentialsNamespace))
				createClass(t, fullClass(class, credentialsNamespace))
			} else {
				createClass(t, newClass(class, "Retain"))
			}
			refusePolicy(t, ns, cp+"-"+policy)
			create(t, controlPlane(ns, cp, class))
			writeGeneration(t, ns, cp, 1)
			waitEtcd(t, ns, cp, namesGeneration(1))
			runStatefulSet(t, ns, cp, 1)
			setEtcdStatus(t, ns, cp)
			waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "has quorum, 1 of 1 members ready; the API server refuses NetworkPolicy "+cp+"-"+policy+"; the reason is in Lodia's log")
			taken := getControlPlane(t, ns, cp)
			edited := taken.DeepCopy()
			edited.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
			if err := k8s.Patch(t.Context(), edited, client.MergeFrom(taken)); err != nil {
				t.Fatal(err)
			}
			reconciler := &datastore.Reconciler{Client: k8s, Reader: k8s, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Latches: datastore.NewLatches()}
			testenv.Eventually(t, func() error {
				if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !apistatus.Refused(err) {
					return fmt.Errorf("a pass whose NetworkPolicy %s-%s is refused returned %w, want the refusal, which the log then holds", cp, policy, err)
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

func TestAHeldClassKeepsItsNoteBeforeARefusedJobPolicy(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "held-walled"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("holding-walled", credentialsNamespace))
	create(t, controlPlane(ns, cp, "holding-walled"))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	refusePolicy(t, ns, cp+"-etcd-compaction")
	editClass(t, "holding-walled", func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("3Gi"))
	})
	grantClass(t, ns, cp, "holding-walled")
	waitCondition(t, ns, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused,
		"has quorum, 1 of 1 members ready; DatastoreClass holding-walled is held: its credentials Secret "+credentialsNamespace+"/s3 is missing; the API server refuses NetworkPolicy held-walled-etcd-compaction; the reason is in Lodia's log")
}
