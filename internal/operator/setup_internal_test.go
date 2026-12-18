// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"
	"crypto/x509"
	"net/netip"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/secretcache"
)

func TestHealthRunsOnTheFilesValues(t *testing.T) {
	cfg := DefaultConfig().Health
	cfg.Period = metav1.Duration{Duration: 7 * time.Second}
	cfg.FailureThreshold = 4
	got := newHealth(nil, nil, nil, cfg)
	if got.Period != 7*time.Second {
		t.Errorf("Period = %s, want 7s", got.Period)
	}
	if got.FailureThreshold != 4 {
		t.Errorf("FailureThreshold = %d, want 4", got.FailureThreshold)
	}
}

func TestHealthNodesRunOnTheFilesValues(t *testing.T) {
	cfg := DefaultConfig().Health
	cfg.Period = metav1.Duration{Duration: 7 * time.Second}
	cfg.SilentAfter = metav1.Duration{Duration: 25 * time.Second}
	cfg.NodeLeaseFailureFraction = 750
	cfg.MaxNodes = 120
	got := newNodes(nil, nil, nil, cfg)
	if got.Period != 7*time.Second {
		t.Errorf("Period = %s, want 7s", got.Period)
	}
	if got.SilentAfter != 25*time.Second {
		t.Errorf("SilentAfter = %s, want 25s", got.SilentAfter)
	}
	if got.NodeLeaseFailureFraction != 750 {
		t.Errorf("NodeLeaseFailureFraction = %d, want 750", got.NodeLeaseFailureFraction)
	}
	if got.MaxNodes != 120 {
		t.Errorf("MaxNodes = %d, want 120", got.MaxNodes)
	}
	if want := newHealth(nil, nil, nil, cfg).Timeout; got.Timeout != want {
		t.Errorf("Timeout = %s, want Health's %s", got.Timeout, want)
	}
}

func TestLifecycleRunsOnTheFilesValues(t *testing.T) {
	if got := newLifecycle(nil, nil, DefaultConfig(), 15*time.Second, "v1.0.0+0"); got.Settling != 45*time.Second || got.MaxConcurrentRollouts != 5 {
		t.Errorf("at the defaults Settling = %s and MaxConcurrentRollouts = %d, want 45s and 5", got.Settling, got.MaxConcurrentRollouts)
	}
	cfg := DefaultConfig()
	cfg.Health.Period = metav1.Duration{Duration: 7 * time.Second}
	cfg.Health.FailureThreshold = 4
	cfg.Fleet.MaxConcurrentRollouts = 2
	cfg.Fleet.MaxConcurrentRehearsals = 0
	got := newLifecycle(nil, nil, cfg, 15*time.Second, "v1.0.0+0")
	if want := 4*(7*time.Second+newHealth(nil, nil, nil, cfg.Health).Timeout) + 15*time.Second; got.Settling != want {
		t.Errorf("Settling = %s, want %s", got.Settling, want)
	}
	if got.MaxConcurrentRollouts != 2 || got.MaxConcurrentRehearsals != 0 || got.Revision != "v1.0.0+0" {
		t.Errorf("MaxConcurrentRollouts = %d, MaxConcurrentRehearsals = %d and Revision = %q, want 2, 0 and v1.0.0+0", got.MaxConcurrentRollouts, got.MaxConcurrentRehearsals, got.Revision)
	}
	if got := newLifecycle(nil, nil, DefaultConfig(), 15*time.Second, "v1.0.0+0"); got.MaxConcurrentRehearsals != 5 {
		t.Errorf("at the defaults MaxConcurrentRehearsals = %d, want 5", got.MaxConcurrentRehearsals)
	}
}

func TestEtcdDruidsStatusSyncReachesTheDatastoreAndLifecycle(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", TunnelImage: "tunnel", EtcdDruidVersion: "v0.39.2", EtcdDruidNamespace: "druid", EtcdDruidStatusSync: 7 * time.Second, OperatorNamespace: "lodia"}
	c := newControllers(managerOf{cache: cacheOf{secrets: secretsOf{}}, reader: &liveSecrets{secrets: secretsOf{}}}, in, "v1.0.0+0")
	for name, druid := range map[string]*etcddruid.Engine{"the datastore controller": c.datastore.Druid, "the backup reconciler": c.backup.Druid, "the etcd sampler": c.sampler.Druid} {
		if druid.StatusSync != 7*time.Second {
			t.Errorf("%s polls etcd-druid's status every %s, want the flag's 7s", name, druid.StatusSync)
		}
	}
	if want := newLifecycle(nil, nil, in.Config, 7*time.Second, "v1.0.0+0").Settling; c.lifecycle.Settling != want || want != 37*time.Second {
		t.Errorf("Lifecycle settles for %s, want %s, 37s at the defaults and a sync of 7s", c.lifecycle.Settling, want)
	}
}

func TestTheDatastoreControllerAndTheBackupReconcilerShareOneBoundOfStoreCalls(t *testing.T) {
	c := newControllers(managerOf{cache: cacheOf{secrets: secretsOf{}}, reader: &liveSecrets{secrets: secretsOf{}}}, Inputs{Config: DefaultConfig()}, "v1.0.0+0")
	store, ok := c.datastore.Store.(*objectstore.Store)
	if !ok || c.backup.Store != c.datastore.Store {
		t.Fatalf("the Datastore controller calls %T %p and the backup reconciler %T %p, want one *objectstore.Store", c.datastore.Store, c.datastore.Store, c.backup.Store, c.backup.Store)
	}
	if slots := reflect.ValueOf(store).Elem().FieldByName("slots").Cap(); slots != 3 {
		t.Errorf("the store takes %d calls at once, want 3", slots)
	}
}

func TestTheRehearsalRunsOnTheFilesLimit(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), SignerImage: "signer", OperatorNamespace: "lodia"}
	if got := newRehearsal(nil, nil, nil, nil, in); got.MaxConcurrent != 5 || got.SignerImage != "signer" || got.OperatorNamespace != "lodia" {
		t.Errorf("at the defaults the rehearsal runs %d copies with %q in %q, want 5 with signer in lodia", got.MaxConcurrent, got.SignerImage, got.OperatorNamespace)
	}
	for _, limit := range []int{0, 2} {
		in.Config.Fleet.MaxConcurrentRehearsals = limit
		if got := newRehearsal(nil, nil, nil, nil, in).MaxConcurrent; got != limit {
			t.Errorf("with fleet.maxConcurrentRehearsals %d the rehearsal runs %d copies", limit, got)
		}
	}
}

func TestBothReconcilersRehearseRestoresOnTheFilesLimitWithTheOperatorsImage(t *testing.T) {
	for _, limit := range []int{0, 2} {
		in := Inputs{Config: DefaultConfig(), OperatorImage: "ghcr.io/lodia-io/lodia:test"}
		in.Config.Fleet.MaxConcurrentRestoreRehearsals = limit
		c := newControllers(managerOf{cache: cacheOf{secrets: secretsOf{}}, reader: &liveSecrets{secrets: secretsOf{}}}, in, "v1.0.0+0")
		if got := c.backup; got.Places.Max != limit || got.OperatorImage != in.OperatorImage || got.Sample == nil {
			t.Errorf("with fleet.maxConcurrentRestoreRehearsals %d the backup reconciler has %d places, the image %q and a sample %t", limit, got.Places.Max, got.OperatorImage, got.Sample != nil)
		}
		if got := c.datastore; got.Places != c.backup.Places || got.OperatorImage != in.OperatorImage || got.Sample == nil {
			t.Errorf("the Datastore controller has the places %p, the image %q and a sample %t, want the backup reconciler's places %p and image", got.Places, got.OperatorImage, got.Sample != nil, c.backup.Places)
		}
	}
}

func TestTheNetworkSectionAndTheDefaultResourcesReachEveryRender(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), SignerImage: "signer", OperatorNamespace: "lodia"}
	in.Config.Network.DNSPorts = []int32{5353}
	in.Config.Network.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}
	in.Config.Network.APIServerEgress = []networkingv1.NetworkPolicyEgressRule{{Ports: []networkingv1.NetworkPolicyPort{{Port: new(intstr.FromInt32(8443))}}}}
	in.Config.Network.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{Ports: []networkingv1.NetworkPolicyPort{{Port: new(intstr.FromInt32(7070))}}}}
	in.Config.Network.ManagementAPIPorts = []int32{8443}
	in.Config.Defaults.Resources = map[string]lodiav1alpha1.Resources{"etcd": {Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("3Gi")}}}
	c := newControllers(managerOf{cache: cacheOf{secrets: secretsOf{}}, reader: &liveSecrets{secrets: secretsOf{}}}, in, "v1.0.0+0")
	for name, got := range map[string]egress.Network{"Workloads": c.workloads.Network, "the Datastore controller": c.datastore.Network, "the rehearsal": c.rehearsal.Network} {
		if !reflect.DeepEqual(got, in.Config.Network) {
			t.Errorf("%s renders with the network section %+v, want the file's %+v", name, got, in.Config.Network)
		}
	}
	for name, got := range map[string]map[string]lodiav1alpha1.Resources{"Workloads": c.workloads.Resources, "the Datastore controller": c.datastore.Resources, "the rehearsal": c.rehearsal.Resources} {
		if !reflect.DeepEqual(got, in.Config.Defaults.Resources) {
			t.Errorf("%s renders with the default resources %+v, want the file's %+v", name, got, in.Config.Defaults.Resources)
		}
	}
	if c.rehearsal.Druid == nil || c.rehearsal.Druid != c.datastore.Druid {
		t.Errorf("the rehearsal reads the Etcd through %p and the Datastore controller renders it through %p, want one engine", c.rehearsal.Druid, c.datastore.Druid)
	}
}

func TestTheMetricsRunOnTheFilesLimitAndTheRevisionLifecycleGrants(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", TunnelImage: "tunnel", EtcdDruidVersion: "v0.39.2", EtcdDruidNamespace: "druid", EtcdDruidStatusSync: 15 * time.Second, OperatorNamespace: "lodia"}
	in.Config.Fleet.MaxConcurrentRollouts = 2
	revision, err := in.Revision()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Metrics(nil, nil, in, &Sources{Health: newHealth(nil, nil, nil, in.Config.Health), Nodes: newNodes(nil, nil, nil, in.Config.Health)})
	if err != nil {
		t.Fatal(err)
	}
	if got.EtcdSample == nil {
		t.Error("the metrics serve no sample of the etcd sampler")
	}
	if want := newLifecycle(nil, nil, in.Config, 15*time.Second, revision); got.Revision != want.Revision || got.MaxConcurrentRollouts != want.MaxConcurrentRollouts {
		t.Errorf("the metrics run on revision %q and limit %d, want Lifecycle's %q and %d", got.Revision, got.MaxConcurrentRollouts, want.Revision, want.MaxConcurrentRollouts)
	}
	if got.MaxConcurrentRollouts != 2 {
		t.Errorf("MaxConcurrentRollouts = %d, want the file's 2", got.MaxConcurrentRollouts)
	}
}

func TestTheMetricsServeTheNodeLeaseFailureFractionOfTheSourcesHealthNodes(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0"}
	in.Config.Health.NodeLeaseFailureFraction = 750
	sources := &Sources{Health: newHealth(nil, nil, nil, in.Config.Health), Nodes: newNodes(nil, nil, nil, in.Config.Health)}
	got, err := Metrics(nil, nil, in, sources)
	if err != nil {
		t.Fatal(err)
	}
	if got.NodeLeaseFailureFraction != sources.Nodes.NodeLeaseFailureFraction || got.NodeLeaseFailureFraction != 750 {
		t.Errorf("the metrics serve a hold fraction of %d thousandths, want health-nodes' %d and the file's 750", got.NodeLeaseFailureFraction, sources.Nodes.NodeLeaseFailureFraction)
	}
}

func TestTheMetricsServeTheCounterAndHistogramOfTheSources(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0"}
	sources := &Sources{Health: newHealth(nil, nil, nil, in.Config.Health), Nodes: newNodes(nil, nil, nil, in.Config.Health)}
	got, err := Metrics(nil, nil, in, sources)
	if err != nil {
		t.Fatal(err)
	}
	if got.ProbeFailures == nil || got.ProbeFailures != sources.Health.ProbeFailures {
		t.Error("the metrics serve another counter than the one Health's probes count into")
	}
	if got.SampleLag == nil || got.SampleLag != sources.Nodes.SampleLag {
		t.Error("the metrics serve another histogram than the one health-nodes observes")
	}
}

type managerOf struct {
	ctrl.Manager
	cache  cache.Cache
	reader client.Reader
}

func (m managerOf) GetCache() cache.Cache       { return m.cache }
func (m managerOf) GetAPIReader() client.Reader { return m.reader }
func (m managerOf) GetClient() client.Client    { return nil }

type secretsOf map[client.ObjectKey]*corev1.Secret

type cacheOf struct {
	cache.Cache
	secrets secretsOf
}

func (c cacheOf) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	secret, ok := c.secrets[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
	}
	held := obj.(*metav1.PartialObjectMetadata)
	held.UID, held.ResourceVersion = secret.UID, secret.ResourceVersion
	return nil
}

func (c cacheOf) GetInformer(context.Context, client.Object, ...cache.InformerGetOption) (cache.Informer, error) {
	return informerOf{}, nil
}

type informerOf struct{ cache.Informer }

func (informerOf) AddEventHandler(toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	return nil, nil
}

type liveSecrets struct {
	secrets secretsOf
	reads   atomic.Int32
}

func (l *liveSecrets) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	l.reads.Add(1)
	secret, ok := l.secrets[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
	}
	secret.DeepCopyInto(obj.(*corev1.Secret))
	return nil
}

func (l *liveSecrets) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return nil
}

func TestTheSamplerTellsTheDatastoreThroughOneStoreAndReadsTheRecordFromTheAPIServer(t *testing.T) {
	reader := &liveSecrets{}
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", TunnelImage: "tunnel", EtcdDruidVersion: "v0.39.2", EtcdDruidNamespace: "druid", EtcdDruidStatusSync: 15 * time.Second, OperatorNamespace: "lodia"}
	c := newControllers(managerOf{cache: cacheOf{}, reader: reader}, in, "v1.0.0+0")
	if c.sampler.Latches == nil || c.sampler.Latches != c.datastore.Latches {
		t.Errorf("the sampler tells %p and the Datastore controller takes from %p, want one store", c.sampler.Latches, c.datastore.Latches)
	}
	if c.sampler.Reader != client.Reader(reader) {
		t.Errorf("the sampler reads the record through %T, want the manager's API reader", c.sampler.Reader)
	}
}

func TestEveryReconcilerThatReadsTheAccessSecretsReadsThemThroughTheOneReader(t *testing.T) {
	ca, err := certs.NewCA("etcd", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "client", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := certs.CertPEM(leaf.Cert)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	secrets := secretsOf{}
	for name, data := range map[string]map[string][]byte{
		"dev-etcd-client": {corev1.TLSCertKey: certPEM, corev1.TLSPrivateKeyKey: keyPEM},
		"dev-etcd-ca":     {lodiav1alpha1.CACertKey: caPEM},
	} {
		key := client.ObjectKey{Namespace: "team-a", Name: name}
		secrets[key] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: name, UID: types.UID("uid-" + name), ResourceVersion: "1"}, Data: data}
	}
	live := &liveSecrets{secrets: secrets}
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", TunnelImage: "tunnel", EtcdDruidVersion: "v0.39.2", EtcdDruidNamespace: "druid", EtcdDruidStatusSync: 15 * time.Second, OperatorNamespace: "lodia"}
	c := newControllers(managerOf{cache: cacheOf{secrets: secrets}, reader: live}, in, "v1.0.0+0")

	if _, ok := c.health.Secrets.(*secretcache.Reader); !ok {
		t.Errorf("health reads Secrets through %T, want a *secretcache.Reader", c.health.Secrets)
	}
	for name, got := range map[string]client.Reader{"tenant": c.tenant.Secrets, "health-nodes": c.nodes.Secrets, "workloads": c.workloads.Secrets, "rehearsal": c.rehearsal.Secrets, "componentcredential": c.credentials.Secrets} {
		if got != c.health.Secrets {
			t.Errorf("%s reads Secrets through %T, want health's", name, got)
		}
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	etcd.Spec.Etcd.ClientUrlTLS = &druidv1alpha1.TLSConfig{
		TLSCASecretRef:     druidv1alpha1.SecretReference{SecretReference: corev1.SecretReference{Name: "dev-etcd-ca"}},
		ClientTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-client"},
	}
	store, err := c.datastore.Druid.Get(t.Context(), fake.NewClientBuilder().WithScheme(Scheme()).WithObjects(etcd).Build(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	for name, dial := range map[string]func(context.Context, *etcddruid.Store) (*clientv3.Client, error){
		"the datastore controller": c.datastore.EtcdClient, "the backup reconciler": c.backup.EtcdClient, "the etcd sampler": c.sampler.EtcdClient,
	} {
		dialled, err := dial(t.Context(), store)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_ = dialled.Close()
	}
	if got := live.reads.Load(); got != 2 {
		t.Errorf("3 dials of the etcd sent %d reads of a Secret, want the 2 of the first, which the others did not repeat", got)
	}
	for key := range secrets {
		if err := c.health.Secrets.Get(t.Context(), key, &corev1.Secret{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := live.reads.Load(); got != 2 {
		t.Errorf("health's reader sent %d reads of the Secrets the dials had read, want none: the dials read through another reader", got-2)
	}
}
