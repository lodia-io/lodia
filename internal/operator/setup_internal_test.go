// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"
	"crypto/x509"
	"errors"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/go-logr/logr"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/secretcache"
)

func TestHealthRunsOnTheFilesValues(t *testing.T) {
	cfg := DefaultConfig().Health
	cfg.Period = metav1.Duration{Duration: 7 * time.Second}
	cfg.FailureThreshold = 4
	got := newHealth(nil, cfg)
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
	got := newNodes(nil, cfg)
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
	if want := newHealth(nil, cfg).Timeout; got.Timeout != want {
		t.Errorf("Timeout = %s, want Health's %s", got.Timeout, want)
	}
}

func TestTheDecisionRunsOnTheFilesValues(t *testing.T) {
	if got := newDecider(DefaultConfig(), "v1.0.0+0"); got.Settling != 30*time.Second || got.MaxConcurrentRollouts != 5 {
		t.Errorf("at the defaults Settling = %s and MaxConcurrentRollouts = %d, want 30s and 5", got.Settling, got.MaxConcurrentRollouts)
	}
	cfg := DefaultConfig()
	cfg.Health.Period = metav1.Duration{Duration: 7 * time.Second}
	cfg.Health.FailureThreshold = 4
	cfg.Fleet.MaxConcurrentRollouts = 2
	cfg.Fleet.MaxConcurrentRehearsals = 0
	got := newDecider(cfg, "v1.0.0+0")
	if want := 4 * (7*time.Second + newHealth(nil, cfg.Health).Timeout); got.Settling != want {
		t.Errorf("Settling = %s, want %s", got.Settling, want)
	}
	if got.MaxConcurrentRollouts != 2 || got.MaxConcurrentRehearsals != 0 || got.Revision != "v1.0.0+0" {
		t.Errorf("MaxConcurrentRollouts = %d, MaxConcurrentRehearsals = %d and Revision = %q, want 2, 0 and v1.0.0+0", got.MaxConcurrentRollouts, got.MaxConcurrentRehearsals, got.Revision)
	}
	if got := newDecider(DefaultConfig(), "v1.0.0+0"); got.MaxConcurrentRehearsals != 5 {
		t.Errorf("at the defaults MaxConcurrentRehearsals = %d, want 5", got.MaxConcurrentRehearsals)
	}
}

func TestACALivesThirtyYearsAndALeafOne(t *testing.T) {
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	if got := c.controlPlane.PKI.CALifetime; got != 30*365*24*time.Hour {
		t.Errorf("a CA lives %s, want 30 years of 365 days", got)
	}
	if got := c.controlPlane.PKI.LeafLifetime; got != 365*24*time.Hour {
		t.Errorf("a leaf lives %s, want 365 days", got)
	}
}

func TestTheBuilderPollsARequestOfEtcdDruids(t *testing.T) {
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	if got := c.controlPlane.Datastore.Druid.Poll; got != 15*time.Second {
		t.Errorf("a request that waits for etcd-druid's Deployment is looked at again every %s, want 15s", got)
	}
}

func TestTenantLooksInsideEachTenantOnceAMinute(t *testing.T) {
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	if got := c.tenant.ApplyPeriod; got != time.Minute {
		t.Errorf("Tenant looks inside a tenant every %s, want 1m", got)
	}
}

func TestEveryControllerGivesAChangeOfTheClientCABundleFiveMinutesToReachEveryAPIServer(t *testing.T) {
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	for name, got := range map[string]time.Duration{"the builder": c.controlPlane.PKI.SignerPropagation, "Tenant": c.tenant.SignerPropagation, "KubeconfigRequest": c.requests.SignerPropagation} {
		if got != 5*time.Minute {
			t.Errorf("%s waits %s after a change of the client CA bundle, want 5m", name, got)
		}
	}
}

func TestTheCallsToAStoreTheLooksIntoAnEtcdAndTheRewritesAreBounded(t *testing.T) {
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	store, ok := c.controlPlane.Datastore.Store.(*objectstore.Store)
	if !ok || c.backup.Store != c.controlPlane.Datastore.Store {
		t.Fatalf("the builder calls %T %p and the backup reconciler %T %p, want one *objectstore.Store", c.controlPlane.Datastore.Store, c.controlPlane.Datastore.Store, c.backup.Store, c.backup.Store)
	}
	if slots := reflect.ValueOf(store).Elem().FieldByName("slots").Cap(); slots != 3 {
		t.Errorf("the store takes %d calls at once, want 3", slots)
	}
	if looks := c.controlPlane.Datastore.RestoreLooks; looks != 3 {
		t.Errorf("the builder looks into %d etcds at once for a restore, want 3", looks)
	}
	if rewrites := c.encryption.Rewrites; rewrites != 5 {
		t.Errorf("%d tenants write their Secrets again at once, want 5", rewrites)
	}
}

func TestTheRehearsalRunsOnTheFilesLimit(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), SignerImage: "signer", OperatorNamespace: "lodia"}
	if got := newRehearsal(nil, nil, in); got.MaxConcurrent != 5 || got.SignerImage != "signer" || got.OperatorNamespace != "lodia" {
		t.Errorf("at the defaults the rehearsal runs %d copies with %q in %q, want 5 with signer in lodia", got.MaxConcurrent, got.SignerImage, got.OperatorNamespace)
	}
	for _, limit := range []int{0, 2} {
		in.Config.Fleet.MaxConcurrentRehearsals = limit
		if got := newRehearsal(nil, nil, in).MaxConcurrent; got != limit {
			t.Errorf("with fleet.maxConcurrentRehearsals %d the rehearsal runs %d copies", limit, got)
		}
	}
}

func TestBothReconcilersRehearseRestoresOnTheFilesLimitWithTheOperatorsImage(t *testing.T) {
	for _, limit := range []int{0, 2} {
		in := Inputs{Config: DefaultConfig(), OperatorImage: "ghcr.io/lodia-io/lodia:test"}
		in.Config.Fleet.MaxConcurrentRestoreRehearsals = limit
		c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, in)
		if got := c.backup; got.Places.Max != limit || got.OperatorImage != in.OperatorImage || got.Sample == nil {
			t.Errorf("with fleet.maxConcurrentRestoreRehearsals %d the backup reconciler has %d places, the image %q and a sample %t", limit, got.Places.Max, got.OperatorImage, got.Sample != nil)
		}
		if got := c.backupRehearsal; got.Places != c.backup.Places || got.OperatorImage != in.OperatorImage || got.Sample == nil {
			t.Errorf("the backup rehearsal reconciler has the places %p, the image %q and a sample %t, want the backup reconciler's places %p and image", got.Places, got.OperatorImage, got.Sample != nil, c.backup.Places)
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
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, in)
	for name, got := range map[string]egress.Network{"the builder": c.controlPlane.Parts.Network, "the builder's etcd": c.controlPlane.Datastore.Network, "the rehearsal": c.rehearsal.Network} {
		if !reflect.DeepEqual(got, in.Config.Network) {
			t.Errorf("%s renders with the network section %+v, want the file's %+v", name, got, in.Config.Network)
		}
	}
	for name, got := range map[string]map[string]lodiav1alpha1.Resources{"the builder": c.controlPlane.Parts.Resources, "the builder's etcd": c.controlPlane.Datastore.Resources, "the rehearsal": c.rehearsal.Resources} {
		if !reflect.DeepEqual(got, in.Config.Defaults.Resources) {
			t.Errorf("%s renders with the default resources %+v, want the file's %+v", name, got, in.Config.Defaults.Resources)
		}
	}
	if c.rehearsal.Druid == nil || c.rehearsal.Druid != c.controlPlane.Datastore.Druid {
		t.Errorf("the rehearsal reads the Etcd through %p and the builder renders it through %p, want one engine", c.rehearsal.Druid, c.controlPlane.Datastore.Druid)
	}
}

func TestTheMetricsRunOnTheFilesLimitAndTheRevisionThatIsGranted(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", ExecImage: "exec", EtcdDruidVersion: "v0.40.1", EtcdDruidNamespace: "druid", OperatorNamespace: "lodia"}
	in.Config.Fleet.MaxConcurrentRollouts = 2
	revision, err := in.Revision()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Metrics(nil, nil, in, &Sources{Health: newHealth(nil, in.Config.Health), Nodes: newNodes(nil, in.Config.Health)})
	if err != nil {
		t.Fatal(err)
	}
	if got.EtcdSample == nil {
		t.Error("the metrics serve no sample of the etcd sampler")
	}
	if want := newDecider(in.Config, revision); got.Revision != want.Revision || got.MaxConcurrentRollouts != want.MaxConcurrentRollouts {
		t.Errorf("the metrics run on revision %q and limit %d, want the decision's %q and %d", got.Revision, got.MaxConcurrentRollouts, want.Revision, want.MaxConcurrentRollouts)
	}
	if got.MaxConcurrentRollouts != 2 {
		t.Errorf("MaxConcurrentRollouts = %d, want the file's 2", got.MaxConcurrentRollouts)
	}
}

func TestTheMetricsServeTheNodeLeaseFailureFractionOfTheSourcesHealthNodes(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0"}
	in.Config.Health.NodeLeaseFailureFraction = 750
	sources := &Sources{Health: newHealth(nil, in.Config.Health), Nodes: newNodes(nil, in.Config.Health)}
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
	sources := &Sources{Health: newHealth(nil, in.Config.Health), Nodes: newNodes(nil, in.Config.Health)}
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

func TestTheMetricsServeHowLongTheControllersWaitForTheCache(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev"}}
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0"}
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: fake.NewClientBuilder().WithScheme(Scheme()).WithObjects(cp).Build()}, in)
	got, err := Metrics(nil, nil, in, c.sources)
	if err != nil {
		t.Fatal(err)
	}
	if _, begins, err := c.controlPlane.Record.Begin(t.Context(), client.ObjectKeyFromObject(cp)); err != nil || begins {
		t.Fatalf("a pass on a cache that lacks the ControlPlane begins: %t, %v, want a wait", begins, err)
	}
	if got.CacheBehind() == 0 {
		t.Error("the metrics say that no pass waits for the cache, while one of the builder does")
	}
}

type managerOf struct {
	ctrl.Manager
	cache  cache.Cache
	client client.Client
	reader client.Reader
}

func (m managerOf) GetCache() cache.Cache       { return m.cache }
func (m managerOf) GetAPIReader() client.Reader { return m.reader }
func (m managerOf) GetClient() client.Client    { return m.client }
func (m managerOf) GetScheme() *runtime.Scheme  { return Scheme() }

func controllersOf(t *testing.T, mgr ctrl.Manager, in Inputs) *controllers {
	t.Helper()
	c, err := newControllers(mgr, in, "v1.0.0+0")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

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

func (c cacheOf) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	informer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, obj, 0, toolscache.Indexers{})
	informer.GetStore().Bookmark("1")
	return informer, nil
}

type liveSecrets struct {
	secrets  secretsOf
	unlisted error
	reads    atomic.Int32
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
	return l.unlisted
}

type unstarted struct {
	managerOf
	added []manager.Runnable
}

func (u *unstarted) GetControllerOptions() config.Controller {
	return config.Controller{SkipNameValidation: new(true)}
}
func (u *unstarted) GetLogger() logr.Logger                         { return logr.Discard() }
func (u *unstarted) GetRESTMapper() meta.RESTMapper                 { return nil }
func (u *unstarted) GetEventRecorder(string) recorder.EventRecorder { return nil }
func (u *unstarted) GetFieldIndexer() client.FieldIndexer           { return u }

func (u *unstarted) IndexField(context.Context, client.Object, string, client.IndexerFunc) error {
	return nil
}

func (u *unstarted) Add(r manager.Runnable) error {
	u.added = append(u.added, r)
	return nil
}

func TestAPassThatFailedComesBackAfterASecondDoublingToAMinute(t *testing.T) {
	mgr := &unstarted{managerOf: managerOf{cache: cacheOf{}, reader: &liveSecrets{}}}
	if _, err := Setup(mgr, Inputs{Config: DefaultConfig(), Version: "v1.0.0"}); err != nil {
		t.Fatal(err)
	}
	if len(mgr.added) == 0 {
		t.Fatal("the operator set up no controller")
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for _, runnable := range mgr.added {
		controller := reflect.ValueOf(runnable).Elem()
		limiter := controller.FieldByName("RateLimiter").Interface().(workqueue.TypedRateLimiter[ctrl.Request])
		var got []time.Duration
		for range want {
			got = append(got, limiter.When(ctrl.Request{}))
		}
		if !slices.Equal(got, want) {
			t.Errorf("a pass of %s that fails again and again comes back after %v, want %v", controller.FieldByName("Name"), got, want)
		}
	}
}

func TestAPassThatWorksThroughAnEtcdHasNoTimeLimitBesideThoseOfItsSteps(t *testing.T) {
	mgr := &unstarted{managerOf: managerOf{cache: cacheOf{}, reader: &liveSecrets{}}}
	if _, err := Setup(mgr, Inputs{Config: DefaultConfig(), Version: "v1.0.0"}); err != nil {
		t.Fatal(err)
	}
	limits, want := map[string]time.Duration{}, map[string]time.Duration{datastore.SpaceName: 0, datastore.EncryptionName: 0}
	for _, runnable := range mgr.added {
		controller := reflect.ValueOf(runnable).Elem()
		if name := controller.FieldByName("Name").String(); slices.Contains(slices.Collect(maps.Keys(want)), name) {
			limits[name] = controller.FieldByName("ReconciliationTimeout").Interface().(time.Duration)
		}
	}
	if !maps.Equal(limits, want) {
		t.Errorf("the controllers cut a pass after %v, want %v, where 0 never does", limits, want)
	}
}

func TestAPassThatCannotBeginFailsWithTheErrorOfItsRecord(t *testing.T) {
	unlisted := errors.New("injected: the API server does not answer")
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{unlisted: unlisted}}, Inputs{Config: DefaultConfig()})
	for name, r := range map[string]reconcile.Reconciler{
		"the builder":                c.controlPlane,
		"Tenant":                     c.tenant,
		"Health":                     c.health,
		"the rehearsal of a minor":   c.rehearsal,
		"the rehearsal of a restore": c.backupRehearsal,
		"the recovery of an etcd":    c.space,
		"the encryption keys":        c.encryption,
	} {
		if result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "dev"}}); !errors.Is(err, unlisted) {
			t.Errorf("a pass of %s whose first list fails returns %+v and the error %v, want the list's", name, result, err)
		}
	}
}

func TestEachControllerPutsWhatItWritesAndReadsLiveOnARecordOfItsOwn(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev"}}
	key := client.ObjectKeyFromObject(cp)
	label := func(ctx context.Context, c client.Client) error {
		return c.Patch(ctx, cp.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"written":"again"}}}`)))
	}
	for through, sees := range map[string]func(context.Context, client.Client, client.Reader) error{
		"client": func(ctx context.Context, c client.Client, _ client.Reader) error { return label(ctx, c) },
		"reader": func(ctx context.Context, _ client.Client, reader client.Reader) error {
			return reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{})
		},
	} {
		t.Run(through, func(t *testing.T) {
			api := fake.NewClientBuilder().WithScheme(Scheme()).WithGlobalResourceVersionCounter().Build()
			c := controllersOf(t, managerOf{cache: cacheOf{}, client: api, reader: api}, Inputs{Config: DefaultConfig()})
			type controller struct {
				record *consistency.Record
				client client.Client
				reader client.Reader
			}
			controllers := map[string]controller{
				"the rehearsal of a restore": {c.backupRehearsal.Record, c.backupRehearsal.Client, c.backupRehearsal.Reader},
				"the rehearsal of a minor":   {c.rehearsal.Record, c.rehearsal.Client, c.rehearsal.Reader},
				"the builder":                {c.controlPlane.Record, c.controlPlane.Client, c.controlPlane.Reader},
				"Tenant":                     {c.tenant.Record, c.tenant.Client, c.tenant.Reader},
				"Health":                     {c.health.Record, c.health.Client, c.health.Reader},
				"Health's nodes":             {c.nodes.Record, c.nodes.Client, c.nodes.Reader},
				"the encryption keys":        {c.encryption.Record, c.encryption.Client, c.encryption.Reader},
			}
			if through == "client" {
				controllers["the recovery of an etcd"] = controller{record: c.space.Record, client: c.space.Client}
			}
			waits := map[string]bool{}
			passes := map[string]context.Context{}
			check := func(after string) {
				t.Helper()
				for name, controller := range controllers {
					ctx, begins, err := controller.record.Begin(t.Context(), key)
					if err != nil || begins == waits[name] {
						t.Fatalf("%s, a pass of %s begins: %t, %v, want %t", after, name, begins, err, !waits[name])
					}
					if begins {
						passes[name] = ctx
					}
				}
			}
			check("on a cache that holds everything")
			if err := api.Create(t.Context(), cp.DeepCopy()); err != nil {
				t.Fatal(err)
			}
			if err := label(t.Context(), api); err != nil {
				t.Fatal(err)
			}
			check("after another process's write")
			for name, controller := range controllers {
				if err := sees(passes[name], controller.client, controller.reader); err != nil {
					t.Fatal(err)
				}
				waits[name] = true
				check("once the " + through + " of " + name + " has seen a later version")
			}
		})
	}
}

func TestTheSamplerTellsTheBuilderThroughOneStoreAndBeginsByARecordOfItsOwn(t *testing.T) {
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", ExecImage: "exec", EtcdDruidVersion: "v0.40.1", EtcdDruidNamespace: "druid", OperatorNamespace: "lodia"}
	c := controllersOf(t, managerOf{cache: cacheOf{}, reader: &liveSecrets{}}, in)
	if c.sampler.Latches == nil || c.sampler.Latches != c.controlPlane.Datastore.Latches {
		t.Errorf("the sampler tells %p and the builder takes from %p, want one store", c.sampler.Latches, c.controlPlane.Datastore.Latches)
	}
	if c.sampler.Record == nil || c.sampler.Record == c.controlPlane.Record {
		t.Errorf("the sampler begins by the record %p and the builder by %p, want one of its own", c.sampler.Record, c.controlPlane.Record)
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
	in := Inputs{Config: DefaultConfig(), Version: "v1.0.0", SignerImage: "signer", ExecImage: "exec", EtcdDruidVersion: "v0.40.1", EtcdDruidNamespace: "druid", OperatorNamespace: "lodia"}
	c := controllersOf(t, managerOf{cache: cacheOf{secrets: secrets}, reader: live}, in)

	if _, ok := c.health.Secrets.(*secretcache.Reader); !ok {
		t.Errorf("health reads Secrets through %T, want a *secretcache.Reader", c.health.Secrets)
	}
	for name, got := range map[string]client.Reader{"tenant": c.tenant.Secrets, "health-nodes": c.nodes.Secrets, "rehearsal": c.rehearsal.Secrets, "componentcredential": c.credentials.Secrets, "datastore-encryption": c.encryption.Secrets} {
		if got != c.health.Secrets {
			t.Errorf("%s reads Secrets through %T, want health's", name, got)
		}
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	etcd.Spec.Etcd.ClientUrlTLS = &druidv1alpha1.TLSConfig{
		TLSCASecretRef:     druidv1alpha1.SecretReference{SecretReference: corev1.SecretReference{Name: "dev-etcd-ca"}, DataKey: new(lodiav1alpha1.CACertKey)},
		ClientTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-client"},
	}
	store, err := c.controlPlane.Datastore.Druid.Get(t.Context(), fake.NewClientBuilder().WithScheme(Scheme()).WithObjects(etcd).Build(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	for name, dial := range map[string]func(context.Context, *etcddruid.Store) (*clientv3.Client, error){
		"the builder": c.controlPlane.Datastore.EtcdClient, "the backup reconciler": c.backup.EtcdClient, "the backup rehearsal reconciler": c.backupRehearsal.EtcdClient, "the etcd sampler": c.sampler.EtcdClient,
		"the recovery of an etcd": c.space.EtcdClient, "the encryption keys": c.encryption.EtcdClient,
	} {
		dialled, err := dial(t.Context(), store)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_ = dialled.Close()
	}
	if got := live.reads.Load(); got != 2 {
		t.Errorf("6 dials of the etcd sent %d reads of a Secret, want the 2 of the first, which the others did not repeat", got)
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
