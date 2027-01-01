// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package operator assembles the manager that cmd/lodia and the tests run.
package operator

import (
	"context"
	"fmt"
	"net"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/features"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/secretcache"
)

const healthTimeout = 5 * time.Second

func Scheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(lodiav1alpha1.AddToScheme(scheme))
	utilruntime.Must(etcddruid.AddToScheme(scheme))
	utilruntime.Must(gatewayv1.Install(scheme))
	utilruntime.Must(envoygateway.AddToScheme(scheme))
	return scheme
}

// Served is what the management cluster served when the operator started, of the kinds that Lodia can do without.
type Served struct {
	GatewayAPI           bool
	BackendTrafficPolicy bool
}

func Discover(cfg *rest.Config) (Served, error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return Served{}, err
	}
	mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
	if err != nil {
		return Served{}, err
	}
	served := func(kind schema.GroupKind, version string) (bool, error) {
		_, err := mapper.RESTMapping(kind, version)
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		// Not taken for a kind that is not served: after a blip of the API server the operator would do without it until it restarts.
		if err != nil {
			return false, fmt.Errorf("discover %s: %w", kind.Kind, err)
		}
		return true, nil
	}
	s := Served{GatewayAPI: true}
	for _, kind := range []string{"TLSRoute", "Gateway"} {
		ok, err := served(schema.GroupKind{Group: gatewayv1.GroupName, Kind: kind}, gatewayv1.GroupVersion.Version)
		if err != nil {
			return Served{}, err
		}
		if !ok {
			s.GatewayAPI = false
			break
		}
	}
	if s.BackendTrafficPolicy, err = served(schema.GroupKind{Group: envoygateway.GroupVersion.Group, Kind: "BackendTrafficPolicy"}, envoygateway.GroupVersion.Version); err != nil {
		return Served{}, err
	}
	return s, nil
}

// Kinds are those that Lodia's controllers write or read live, as Cache holds them.
func Kinds(served Served) ([]consistency.Kind, error) {
	labelled, err := ofControlPlanes()
	if err != nil {
		return nil, err
	}
	rehearsals, err := labels.NewRequirement(lodiav1alpha1.ComponentLabel, selection.Equals, []string{lodiav1alpha1.RehearsalComponent})
	if err != nil {
		return nil, err
	}
	druid := &etcddruid.Engine{}
	kinds := []consistency.Kind{
		{Object: &lodiav1alpha1.ControlPlane{}, Selector: labels.Everything()},
		{Object: &lodiav1alpha1.Backup{}, Selector: labels.Everything()},
		{Object: &lodiav1alpha1.CredentialRotation{}, Selector: labels.Everything()},
		{Object: &appsv1.Deployment{}, Selector: labelled},
		{Object: &corev1.Service{}, Selector: labelled},
		{Object: metadataOf(corev1.SchemeGroupVersion.WithKind("ConfigMap")), Selector: labelled},
		{Object: metadataOf(corev1.SchemeGroupVersion.WithKind("Secret")), Selector: labelled},
		{Object: &networkingv1.NetworkPolicy{}, Selector: labelled},
		{Object: &policyv1.PodDisruptionBudget{}, Selector: labelled},
		{Object: &batchv1.Job{}, Selector: labelled},
		{Object: druid.StoreObject(), Selector: labelled},
		{Object: druid.CopyTaskObject(), Selector: labelled},
		{Object: druid.SnapshotTaskObject(), Selector: labelled},
		{Object: druid.RolloutObject(), Selector: etcddruid.Labelled()},
		// The pods of rehearsals alone. A cached list of a control plane's other Pods is empty, without an error.
		{Object: &corev1.Pod{}, Selector: labelled.Add(*rehearsals)},
	}
	if served.GatewayAPI {
		kinds = append(kinds, consistency.Kind{Object: &gatewayv1.TLSRoute{}, Selector: labels.Everything()})
	}
	if served.BackendTrafficPolicy {
		kinds = append(kinds, consistency.Kind{Object: &envoygateway.BackendTrafficPolicy{}, Selector: labelled})
	}
	return kinds, nil
}

func ofControlPlanes() (labels.Selector, error) {
	labelled, err := labels.NewRequirement(lodiav1alpha1.ControlPlaneLabel, selection.Exists, nil)
	if err != nil {
		return nil, err
	}
	return labels.NewSelector().Add(*labelled), nil
}

func metadataOf(gvk schema.GroupVersionKind) *metav1.PartialObjectMetadata {
	m := &metav1.PartialObjectMetadata{}
	m.SetGroupVersionKind(gvk)
	return m
}

// Cache holds Lodia's own kinds, TLSRoutes and Gateways whole, and never the data of a Secret, whichever informer reads it.
// Of any other kind it holds what carries Lodia's label, but for the exceptions in Kinds and below.
func Cache(gatewayAPI bool, published DiscoveryConfig) (cache.Options, error) {
	labelled, err := ofControlPlanes()
	if err != nil {
		return cache.Options{}, err
	}
	kinds, err := Kinds(Served{GatewayAPI: gatewayAPI})
	if err != nil {
		return cache.Options{}, err
	}
	everything := cache.ByObject{Label: labels.Everything()}
	byObject := map[client.Object]cache.ByObject{
		&lodiav1alpha1.DatastoreClass{}:      everything,
		&lodiav1alpha1.KubeconfigRequest{}:   everything,
		&lodiav1alpha1.ComponentCredential{}: everything,
	}
	// The cache cannot be built with a kind that is not served, so byObject names none that the default holds.
	for _, k := range kinds {
		if k.Selector.String() != labelled.String() {
			byObject[k.Object] = cache.ByObject{Label: k.Selector}
		}
	}
	if gatewayAPI {
		byObject[&gatewayv1.Gateway{}] = everything
	}
	// By name, since they carry no label. The chart grants the read of these two only with a URL.
	if published.URL != "" {
		named := cache.ByObject{Label: labels.Everything(), Field: fields.OneTermEqualSelector("metadata.name", discovery.PolicyName(published.Namespace))}
		byObject[&admissionregistrationv1.ValidatingAdmissionPolicy{}] = named
		byObject[&admissionregistrationv1.ValidatingAdmissionPolicyBinding{}] = named
	}
	return cache.Options{
		DefaultLabelSelector: labelled,
		DefaultTransform:     transform,
		ByObject:             byObject,
	}, nil
}

// Records gives each controller a record of its own, with the client and the reader that tell it what they see.
// All of them go by the one Cache that it returns.
func Records(mgr ctrl.Manager, kinds []consistency.Kind) (*consistency.Cache, func() (*consistency.Record, client.Client, client.Reader), error) {
	seen, err := consistency.New(context.Background(), mgr.GetScheme(), mgr.GetCache(), mgr.GetAPIReader(), kinds)
	if err != nil {
		return nil, nil, err
	}
	return seen, func() (*consistency.Record, client.Client, client.Reader) {
		record := seen.Record()
		recording, live := record.Client(discreet{mgr.GetClient()}), record.Reader(mgr.GetAPIReader())
		return record, recording, live
	}, nil
}

func transform(obj any) (any, error) {
	switch o := obj.(type) {
	case *corev1.Secret:
		o.Data = nil
	case *unstructured.Unstructured:
		if o.GetAPIVersion() == "v1" && o.GetKind() == "Secret" {
			unstructured.RemoveNestedField(o.Object, "data")
		}
	// Only the Jobs of the rehearsals read more of the spec of etcd's, live.
	case *appsv1.StatefulSet:
		o.Spec = appsv1.StatefulSetSpec{Replicas: o.Spec.Replicas}
	}
	if o, err := meta.Accessor(obj); err == nil {
		objectwrite.KeepDigests(o)
	}
	return obj, nil
}

type Inputs struct {
	Config              Config
	Version             string
	OperatorImage       string
	SignerImage         string
	ExecImage           string
	EtcdHelperImage     string
	EtcdDruidVersion    string
	EtcdDruidNamespace  string
	EtcdDruidDeployment string
	OperatorNamespace   string
	Served              Served
	// Dial is for tests: nothing outside a cluster resolves a tenant's names.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
}

// Sources is where the metrics find what no status holds: what controllers keep in memory, and the etcds.
type Sources struct {
	Cache  *consistency.Cache
	Health *health.Reconciler
	Nodes  *health.NodesReconciler
	Etcd   *datastore.SampleReconciler
	Druid  *etcddruid.Engine
}

type controllers struct {
	requests        *pki.KubeconfigRequestReconciler
	credentials     *pki.ComponentCredentialReconciler
	backup          *datastore.BackupReconciler
	backupRehearsal *datastore.BackupRehearsalReconciler
	sampler         *datastore.SampleReconciler
	space           *datastore.SpaceReconciler
	encryption      *datastore.EncryptionReconciler
	controlPlane    *controlplane.Reconciler
	tenant          *tenant.Reconciler
	health          *health.Reconciler
	nodes           *health.NodesReconciler
	rehearsal       *workloads.RehearsalReconciler
	sources         *Sources
}

// storeCalls is for the builder and the backup reconciler together.
// It is below the default workers of either, so that a store that hangs, or a namespace of tenants deleted at once, leaves workers for the others.
const storeCalls = 3

// restoreLooks leaves some of the builder's default workers beside storeCalls, too, when the etcds of restored tenants hang.
const restoreLooks = 3

// encryptionRewrites is below the default workers, too, so that tenants whose webhooks hang leave some for the others.
const encryptionRewrites = 5

const druidPoll = 15 * time.Second

const signerPropagation = 5 * time.Minute

func newControllers(mgr ctrl.Manager, in Inputs, revision string) (*controllers, error) {
	kinds, err := Kinds(in.Served)
	if err != nil {
		return nil, err
	}
	seen, recorded, err := Records(mgr, kinds)
	if err != nil {
		return nil, err
	}
	secrets := secretcache.New(mgr.GetCache(), mgr.GetAPIReader())
	druid := &etcddruid.Engine{Namespace: in.EtcdDruidNamespace, Deployment: in.EtcdDruidDeployment, Version: in.EtcdDruidVersion, Poll: druidPoll, DialContext: in.Dial}
	dialEtcd := func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error) {
		return druid.Dial(ctx, secrets, etcd)
	}
	latches := datastore.NewLatches()
	store := objectstore.New(storeCalls)
	c := &controllers{
		requests:    &pki.KubeconfigRequestReconciler{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Clock: clock.RealClock{}, PolicyGrace: 10 * time.Second, SignerPropagation: signerPropagation},
		credentials: &pki.ComponentCredentialReconciler{Client: discreet{mgr.GetClient()}, Reader: mgr.GetAPIReader(), Secrets: secrets, Clock: clock.RealClock{}, Dial: in.Dial},
		sampler:     &datastore.SampleReconciler{Cache: mgr.GetCache(), Druid: druid, EtcdClient: dialEtcd, Clock: clock.RealClock{}, Latches: latches},
		space:       &datastore.SpaceReconciler{Druid: druid, EtcdClient: dialEtcd, Clock: clock.RealClock{}},
		encryption:  &datastore.EncryptionReconciler{Secrets: secrets, Druid: druid, EtcdClient: dialEtcd, Clock: clock.RealClock{}, Timeout: healthTimeout, Dial: in.Dial, Rewrites: encryptionRewrites},
		controlPlane: &controlplane.Reconciler{
			Decider: newDecider(in.Config, revision),
			PKI: &pki.Part{
				LeafLifetime:      365 * 24 * time.Hour,
				CALifetime:        30 * 365 * 24 * time.Hour,
				SignerPropagation: signerPropagation,
				PolicyGrace:       10 * time.Second,
				Clock:             clock.RealClock{},
			},
			Datastore: &datastore.Part{
				Druid: druid, Revision: revision, OperatorNamespace: in.OperatorNamespace, Network: in.Config.Network, Resources: in.Config.Defaults.Resources,
				EtcdClient: dialEtcd, Clock: clock.RealClock{}, Latches: latches, Store: store, RestoreLooks: restoreLooks,
			},
			Parts: &workloads.Parts{
				SignerImage: in.SignerImage, ExecImage: in.ExecImage, GatewayAPI: in.Served.GatewayAPI, BackendTrafficPolicy: in.Served.BackendTrafficPolicy,
				Revision: revision, Network: in.Config.Network, Resources: in.Config.Defaults.Resources,
				DiscoveryURL: in.Config.Discovery.URL, DiscoveryNamespace: in.Config.Discovery.Namespace,
			},
		},
		tenant:    &tenant.Reconciler{Secrets: secrets, Clock: clock.RealClock{}, ApplyPeriod: time.Minute, SignerPropagation: signerPropagation, ExecImage: in.ExecImage, Revision: revision, Dial: in.Dial},
		health:    newHealth(secrets, in.Config.Health),
		nodes:     newNodes(secrets, in.Config.Health),
		rehearsal: newRehearsal(secrets, druid, in),
	}
	// One for both, since the limit is the fleet's.
	places := &rehearsal.Places{Max: in.Config.Fleet.MaxConcurrentRestoreRehearsals}
	c.backup = &datastore.BackupReconciler{
		Client: discreet{mgr.GetClient()}, Reader: mgr.GetAPIReader(), Druid: druid, EtcdClient: dialEtcd, Clock: clock.RealClock{}, Store: store,
		Places: places, OperatorImage: in.OperatorImage, Sample: c.sampler.Sample,
	}
	c.backupRehearsal = &datastore.BackupRehearsalReconciler{
		Druid: druid, EtcdClient: dialEtcd, Clock: clock.RealClock{},
		Places: places, OperatorImage: in.OperatorImage, Sample: c.sampler.Sample,
	}
	c.health.DialContext, c.nodes.DialContext = in.Dial, in.Dial
	for _, each := range []struct {
		record **consistency.Record
		client *client.Client
		reader *client.Reader
	}{
		{&c.controlPlane.Record, &c.controlPlane.Client, &c.controlPlane.Reader},
		{&c.tenant.Record, &c.tenant.Client, &c.tenant.Reader},
		{&c.health.Record, &c.health.Client, &c.health.Reader},
		{&c.nodes.Record, &c.nodes.Client, &c.nodes.Reader},
		{&c.rehearsal.Record, &c.rehearsal.Client, &c.rehearsal.Reader},
		{&c.backupRehearsal.Record, &c.backupRehearsal.Client, &c.backupRehearsal.Reader},
		{&c.encryption.Record, &c.encryption.Client, &c.encryption.Reader},
		{&c.space.Record, &c.space.Client, &c.space.Reader},
	} {
		*each.record, *each.client, *each.reader = recorded()
	}
	c.sampler.Record, _, _ = recorded()
	c.sources = &Sources{Cache: seen, Health: c.health, Nodes: c.nodes, Etcd: c.sampler, Druid: druid}
	return c, nil
}

func Setup(mgr ctrl.Manager, in Inputs) (*Sources, error) {
	// The fences and the records need client-go's informers to apply the changes of a kind in order.
	if err := fence.Ordered(features.FeatureGates()); err != nil {
		return nil, err
	}
	revision, err := in.Revision()
	if err != nil {
		return nil, err
	}
	if d := in.Config.Discovery; d.URL != "" && (d.Namespace == in.OperatorNamespace || d.Namespace == in.EtcdDruidNamespace) {
		return nil, fmt.Errorf("discovery.namespace %s is the operator's or etcd-druid's: the discovery documents and their server take a namespace of their own", d.Namespace)
	}
	workers := in.Config.Controllers
	c, err := newControllers(mgr, in, revision)
	if err != nil {
		return nil, err
	}
	if err := c.requests.SetupWithManager(mgr, workers.KubeconfigRequest.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the kubeconfig request reconciler: %w", err)
	}
	if err := c.credentials.SetupWithManager(mgr, workers.ComponentCredential.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the component credential reconciler: %w", err)
	}
	if err := c.backup.SetupWithManager(mgr, workers.Backup.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the backup reconciler: %w", err)
	}
	if err := c.backupRehearsal.SetupWithManager(mgr, workers.BackupRehearsal.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the backup rehearsal reconciler: %w", err)
	}
	if err := c.sampler.SetupWithManager(mgr, workers.DatastoreSample.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the etcd sampler: %w", err)
	}
	if err := c.space.SetupWithManager(mgr, workers.DatastoreSpace.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the datastore space reconciler: %w", err)
	}
	if err := c.encryption.SetupWithManager(mgr, workers.DatastoreEncryption.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the datastore encryption reconciler: %w", err)
	}
	if err := c.controlPlane.SetupWithManager(mgr, workers.ControlPlane.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the controlplane controller: %w", err)
	}
	if err := c.tenant.SetupWithManager(mgr, workers.Tenant.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the tenant controller: %w", err)
	}
	if err := c.health.SetupWithManager(mgr, workers.Health.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the health controller: %w", err)
	}
	if err := c.nodes.SetupWithManager(mgr, workers.HealthNodes.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the health nodes reconciler: %w", err)
	}
	if err := c.rehearsal.SetupWithManager(mgr, workers.Rehearsal.ConcurrentSyncs); err != nil {
		return nil, fmt.Errorf("set up the rehearsal reconciler: %w", err)
	}
	return c.sources, nil
}

// Metrics returns a collector that cmd/lodia registers, and not Setup: controller-runtime's registry is global, and tests run Setup for many managers in one process.
func Metrics(reader client.Reader, elected <-chan struct{}, in Inputs, sources *Sources) (*metrics.Collector, error) {
	revision, err := in.Revision()
	if err != nil {
		return nil, err
	}
	return &metrics.Collector{
		Reader: reader, Druid: sources.Druid, Elected: elected, Revision: revision, MaxConcurrentRollouts: in.Config.Fleet.MaxConcurrentRollouts, NodeLeaseFailureFraction: sources.Nodes.NodeLeaseFailureFraction,
		EtcdSample: sources.Etcd.Sample, NodeCounts: sources.Nodes.Counts, CacheBehind: sources.Cache.Behind, SampleLag: sources.Nodes.SampleLag, ProbeFailures: sources.Health.ProbeFailures,
	}, nil
}

func newDecider(cfg Config, revision string) *lifecycle.Decider {
	return &lifecycle.Decider{
		Clock: clock.RealClock{}, Revision: revision,
		MaxConcurrentRollouts:   cfg.Fleet.MaxConcurrentRollouts,
		MaxConcurrentRehearsals: cfg.Fleet.MaxConcurrentRehearsals,
		// As long as Health takes to turn Reachable False, so that a change that breaks a tenant shows before its slot is free
		// (docs/decisions/release-by-grant.md).
		Settling: time.Duration(cfg.Health.FailureThreshold) * (cfg.Health.Period.Duration + healthTimeout),
	}
}

func newRehearsal(secrets client.Reader, druid *etcddruid.Engine, in Inputs) *workloads.RehearsalReconciler {
	return &workloads.RehearsalReconciler{
		Secrets: secrets, Clock: clock.RealClock{}, SignerImage: in.SignerImage, OperatorNamespace: in.OperatorNamespace,
		Network: in.Config.Network, Resources: in.Config.Defaults.Resources, DiscoveryURL: in.Config.Discovery.URL, Druid: druid,
		MaxConcurrent: in.Config.Fleet.MaxConcurrentRehearsals, Timeout: healthTimeout, Dial: in.Dial,
	}
}

func newHealth(secrets client.Reader, cfg HealthConfig) *health.Reconciler {
	return &health.Reconciler{Secrets: secrets, Period: cfg.Period.Duration, FailureThreshold: cfg.FailureThreshold, Timeout: healthTimeout, Clock: clock.RealClock{}, ProbeFailures: metrics.NewProbeFailures()}
}

func newNodes(secrets client.Reader, cfg HealthConfig) *health.NodesReconciler {
	return &health.NodesReconciler{
		Secrets: secrets, Period: cfg.Period.Duration, Timeout: healthTimeout,
		SilentAfter: cfg.SilentAfter.Duration, NodeLeaseFailureFraction: int(cfg.NodeLeaseFailureFraction), ReleaseAfter: cfg.ReleaseAfter.Duration, MaxNodes: cfg.MaxNodes, Clock: clock.RealClock{},
		SampleLag: metrics.NewSampleLag(),
	}
}
