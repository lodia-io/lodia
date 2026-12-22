// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/operator"
)

var managers atomic.Int32

var conditionWriters = map[string]string{
	lodiav1alpha1.ConditionCertificatesReady:     "lodia/controlplane",
	lodiav1alpha1.ConditionCAValidityAcceptable:  "lodia/controlplane",
	lodiav1alpha1.ConditionAccessReady:           "lodia/tenant",
	lodiav1alpha1.ConditionDatastoreReady:        "lodia/controlplane",
	lodiav1alpha1.ConditionBackupReady:           "lodia/backup-rehearsal",
	lodiav1alpha1.ConditionAPIServerReady:        "lodia/controlplane",
	lodiav1alpha1.ConditionRoutesReady:           "lodia/controlplane",
	lodiav1alpha1.ConditionLoadBalancerReady:     "lodia/controlplane",
	lodiav1alpha1.ConditionAddonsApplied:         "lodia/tenant",
	lodiav1alpha1.ConditionAddonsAvailable:       "lodia/tenant",
	lodiav1alpha1.ConditionReachable:             "lodia/health",
	lodiav1alpha1.ConditionControllersLeading:    "lodia/health",
	lodiav1alpha1.ConditionControllerManagerHeld: "lodia/health-nodes",
	lodiav1alpha1.ConditionProgressing:           "lodia/controlplane",
	lodiav1alpha1.ConditionReady:                 "lodia/controlplane",
	lodiav1alpha1.ConditionRehearsed:             "lodia/rehearsal",
}

var modeConditions = map[string]func(lodiav1alpha1.Endpoint) bool{
	lodiav1alpha1.ConditionRoutesReady:       func(e lodiav1alpha1.Endpoint) bool { return e.Gateway != (lodiav1alpha1.GatewayEndpoint{}) },
	lodiav1alpha1.ConditionLoadBalancerReady: func(e lodiav1alpha1.Endpoint) bool { return e.LoadBalancer != nil },
}

var fieldWriters = map[string]string{
	"addons":                "lodia/tenant",
	"components":            "lodia/controlplane",
	"certificatesNotAfter":  "lodia/controlplane",
	"datastore":             "lodia/controlplane",
	"endpoint.apiServer":    "lodia/controlplane",
	"endpoint.konnectivity": "lodia/controlplane",
	"endpoint.inCluster":    "lodia/controlplane",
	"endpoint.tunnel":       "lodia/controlplane",
	"health":                "lodia/health-nodes",
	"kubernetes":            "lodia/controlplane",
	"maintenance":           "lodia/controlplane",
	"memberRestore":         "lodia/controlplane",
	"nodes":                 "lodia/health-nodes",
	"restore":               "lodia/controlplane",
	"snapshots":             "lodia/controlplane",
	"target":                "lodia/controlplane",
	"observedGeneration":    "lodia/controlplane",
	"operatorRevision":      "lodia/controlplane",
	"rehearsal":             "lodia/rehearsal",
	"serviceAccount":        "lodia/controlplane",
}

func TestEveryStatusFieldHasOneWriter(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	cfg, k8s := serve(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "writers-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	updates, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns.Name))
	if err != nil {
		t.Fatal(err)
	}
	defer updates.Stop()
	class, gateway, cp := gatewayTenant(ns.Name)
	class.Spec.Backup = lodiav1alpha1.EtcdBackup{Store: lodiav1alpha1.BackupStore{
		Provider: "S3", Bucket: "lodia-backups", Prefix: "writers", SecretRef: lodiav1alpha1.SecretReference{Name: "s3", Namespace: ns.Name},
	}}
	storeCredentials := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: ns.Name},
		Data:       map[string][]byte{"accessKeyID": []byte("key"), "secretAccessKey": []byte("secret"), "region": []byte("eu-central-1")},
	}
	cp.Spec.Version = "v1.38.6"
	lb := cp.DeepCopy()
	lb.Name = "lb"
	lb.Spec.Endpoint = lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: "203.0.113.10", Konnectivity: &lodiav1alpha1.KonnectivityLoadBalancer{Host: "203.0.113.10"}}}
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-backup", Namespace: ns.Name},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}},
	}
	for _, obj := range []client.Object{storeCredentials, class, gateway, cp, lb, backup} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{cp.Name, lb.Name} {
		atRehearsal := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": lodiav1alpha1.GroupVersion.String(),
			"kind":       "ControlPlane",
			"metadata":   map[string]any{"name": name, "namespace": ns.Name},
			"status": map[string]any{
				"target":     map[string]any{"version": "v1.37.0"},
				"kubernetes": map[string]any{"upgrade": map[string]any{"step": string(lodiav1alpha1.UpgradeStepRehearsal), "startTime": "2026-11-20T00:00:00Z"}},
			},
		}}
		if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(atRehearsal), client.FieldOwner("lodia/controlplane"), client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
	}
	run(t, cfg)

	owners := map[string][]string{}
	deadline := time.After(time.Minute)
	var settled <-chan time.Time
	written := map[string]bool{}
watching:
	for {
		select {
		case event, open := <-updates.ResultChan():
			if !open {
				t.Fatal("the watch of the ControlPlane ended")
			}
			if event.Type == watch.Error {
				t.Fatalf("watch: %v", apierrors.FromObject(event.Object))
			}
			fresh := event.Object.(*lodiav1alpha1.ControlPlane)
			current, err := statusOwners(fresh)
			if err != nil {
				t.Fatal(err)
			}
			for key, managers := range current {
				merged := slices.Concat(owners[key], managers)
				slices.Sort(merged)
				owners[key] = slices.Compact(merged)
			}
			written[fresh.Name] = written[fresh.Name] || complete(fresh)
			if written[cp.Name] && written[lb.Name] {
				settled = time.After(2 * time.Second)
			}
		case <-settled:
			break watching
		case <-deadline:
			t.Fatalf("the controllers did not write their status and stop within a minute: written %v", written)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(owners)) {
		writer, known := conditionWriters[strings.TrimPrefix(key, "conditions/")]
		if !strings.HasPrefix(key, "conditions/") {
			writer, known = fieldWriters[key]
		}
		switch {
		case !known:
			t.Errorf("status %s is written by %v and has no writer in the table", key, owners[key])
		case !slices.Equal(owners[key], []string{writer}):
			t.Errorf("status %s is written by %v, want %s alone", key, owners[key], writer)
		}
	}
	for _, tenant := range []*lodiav1alpha1.ControlPlane{cp, lb} {
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(tenant), tenant); err != nil {
			t.Fatal(err)
		}
		for conditionType, inMode := range modeConditions {
			if !inMode(tenant.Spec.Endpoint) && meta.FindStatusCondition(tenant.Status.Conditions, conditionType) != nil {
				t.Errorf("%s has %s, a condition of another mode", tenant.Name, conditionType)
			}
		}
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(backup), backup); err != nil {
		t.Fatal(err)
	}
	backupOwners, err := statusOwners(backup)
	if err != nil {
		t.Fatal(err)
	}
	if len(backupOwners) == 0 {
		t.Error("nothing wrote the Backup's status")
	}
	for key, managers := range backupOwners {
		if !slices.Equal(managers, []string{"lodia/backup"}) {
			t.Errorf("the Backup's status %s is written by %v, want lodia/backup alone", key, managers)
		}
	}
}

func gatewayTenant(ns string) (*lodiav1alpha1.DatastoreClass, *gatewayv1.Gateway, *lodiav1alpha1.ControlPlane) {
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "writers", Annotations: map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi"), ReclaimPolicy: "Delete"}},
	}
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: ns},
		Spec: gatewayv1.GatewaySpec{GatewayClassName: "example", Listeners: []gatewayv1.Listener{{
			Name: "tls", Port: 443, Protocol: gatewayv1.TLSProtocolType, Hostname: new(gatewayv1.Hostname("*.dev.example.com")),
			TLS: &gatewayv1.ListenerTLSConfig{Mode: new(gatewayv1.TLSModePassthrough)},
		}}},
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version: "v1.38.0",
			Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
				ParentRef: lodiav1alpha1.ParentReference{Name: "shared", Namespace: ns, SectionName: "tls"},
				Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: "api.dev.example.com", Konnectivity: "konnectivity.dev.example.com", Tunnel: "tunnel.dev.example.com"},
			}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	return class, gateway, cp
}

func complete(cp *lodiav1alpha1.ControlPlane) bool {
	if cp.Status.Datastore.DesiredReplicas == nil || cp.Status.Snapshots == (lodiav1alpha1.SnapshotLocation{}) || cp.Status.CertificatesNotAfter == nil || cp.Status.Target == nil || cp.Status.Endpoint == (lodiav1alpha1.EndpointStatus{}) || cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && cp.Status.Endpoint.Tunnel == (lodiav1alpha1.HostPort{}) {
		return false
	}
	for conditionType := range conditionWriters {
		if inMode, ok := modeConditions[conditionType]; ok && !inMode(cp.Spec.Endpoint) {
			continue
		}
		if meta.FindStatusCondition(cp.Status.Conditions, conditionType) == nil {
			return false
		}
	}
	return cp.Status.Rehearsal != (lodiav1alpha1.RehearsalStatus{})
}

func statusOwners(obj metav1.Object) (map[string][]string, error) {
	owners := map[string][]string{}
	for _, entry := range obj.GetManagedFields() {
		if entry.Subresource != "status" || entry.FieldsV1 == nil {
			continue
		}
		var fields map[string]map[string]json.RawMessage
		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			return nil, err
		}
		for field, raw := range fields["f:status"] {
			name, ok := strings.CutPrefix(field, "f:")
			if !ok {
				continue
			}
			switch name {
			case "conditions":
				var conditions map[string]json.RawMessage
				if err := json.Unmarshal(raw, &conditions); err != nil {
					return nil, err
				}
				for key := range conditions {
					var condition struct{ Type string }
					if !strings.HasPrefix(key, "k:") || json.Unmarshal([]byte(strings.TrimPrefix(key, "k:")), &condition) != nil {
						continue
					}
					owners["conditions/"+condition.Type] = append(owners["conditions/"+condition.Type], entry.Manager)
				}
			case "endpoint":
				var addresses map[string]json.RawMessage
				if err := json.Unmarshal(raw, &addresses); err != nil {
					return nil, err
				}
				for key := range addresses {
					if address, ok := strings.CutPrefix(key, "f:"); ok {
						owners["endpoint."+address] = append(owners["endpoint."+address], entry.Manager)
					}
				}
			default:
				owners[name] = append(owners[name], entry.Manager)
			}
		}
	}
	for key := range owners {
		slices.Sort(owners[key])
	}
	return owners, nil
}

func start(t *testing.T) client.WithWatch {
	t.Helper()
	cfg, k8s := serve(t)
	run(t, cfg)
	return k8s
}

func serve(t *testing.T) (*rest.Config, client.WithWatch) {
	t.Helper()
	druid, err := druidtest.CRDs()
	if err != nil {
		t.Fatal(err)
	}
	gatewayAPI, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/gateway-api").Output()
	if err != nil {
		t.Fatal(err)
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "crds"), filepath.Join(strings.TrimSpace(string(gatewayAPI)), "config", "crd", "standard")},
		ErrorIfCRDPathMissing: true,
		CRDs:                  druid,
		UseExistingCluster:    new(false),
	}
	cfg, err := env.Start()
	t.Cleanup(func() { _ = env.Stop() })
	if err != nil {
		t.Fatal(err)
	}
	k8s, err := client.NewWithWatch(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	return cfg, k8s
}

func run(t *testing.T, cfg *rest.Config) func() {
	t.Helper()
	scheme := operator.Scheme()
	cache, err := operator.Cache(true, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	cache.ReaderFailOnMissingInformer = true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Cache: cache, Controller: config.Controller{SkipNameValidation: new(managers.Add(1) > 1)}})
	if err != nil {
		t.Fatal(err)
	}
	settings := operator.DefaultConfig()
	settings.Health.Period = metav1.Duration{Duration: time.Second}
	if _, err := operator.Setup(mgr, operator.Inputs{Config: settings, Version: "v0.0.0-test", SignerImage: "registry.example/lodia-signer:test", ExecImage: "registry.example/lodia-exec:test", EtcdDruidVersion: "v0.40.1", EtcdDruidNamespace: "etcd-druid", EtcdDruidDeployment: "etcd-druid", OperatorNamespace: "lodia-system", Served: operator.Served{GatewayAPI: true}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() { started <- mgr.Start(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-started; err != nil {
				t.Errorf("manager: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}
