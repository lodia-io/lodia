// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && upgrade

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/distribution/reference"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/kind/pkg/apis/config/defaults"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/versions"
)

const highAvailabilityClass = "e2e-upgrade-ha"

const nodeImage135 = "kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0"

func TestMinorUpgradeChain(t *testing.T) {
	const (
		from  = "v1.35.8"
		to    = "v1.37.1"
		class = "e2e-upgrade-chain"
	)
	var (
		k8s     client.WithWatch
		access  *tenantAccess
		upgrade *watchedUpgrade
	)
	key := client.ObjectKey{Namespace: "team-upgrade-chain", Name: controlPlane}
	through, ok := versions.Latest("1.36")
	if !ok {
		t.Fatal("the table has no latest of 1.36")
	}
	f := features.New("nightly on kind: a chain of two minors through the table's latest, a Backup before each").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			startStore(ctx, t, k8s)
			createStoreTenant(ctx, t, k8s, key, class, from)
			nodeImage = nodeImage135
			return ctx
		}).
		Assess("the tenant is Ready at the first minor and a node of that minor joins", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			node := joinNode(ctx, t, cfg, k8s, key, access, bootstrapToken(ctx, t, access.client), 1)
			installCNI(ctx, t, access, node)
			waitForNode(ctx, t, access, node)
			waitForAgents(ctx, t, access, 1)
			upgrade = watchUpgrade(ctx, t, k8s, key)
			return ctx
		}).
		Assess("the first minor step ends at the table's latest of 1.36, through its own Backup", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			setVersionTo(ctx, t, k8s, key, to)
			expectBackupCompleted(ctx, t, k8s, key, "1.36", from, through, upgrade)
			until(ctx, t, 10*time.Minute, "every part reports "+through, func(ctx context.Context) error {
				cp := &lodiav1alpha1.ControlPlane{}
				if err := k8s.Get(ctx, key, cp); err != nil {
					return err
				}
				c := cp.Status.Components
				if c == nil || cp.Status.Addons == nil ||
					c.APIServer.Version != through || c.ControllerManager.Version != through || c.Scheduler.Version != through || cp.Status.Addons.Version != through {
					return fmt.Errorf("components %+v, addons %+v", c, cp.Status.Addons)
				}
				return nil
			})
			nodeImage = nodeImage136
			addNode(ctx, t, cfg, k8s, key, access, 2)
			return ctx
		}).
		Assess("the second minor step ends at spec.version, through its own Backup, and a node of the last minor joins", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			expectBackupCompleted(ctx, t, k8s, key, "1.37", through, to, upgrade)
			until(ctx, t, 10*time.Minute, "the upgrade ends at "+to, func(ctx context.Context) error {
				return upgradeEnded(ctx, k8s, key, to)
			})
			nodeImage = defaults.Image
			addNode(ctx, t, cfg, k8s, key, access, 3)
			upgrade.check(t)
			for name, want := range map[string]string{
				fmt.Sprintf("%s-tenant-node-1", clusterName(t, cfg)): from,
				fmt.Sprintf("%s-tenant-node-2", clusterName(t, cfg)): "v1.36.4",
			} {
				node := &corev1.Node{}
				if err := access.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
					t.Fatal(err)
				}
				if got := node.Status.NodeInfo.KubeletVersion; got != want {
					t.Errorf("node %s runs kubelet %s, want it kept at %s", name, got, want)
				}
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if upgrade != nil {
				upgrade.stop()
			}
			closeStoreTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func addNode(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess, i int) {
	t.Helper()
	node := joinNode(ctx, t, cfg, k8s, key, access, bootstrapToken(ctx, t, access.client), i)
	waitForNode(ctx, t, access, node)
	waitForAgents(ctx, t, access, i)
}

func clusterName(t *testing.T, cfg *envconf.Config) string {
	t.Helper()
	name, err := kindCluster(cfg.KubeconfigFile())
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func TestHighAvailabilityUpgrade(t *testing.T) {
	const (
		from  = upgradeFrom
		to    = upgradeTo
		class = highAvailabilityClass
	)
	var (
		k8s     client.WithWatch
		access  *tenantAccess
		node    string
		loop    reference.NamedTagged
		loops   []apiLoopRun
		before  []loopCounts
		upgrade *watchedUpgrade
	)
	key := client.ObjectKey{Namespace: "team-upgrade-ha", Name: controlPlane}
	f := features.New("nightly on kind: a minor upgrade of a highly available tenant under three loops").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			startStore(ctx, t, k8s)
			createStoreTenant(ctx, t, k8s, key, class, from, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
			})
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			loop = image
			nodeImage = nodeImage136
			return ctx
		}).
		Assess("the tenant is Ready and a node joins", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 8*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			return ctx
		}).
		Assess("a Backup created as its class moves to another prefix is Ready, with files in its place", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			class := &lodiav1alpha1.DatastoreClass{}
			if err := k8s.Get(ctx, client.ObjectKey{Name: highAvailabilityClass}, class); err != nil {
				t.Fatal(err)
			}
			patch := client.MergeFrom(class.DeepCopy())
			class.Spec.Backup.Store.Prefix = "e2e-moved"
			if err := k8s.Patch(ctx, class, patch); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 3*time.Minute, "the Etcd names the new prefix", func(ctx context.Context) error {
				etcd := &druidv1alpha1.Etcd{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, etcd); err != nil {
					return err
				}
				if store := etcd.Spec.Backup.Store; store == nil || !strings.HasPrefix(store.Prefix, "e2e-moved/") {
					return fmt.Errorf("the Etcd's store is %+v", store)
				}
				return nil
			})
			backup := &lodiav1alpha1.Backup{
				ObjectMeta: metav1.ObjectMeta{Name: "moving", Namespace: key.Namespace},
				Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: key.Name}},
			}
			create(ctx, t, k8s, backup)
			until(ctx, t, 15*time.Minute, "the Backup is Ready, restored by its Job", func(ctx context.Context) error {
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(backup), backup); err != nil {
					return err
				}
				if c := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonCompleted || !strings.Contains(c.Message, "restored by Job") {
					return fmt.Errorf("Ready is %+v", c)
				}
				return nil
			})
			logs := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
			prefix := backup.Status.Snapshots.Prefix
			objects := strings.Fields(string(awsOutput(ctx, t, k8s, logs, "list-moving", "s3api", "list-objects-v2", "--bucket", s3Bucket, "--prefix", prefix+"/", "--query", "Contents[].Key", "--output", "text")))
			if !strings.HasPrefix(prefix, "e2e-moved/") || !slices.ContainsFunc(objects, func(key string) bool { return strings.HasPrefix(path.Base(key), "Full-") }) {
				t.Errorf("the Backup's place %s holds %v, want a full snapshot under the new prefix", prefix, objects)
			}
			until(ctx, t, 10*time.Minute, "every etcd member rolled to the new prefix", func(ctx context.Context) error {
				sts := &appsv1.StatefulSet{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, sts); err != nil {
					return err
				}
				if s, want := sts.Status, ptr.Deref(sts.Spec.Replicas, 1); s.ObservedGeneration < sts.Generation || s.CurrentRevision != s.UpdateRevision || s.UpdatedReplicas != want || s.ReadyReplicas != want {
					return fmt.Errorf("StatefulSet %s is at %+v", sts.Name, s)
				}
				return nil
			})
			return ctx
		}).
		Assess("the loops run", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			loops = startLoops(ctx, t, cfg, k8s, access, key, node, loop)
			before = readLoops(ctx, t, "every loop answers on new and reused connections", loops)
			upgrade = watchUpgrade(ctx, t, k8s, key)
			return ctx
		}).
		Assess("every etcd member takes a full snapshot, or has the leader take it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			etcd := &druidv1alpha1.Etcd{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, etcd); err != nil {
				t.Fatal(err)
			}
			ca := &corev1.Secret{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: etcd.Spec.Backup.TLS.TLSCASecretRef.Name}, ca); err != nil {
				t.Fatal(err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(ca.Data[lodiav1alpha1.CACertKey]) {
				t.Fatal("no etcd CA certificate")
			}
			caller := &http.Client{Timeout: time.Minute, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}
			for _, name := range druidv1alpha1.GetAllPodNames(etcd.ObjectMeta, etcd.Spec.Replicas) {
				member := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: name}}
				sidecar, stop := forward(t, cfg.Client().RESTConfig(), member, 8080)
				if status := httpStatus(ctx, t, caller, http.MethodPost, "https://"+sidecar+"/snapshot/full"); status != http.StatusOK {
					t.Errorf("the sidecar of %s answers %d to a request for a full snapshot", name, status)
				}
				stop()
			}
			return ctx
		}).
		Assess("the upgrade ends with every part at the new version and no loop lost a request", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			older := apiServerPods(ctx, t, k8s, key)
			setVersionTo(ctx, t, k8s, key, to)
			expectBackupCompleted(ctx, t, k8s, key, "1.37", from, to, upgrade)
			until(ctx, t, 15*time.Minute, "the upgrade ends at "+to, func(ctx context.Context) error {
				return upgradeEnded(ctx, k8s, key, to)
			})
			after, logs := readLoopsPast(ctx, t, time.Now(), loops)
			checkLoops(t, loops, before, after, logs)
			gatesExited(ctx, t, cfg, k8s, key, older)
			stopLoops(ctx, t, loops)
			upgrade.check(t)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if upgrade != nil {
				upgrade.stop()
			}
			closeStoreTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
