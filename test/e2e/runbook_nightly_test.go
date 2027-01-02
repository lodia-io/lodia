// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && rotation

package e2e

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	keysPage      = "runbooks/ca-key.md"
	copiesPage    = "operate/ca-keys.md"
	clusterCAPage = "guides/rotate-cluster-ca.md"

	managementSnapshot = `
etcd=$(crictl ps --label io.kubernetes.pod.namespace=kube-system --name '^etcd$' --quiet)
crictl exec "$etcd" etcdctl --endpoints=https://127.0.0.1:2379 --cacert=/etc/kubernetes/pki/etcd/ca.crt \
  --cert=/etc/kubernetes/pki/etcd/server.crt --key=/etc/kubernetes/pki/etcd/server.key snapshot save /var/lib/etcd/yesterday.db
`
	managementRestore = `
etcd=$(crictl ps --label io.kubernetes.pod.namespace=kube-system --name '^etcd$' --quiet)
crictl exec "$etcd" etcdutl snapshot restore /var/lib/etcd/yesterday.db --data-dir /var/lib/etcd/yesterday \
  --bump-revision 1000000000 --mark-compacted \
  $(grep -oE -- '--(name|initial-cluster|initial-advertise-peer-urls)=.*' /etc/kubernetes/manifests/etcd.yaml)
mkdir /etc/kubernetes/stopped
mv /etc/kubernetes/manifests/*.yaml /etc/kubernetes/stopped/
while [ -n "$(crictl ps --label io.kubernetes.pod.namespace=kube-system --quiet --name '^(etcd|kube-apiserver|kube-controller-manager|kube-scheduler)$')" ]; do sleep 1; done
mv /var/lib/etcd/member /var/lib/etcd/today
mv /var/lib/etcd/yesterday/member /var/lib/etcd/member
mv /etc/kubernetes/stopped/*.yaml /etc/kubernetes/manifests/
`
)

func TestKeysLostUnderTwoNodes(t *testing.T) {
	var (
		k8s     client.WithWatch
		access  *tenantAccess
		nodes   []string
		joined  time.Time
		cluster *lodiav1alpha1.CredentialRotation
	)
	key := client.ObjectKey{Namespace: "team-lost-keys", Name: controlPlane}
	const class = "e2e-lost-keys"
	f := features.New("the kubelet signer lost with the bundle that trusts it, and then the key of the cluster CA, on kind, under two nodes, by the commands of the pages").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, class, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.Health = &lodiav1alpha1.Health{HoldControllerManager: new(false)}
			})
			return ctx
		}).
		Assess("the tenant turns Ready and two nodes join it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			nodes = joinNodes(ctx, t, cfg, k8s, key, access, 2)
			joined = time.Now()
			return ctx
		}).
		Assess("client-ca and the kubelet signer lost: a debug container of a running API server pod still has the bundle, and with that put back both nodes stay Ready and keep their certificates", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			scaleLodia(ctx, t, k8s, 0)
			for _, name := range []lodiav1alpha1.Secret{lodiav1alpha1.ClientCASecret, lodiav1alpha1.KubeletSignerSecret} {
				if err := k8s.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: name.Name(key.Name)}}); err != nil {
					t.Fatal(err)
				}
			}
			scaleLodia(ctx, t, k8s, 2)
			certificatesRead(ctx, t, k8s, key, metav1.ConditionFalse)
			dir, run := shellFolder(t, cfg)
			const fromAPod = "encryption-config and sa-keys"
			if err := os.WriteFile(filepath.Join(dir, "read.json"), []byte(pageBlocks(t, key, keysPage, fromAPod, "json")[0]), 0o600); err != nil {
				t.Fatal(err)
			}
			run(ctx, strings.ReplaceAll(pageBlocks(t, key, keysPage, fromAPod, "sh")[0], "image=busybox", "image=mirror.gcr.io/library/busybox"))
			run(ctx, pageBlocks(t, key, keysPage, "Put a Secret back", "sh")[0]+pageBlocks(t, key, keysPage, "client-ca, together with the kubelet signer", "sh")[0])
			until(ctx, t, 8*time.Minute, "CertificatesReady is True", func(ctx context.Context) error {
				_, err := conditionAt(ctx, k8s, key, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
				return err
			})
			for _, node := range nodes {
				if err := readsItsNode(ctx, asKubelet(ctx, t, access, node), node); err != nil {
					t.Errorf("the certificate of %s from before the loss is answered %v", node, err)
				}
			}
			stayedReady(ctx, t, access, nodes, joined)
			return ctx
		}).
		Assess("the key of the cluster CA lost and replaced: in the grace the guide's script has one of the nodes trust the new CA, and its loop names that CA beside this node alone", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationPolicyInForce(ctx, t, k8s)
			losesASecret(ctx, t, k8s, key, "cakey-cluster")
			cluster = createRotation(ctx, t, k8s, key, "cluster-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClusterCA, IfLost: lodiav1alpha1.IfLostReplace})
			rotationReads(ctx, t, k8s, cluster, lodiav1alpha1.ReasonPrepared, 40*time.Minute)
			out, err := docker(ctx, "exec", nodes[1], "bash", "-euo", "pipefail", "-c", pageBlocks(t, key, clusterCAPage, "A machine that cannot be replaced", "sh")[0])
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("the guide's script on %s: %s", nodes[1], out)
			if err := access.client.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(metav1.NamespaceSystem), client.MatchingFields{"spec.nodeName": nodes[1]}); err != nil {
				t.Fatal(err)
			}
			waitForNode(ctx, t, access, nodes[1])
			stayedReady(ctx, t, access, nodes, joined)
			dir, run := shellFolder(t, cfg)
			if err := clientcmd.WriteToFile(access.kubeconfig, filepath.Join(dir, key.Name+".kubeconfig")); err != nil {
				t.Fatal(err)
			}
			printed := func(ctx context.Context, block string) string {
				t.Helper()
				run(ctx, "{"+block+"} > printed\n")
				content, err := os.ReadFile(filepath.Join(dir, "printed"))
				if err != nil {
					t.Fatal(err)
				}
				return string(content)
			}
			asks := pageBlocks(t, key, clusterCAPage, "Which nodes still trust the old CA", "sh")
			renewed := regexp.MustCompile("cluster-ca@[0-9]+").FindString(printed(ctx, asks[1]))
			until(ctx, t, time.Minute, "the guide's loop names the new cluster CA, "+renewed+", beside "+nodes[1]+", and only an old one beside "+nodes[0], func(ctx context.Context) error {
				trusted := printed(ctx, asks[0])
				for i, name := range nodes {
					node := &corev1.Node{}
					if err := access.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
						return err
					}
					at := slices.IndexFunc(node.Status.Addresses, func(a corev1.NodeAddress) bool { return a.Type == corev1.NodeInternalIP })
					address := node.Status.Addresses[at].Address
					line := regexp.MustCompile("(?m)^" + regexp.QuoteMeta(address) + " .*cluster-ca@.*$").FindString(trusted)
					if line == "" || strings.Contains(line, renewed) != (i == 1) {
						return fmt.Errorf("%s is at %s, and the loop says\n%s", name, address, trusted)
					}
				}
				return nil
			})
			return ctx
		}).
		Assess("Completed once gracePeriodSeconds is 0: the node that still trusts the old CA alone is not Ready any more, the other one stayed Ready, and the first joins again", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			patch := client.MergeFrom(cluster.DeepCopy())
			cluster.Spec.GracePeriodSeconds = new(int64)
			if err := k8s.Patch(ctx, cluster, patch); err != nil {
				t.Fatal(err)
			}
			rotationReads(ctx, t, k8s, cluster, lodiav1alpha1.ReasonCompleted, 30*time.Minute)
			access = openTenant(ctx, t, k8s, key)
			notReadyAnyMore(ctx, t, access, nodes[0])
			stayedReady(ctx, t, access, nodes[1:], joined)
			joinAgain(ctx, t, k8s, key, access, nodes[0])
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func TestTheManagementClusterFromYesterday(t *testing.T) {
	var (
		k8s              client.WithWatch
		access           *tenantAccess
		node             string
		kubelet          *rest.Config
		ofOldKey, newest string
		saKey            *lodiav1alpha1.CredentialRotation
		today            map[lodiav1alpha1.Secret]*corev1.Secret
		run              func(context.Context, string)
	)
	key := client.ObjectKey{Namespace: "team-yesterday", Name: controlPlane}
	const class = "e2e-yesterday"
	rotated := []lodiav1alpha1.Secret{lodiav1alpha1.KubeletSignerSecret, lodiav1alpha1.ServiceAccountKeysSecret}
	f := features.New("the etcd of the management cluster comes back from a snapshot of before two rotations, on kind, and the page's commands bring the newest keys back").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			_, run = shellFolder(t, cfg)
			createTenant(ctx, t, k8s, key, class, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.Health = &lodiav1alpha1.Health{HoldControllerManager: new(false)}
			})
			return ctx
		}).
		Assess("the tenant turns Ready, a node joins it, and the snapshot is taken in a rotation of the ServiceAccount key that its grace of a day holds open", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			create(ctx, t, access.client, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: tokenLoop}})
			ofOldKey = loopToken(ctx, t, access)
			rotationPolicyInForce(ctx, t, k8s)
			saKey = createRotation(ctx, t, k8s, key, "serviceaccount-key", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialServiceAccountKey, GracePeriodSeconds: new(int64(24 * 60 * 60))})
			rotationReads(ctx, t, k8s, saKey, lodiav1alpha1.ReasonPreparing, time.Minute)
			onTheManagementNode(ctx, t, cfg, managementSnapshot)
			return ctx
		}).
		Assess("once that grace is 0, that rotation and one of the kubelet signer with no grace are Completed, the node has joined again, and the newest keys are copied", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			patch := client.MergeFrom(saKey.DeepCopy())
			saKey.Spec.GracePeriodSeconds = new(int64)
			if err := k8s.Patch(ctx, saKey, patch); err != nil {
				t.Fatal(err)
			}
			signer := createRotation(ctx, t, k8s, key, "kubelet-signer", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialKubeletSigner, GracePeriodSeconds: new(int64)})
			for _, o := range []*lodiav1alpha1.CredentialRotation{saKey, signer} {
				rotationReads(ctx, t, k8s, o, lodiav1alpha1.ReasonCompleted, 20*time.Minute)
			}
			joinAgain(ctx, t, k8s, key, access, node)
			kubelet, newest = asKubelet(ctx, t, access, node), loopToken(ctx, t, access)
			run(ctx, pageBlocks(t, key, copiesPage, "Copy them", "sh")[0])
			today = secretsNamed(ctx, t, k8s, key, rotated)
			return ctx
		}).
		Assess("with the snapshot back Lodia begins another rotation of the signer, and the tenant refuses the node, whose certificate is of the newest one", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			onTheManagementNode(ctx, t, cfg, managementRestore)
			again := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: "kubelet-signer-again"}, Spec: lodiav1alpha1.CredentialRotationSpec{
				ControlPlaneRef: saKey.Spec.ControlPlaneRef, Credential: lodiav1alpha1.RotationCredentialKubeletSigner, RequestedBy: saKey.Spec.RequestedBy,
			}}
			until(ctx, t, 5*time.Minute, "the management cluster answers again, and takes a rotation that the snapshot lacks", func(ctx context.Context) error {
				return client.IgnoreAlreadyExists(k8s.Create(ctx, again.DeepCopy()))
			})
			rotationReads(ctx, t, k8s, again, lodiav1alpha1.ReasonPreparing, 5*time.Minute)
			run(ctx, pageBlocks(t, key, copiesPage, "The management cluster itself", "sh")[0])
			for name, s := range secretsNamed(ctx, t, k8s, key, rotated) {
				if maps.EqualFunc(s.Data, today[name].Data, slices.Equal) {
					t.Fatalf("%s is the newest one in the snapshot of before its rotation", s.Name)
				}
			}
			open := &lodiav1alpha1.CredentialRotation{}
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(saKey), open); err != nil {
				t.Fatal(err)
			}
			if c := meta.FindStatusCondition(open.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionFalse {
				t.Fatalf("in the snapshot the rotation of the ServiceAccount key is %+v, want it under way", c)
			}
			until(ctx, t, 10*time.Minute, "the tenant refuses the certificate of "+node, func(ctx context.Context) error {
				if err := readsItsNode(ctx, kubelet, node); !apierrors.IsUnauthorized(err) {
					return fmt.Errorf("it is answered %w", errors.Join(err, errors.New("not with 401 Unauthorized")))
				}
				return nil
			})
			return ctx
		}).
		Assess("once the page's commands have run, the tenant is Ready with the newest keys and the node with it, a token of the old key is refused and one of the newest answered", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			steps := pageBlocks(t, key, copiesPage, "The management cluster itself", "sh")
			run(ctx, pageBlocks(t, key, keysPage, "Put a Secret back", "sh")[0]+steps[1]+steps[2])
			until(ctx, t, 15*time.Minute, "the tenant answers the certificate of "+node+" and a token of the newest key, and refuses one of the old key", func(ctx context.Context) error {
				if err := errors.Join(readsItsNode(ctx, kubelet, node), signsIn(ctx, access, newest)); err != nil {
					return err
				}
				if err := signsIn(ctx, access, ofOldKey); !apierrors.IsUnauthorized(err) {
					return fmt.Errorf("a token of the old key is answered %w", errors.Join(err, errors.New("not with 401 Unauthorized")))
				}
				return nil
			})
			waitForNode(ctx, t, access, node)
			until(ctx, t, 10*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			rotationReads(ctx, t, k8s, saKey, lodiav1alpha1.ReasonCompleted, 10*time.Minute)
			if s := secretsNamed(ctx, t, k8s, key, rotated)[lodiav1alpha1.ServiceAccountKeysSecret]; !maps.EqualFunc(s.Data, today[lodiav1alpha1.ServiceAccountKeysSecret].Data, slices.Equal) {
				t.Errorf("%s has other keys than the newest copy", s.Name)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func pageBlocks(t *testing.T, key client.ObjectKey, page, heading, language string) []string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(root, "docs", page))
	if err != nil {
		t.Fatal(err)
	}
	section := regexp.MustCompile("(?s)\n###? " + regexp.QuoteMeta(heading) + "\n(.*?)(?:\n###? |$)").Find(content)
	var blocks []string
	for _, b := range regexp.MustCompile("(?s)\n( *)```"+language+"(\n.*?\n) *```\n").FindAllSubmatch(section, -1) {
		blocks = append(blocks, strings.NewReplacer("team-a", key.Namespace, "prod-eu", key.Name).Replace(strings.ReplaceAll(string(b[2]), "\n"+string(b[1]), "\n")))
	}
	if len(blocks) == 0 {
		t.Fatalf("docs/%s has no block of %s under %q", page, language, heading)
	}
	return blocks
}

func shellFolder(t *testing.T, cfg *envconf.Config) (dir string, run func(ctx context.Context, script string)) {
	t.Helper()
	dir = t.TempDir()
	return dir, func(ctx context.Context, script string) {
		t.Helper()
		shell := exec.CommandContext(ctx, "bash", "-c", "set -euxo pipefail\n"+script)
		shell.Dir, shell.Env = dir, append(os.Environ(), "KUBECONFIG="+cfg.KubeconfigFile())
		if out, err := shell.CombinedOutput(); err != nil {
			t.Fatalf("the page's commands stopped: %v\n%s", err, out)
		}
	}
}

func onTheManagementNode(ctx context.Context, t *testing.T, cfg *envconf.Config, script string) {
	t.Helper()
	cluster, err := kindCluster(cfg.KubeconfigFile())
	if err != nil {
		t.Fatal(err)
	}
	out, err := docker(ctx, "exec", cluster+"-control-plane", "bash", "-euxo", "pipefail", "-c", script)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("on the node of the management cluster:\n%s", out)
}

func scaleLodia(ctx context.Context, t *testing.T, k8s client.Client, replicas int) {
	t.Helper()
	lodia := operatorDeployment(ctx, t, k8s)
	patch := client.MergeFrom(lodia.DeepCopy())
	lodia.Spec.Replicas = new(int32(replicas))
	if err := k8s.Patch(ctx, lodia, patch); err != nil {
		t.Fatal(err)
	}
	until(ctx, t, 2*time.Minute, fmt.Sprintf("Lodia has %d pods", replicas), func(ctx context.Context) error {
		pods := &corev1.PodList{}
		if err := k8s.List(ctx, pods, client.InNamespace(operatorNamespace), client.MatchingLabels(lodia.Spec.Selector.MatchLabels)); err != nil {
			return err
		}
		if len(pods.Items) != replicas {
			return fmt.Errorf("it has %d", len(pods.Items))
		}
		return nil
	})
}

func secretsNamed(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, names []lodiav1alpha1.Secret) map[lodiav1alpha1.Secret]*corev1.Secret {
	t.Helper()
	of := map[lodiav1alpha1.Secret]*corev1.Secret{}
	for _, name := range names {
		of[name] = &corev1.Secret{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name.Name(key.Name)}, of[name]); err != nil {
			t.Fatal(err)
		}
	}
	return of
}

func notReadyAnyMore(ctx context.Context, t *testing.T, access *tenantAccess, name string) {
	t.Helper()
	until(ctx, t, 3*time.Minute, "node "+name+" is not Ready any more", func(ctx context.Context) error {
		node := &corev1.Node{}
		if err := access.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
			return err
		}
		if slices.ContainsFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool {
			return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
		}) {
			return errors.New("it is still Ready")
		}
		return nil
	})
}
