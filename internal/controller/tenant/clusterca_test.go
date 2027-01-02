// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/certs"
)

const clusterInfoEntry = "ConfigMap kube-public/cluster-info"

func clusterBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane) ([]byte, time.Time) {
	t.Helper()
	s := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-ca-bundle")
	stamp, err := time.Parse(time.RFC3339, s.Annotations[lodiav1alpha1.RestartTimeAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	return s.Data[lodiav1alpha1.CACertKey], stamp
}

func addAClusterCA(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) ([]byte, time.Time) {
	t.Helper()
	s := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-ca-bundle")
	added, err := certs.Bundle(stranger(t, name))
	if err != nil {
		t.Fatal(err)
	}
	_, stamp := clusterBundle(t, cp)
	s.Data[lodiav1alpha1.CACertKey] = append(added, s.Data[lodiav1alpha1.CACertKey]...)
	s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = stamp.Add(time.Hour).Format(time.RFC3339)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	return clusterBundle(t, cp)
}

func publishRootCA(t *testing.T, admin *tenantClient, bundle []byte) {
	t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "kube-root-ca.crt"}, Data: map[string]string{corev1.ServiceAccountRootCAKey: string(bundle)}}
	err := admin.Create(t.Context(), cm)
	if apierrors.IsAlreadyExists(err) {
		err = admin.Update(t.Context(), cm)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func reportControllerManagerRolledFor(t *testing.T, cp *lodiav1alpha1.ControlPlane, stamp time.Time) {
	t.Helper()
	applyStatus(t, cp, "test/components", map[string]any{"components": map[string]any{"controllerManager": map[string]any{
		"desiredReplicas": int64(1), "readyReplicas": int64(1), "restartTime": stamp.UTC().Format(time.RFC3339),
	}}})
}

func moveEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatus(t, cp, "test/endpoint", map[string]any{"endpoint": map[string]any{
		"apiServer": map[string]any{"host": "203.0.113.77", "port": int64(31443)}, "konnectivity": map[string]any{"host": "203.0.113.77", "port": int64(31132)}, "inCluster": map[string]any{"host": "10.96.0.77", "port": int64(443)},
	}})
}

func joinsWith(t *testing.T, admin *tenantClient) []byte {
	t.Helper()
	info, err := clientcmd.Load([]byte(get(t, admin, &corev1.ConfigMap{}, metav1.NamespacePublic, "cluster-info").Data["kubeconfig"]))
	if err != nil || info.Clusters[""] == nil {
		t.Fatalf("cluster-info holds %+v: %v", info, err)
	}
	return info.Clusters[""].CertificateAuthorityData
}

func expectClusterCATime(t *testing.T, cp *lodiav1alpha1.ControlPlane, when string, want time.Time) {
	t.Helper()
	refresh(t, cp)
	got := time.Time{}
	if a := cp.Status.Addons; a != nil && a.ClusterCATime != nil {
		got = a.ClusterCATime.Time
	}
	if !got.Equal(want) {
		t.Errorf("%s status.addons.clusterCATime is %s, want %s", when, got, want)
	}
}

func TestTheClusterCAsTimeFollowsTheTenantsOwnCopies(t *testing.T) {
	t.Parallel()
	cp, admin, r := boundTenant(t, "tenant-cluster-ca")
	pass := func(when string, bundle []byte, want time.Time) {
		t.Helper()
		if err := passWith(t, r, cp); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(joinsWith(t, admin), bundle) {
			t.Errorf("%s a join is told another bundle than it should be", when)
		}
		expectClusterCATime(t, cp, when, want)
	}
	first, stamp := clusterBundle(t, cp)
	publishRootCA(t, admin, first)
	pass("before the controller manager has restarted for the bundle", first, time.Time{})
	reportControllerManagerRolledFor(t, cp, stamp)
	pass("once cluster-info and the kube-root-ca.crt of kube-system hold the bundle", first, stamp)

	second, next := addAClusterCA(t, cp, "cluster-ca@1")
	pass("while the controller manager runs with the bundle before", first, stamp)
	reportControllerManagerRolledFor(t, cp, next)
	pass("while kube-root-ca.crt holds the bundle before", first, stamp)
	publishRootCA(t, admin, second)
	pass("once kube-root-ca.crt holds the second bundle", second, next)

	refuseConfigMapIn(t, admin, metav1.NamespacePublic, "cluster-info")
	third, last := addAClusterCA(t, cp, "cluster-ca@2")
	publishRootCA(t, admin, third)
	reportControllerManagerRolledFor(t, cp, last)
	if err := passWith(t, r, cp); err == nil {
		t.Error("a pass whose write of cluster-info is refused succeeded")
	}
	expectClusterCATime(t, cp, "while the tenant refuses cluster-info", next)
}

func TestAClusterInfoThatMovesOrIsLostHasTheNewClusterCAAtOnce(t *testing.T) {
	t.Parallel()
	cp, admin, r := boundTenant(t, "tenant-cluster-ca-moves")
	_, stamp := clusterBundle(t, cp)
	reportControllerManagerRolledFor(t, cp, stamp)
	bundle, _ := addAClusterCA(t, cp, "cluster-ca@1")
	for _, c := range []struct {
		name, server string
		change       func()
	}{
		{"lost", serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig"), func() { deleteObject(t, admin, "ConfigMap kube-public/cluster-info") }},
		{"of another endpoint", "[https://203.0.113.77:31443]", func() {
			moveEndpoint(t, cp)
			bundle, _ = addAClusterCA(t, cp, "cluster-ca@2")
		}},
	} {
		c.change()
		if err := passWith(t, r, cp); err != nil {
			t.Fatal(err)
		}
		if at := serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig"); at != c.server || !bytes.Equal(joinsWith(t, admin), bundle) {
			t.Errorf("a cluster-info that was %s leads to %s, and has the new bundle: %t, want %s and it", c.name, at, bytes.Equal(joinsWith(t, admin), bundle), c.server)
		}
	}
}

func TestAClusterInfoKeepsItsBundleAlsoWhileTheTenantRefusesAnotherAddon(t *testing.T) {
	t.Parallel()
	cp, admin, r := boundTenant(t, "tenant-cluster-ca-refusing")
	first, stamp := clusterBundle(t, cp)
	publishRootCA(t, admin, first)
	reportControllerManagerRolledFor(t, cp, stamp)
	refuseConfigMapIn(t, admin, metav1.NamespaceSystem, "kube-proxy")
	moveEndpoint(t, cp)
	pass := func(when string) {
		t.Helper()
		if err := passWith(t, r, cp); !apistatus.Refused(err) {
			t.Fatalf("%s a pass whose kube-proxy is refused returned %v", when, err)
		}
		if at := serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig"); at != "[https://203.0.113.77:31443]" || !bytes.Equal(joinsWith(t, admin), first) {
			t.Errorf("%s cluster-info leads to %s, and has the bundle before: %t, want https://203.0.113.77:31443 and it", when, at, bytes.Equal(joinsWith(t, admin), first))
		}
	}
	pass("after the endpoint has moved")
	addAClusterCA(t, cp, "cluster-ca@1")
	pass("while the controller manager runs with the bundle before")
}

func TestAHeldTenantIsToldANewClusterCAAndNothingElse(t *testing.T) {
	t.Parallel()
	cp, admin := heldTenant(t, "tenant-held-cluster-ca")
	_, stamp := clusterBundle(t, cp)
	moveEndpoint(t, cp)
	at := serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig")
	listed := inventoryOf(t, admin)
	before := resourceVersions(t, admin, listed)
	reportControllerManagerRolledFor(t, cp, stamp)
	heldPass(t, cp)
	if after := resourceVersions(t, admin, listed); after[clusterInfoEntry] != before[clusterInfoEntry] {
		t.Error("a held pass wrote the cluster-info that holds the bundle")
	}

	bundle, next := addAClusterCA(t, cp, "cluster-ca@1")
	publishRootCA(t, admin, bundle)
	heldPass(t, cp)
	if after := resourceVersions(t, admin, listed); after[clusterInfoEntry] != before[clusterInfoEntry] {
		t.Error("a held pass wrote cluster-info while the controller manager runs with the bundle before")
	}
	expectClusterCATime(t, cp, "while the controller manager runs with the bundle before", time.Time{})
	reportControllerManagerRolledFor(t, cp, next)
	heldPass(t, cp)
	if !bytes.Equal(joinsWith(t, admin), bundle) {
		t.Error("the cluster-info of a held tenant lacks the new cluster CA")
	}
	if to := serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig"); to != at {
		t.Errorf("a held pass moved the endpoint of cluster-info from %s to %s", at, to)
	}
	after := resourceVersions(t, admin, listed)
	for _, entry := range slices.DeleteFunc(listed, func(entry string) bool { return entry == clusterInfoEntry }) {
		if after[entry] != before[entry] {
			t.Errorf("the pass that brought the new cluster CA wrote %s, too", entry)
		}
	}
	expectClusterCATime(t, cp, "once cluster-info and the kube-root-ca.crt of kube-system of a held tenant hold the bundle", next)
}

func TestAHeldPassLeavesClusterInfoLeadingWhereItDoes(t *testing.T) {
	t.Parallel()
	const moved = "[https://203.0.113.77:31443]"
	cp, admin, r := boundTenant(t, "tenant-held-moved")
	first, stamp := clusterBundle(t, cp)
	publishRootCA(t, admin, first)
	reportControllerManagerRolledFor(t, cp, stamp)
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	refuseConfigMapIn(t, admin, metav1.NamespaceSystem, "kube-proxy")
	moveEndpoint(t, cp)
	if err := passWith(t, r, cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose kube-proxy is refused returned %v", err)
	}
	setTarget(t, cp, version, previous)
	held := func(when string, bundle []byte) {
		t.Helper()
		if err := passWith(t, r, cp); !apistatus.Refused(err) {
			t.Fatalf("%s a held pass whose kube-proxy would be refused returned %v", when, err)
		}
		if at := serverOf(t, admin, metav1.NamespacePublic, "cluster-info", "kubeconfig"); at != moved || !bytes.Equal(joinsWith(t, admin), bundle) {
			t.Errorf("%s cluster-info leads to %s, and has the bundle: %t, want %s and it", when, at, bytes.Equal(joinsWith(t, admin), bundle), moved)
		}
	}
	held("with the endpoint moved before the hold", first)
	second, next := addAClusterCA(t, cp, "cluster-ca@1")
	publishRootCA(t, admin, second)
	reportControllerManagerRolledFor(t, cp, next)
	held("with a new cluster CA, too,", second)
}

func TestAHeldPassWritesNoServerThatItReadInClusterInfo(t *testing.T) {
	t.Parallel()
	cp, admin, r := boundTenant(t, "tenant-held-edited")
	stored := func() *corev1.ConfigMap {
		return get(t, admin, &corev1.ConfigMap{}, metav1.NamespacePublic, "cluster-info")
	}
	old := stored().Data["kubeconfig"]
	moveEndpoint(t, cp)
	if err := passWith(t, r, cp); err != nil {
		t.Fatal(err)
	}
	setTarget(t, cp, version, previous)
	moved := stored().Data["kubeconfig"]
	for name, edited := range map[string]string{
		"with its server in quotes": strings.Replace(moved, "https://203.0.113.77:31443", `"https://203.0.113.77:31443"`, 1),
		"without a kubeconfig":      "",
		"of a server that is gone":  old,
	} {
		info := stored()
		if info.Data["kubeconfig"] = edited; edited == moved {
			t.Fatalf("a cluster-info %s is no other than Lodia's own:\n%s", name, moved)
		}
		if err := admin.Update(t.Context(), info); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := passWith(t, r, cp); err != nil {
				t.Fatal(err)
			}
			if after := stored().Data["kubeconfig"]; after != moved {
				t.Errorf("a held pass over a cluster-info %s leaves\n%s\nwant\n%s", name, after, moved)
			}
		}
	}
}

func TestAHeldTenantThatRefusesTheNewClusterCASaysSo(t *testing.T) {
	t.Parallel()
	cp, admin := heldTenant(t, "tenant-held-cluster-ca-refused")
	refuseConfigMapIn(t, admin, metav1.NamespacePublic, "cluster-info")
	bundle, next := addAClusterCA(t, cp, "cluster-ca@1")
	publishRootCA(t, admin, bundle)
	reportControllerManagerRolledFor(t, cp, next)
	expectHeldRefusal(t, cp, clusterInfoEntry)
}

func expectHeldRefusal(t *testing.T, cp *lodiav1alpha1.ControlPlane, entry string) {
	t.Helper()
	for pass := range 3 {
		if err := passWith(t, runningOperator(), cp); !apistatus.Refused(err) {
			t.Errorf("held pass %d, whose write of %s is refused, returned %v", pass+1, entry, err)
		}
		if c := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || !strings.HasPrefix(c.Message, entry+" is refused by the tenant's API server: ") || strings.Count(c.Message, entry) != 1 {
			t.Errorf("after held pass %d AddonsApplied is %s %s: %q, want True Refused, naming %s once", pass+1, c.Status, c.Reason, c.Message, entry)
		}
	}
}
