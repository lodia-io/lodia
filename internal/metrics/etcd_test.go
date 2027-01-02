// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package metrics_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/metrics"
)

func etcdOf(cp *lodiav1alpha1.ControlPlane, quota string) *appsv1.StatefulSet {
	set, err := etcd.StatefulSet(etcd.Inputs{ControlPlane: cp, Generation: 1, Members: 1, Class: &lodiav1alpha1.DatastoreClass{Spec: lodiav1alpha1.DatastoreClassSpec{
		Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("32Gi")},
		Etcd:    &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse(quota))},
	}}})
	if err != nil {
		panic(err)
	}
	return set
}

func goldenEtcds(tenants []client.Object) []client.Object {
	var out []client.Object
	for _, obj := range tenants {
		cp := obj.(*lodiav1alpha1.ControlPlane)
		var set *appsv1.StatefulSet
		switch cp.Name {
		case "edge":
			set = etcdOf(cp, "8Gi")
		case "failed":
			set = etcdOf(cp, "2Gi")
		case "restored", "queued", "upgrading", "rolling", "paused", "deleting", "waiting", "starting":
			set = etcdOf(cp, "4Gi")
		case "overdue":
			set = etcdOf(cp, "4Gi")
			set.OwnerReferences[0].UID = "a-predecessor"
		default:
			continue
		}
		out = append(out, set)
	}
	return out
}

var goldenSamples = map[string]metrics.EtcdSample{
	"edge":      {HasLeader: true, DBSize: new(int64(52428800)), DBSizeInUse: 20971520},
	"restored":  {HasLeader: true, DBSize: new(int64(1073741824)), DBSizeInUse: 805306368},
	"failed":    {HasLeader: true, DBSize: new(int64(2147487744)), DBSizeInUse: 2147479552},
	"queued":    {HasLeader: true, DBSize: new(int64(31457280)), DBSizeInUse: 10485760},
	"upgrading": {HasLeader: true, DBSize: new(int64(41943040)), DBSizeInUse: 18874368},
	"rolling":   {DBSize: new(int64(62914560)), DBSizeInUse: 41943040},
	"waiting":   {},
}

func samplesOf(objs []client.Object) func(types.NamespacedName, types.UID) (metrics.EtcdSample, bool) {
	uids := map[types.NamespacedName]types.UID{}
	for _, obj := range objs {
		if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
			uids[client.ObjectKeyFromObject(cp)] = cp.UID
		}
	}
	return func(key types.NamespacedName, uid types.UID) (metrics.EtcdSample, bool) {
		sample, ok := goldenSamples[key.Name]
		return sample, ok && uids[key] == uid
	}
}

func TestACollectionWhoseListOfStatefulSetsHangsEndsWithinTheDeadline(t *testing.T) {
	requireEnv(t)
	release := make(chan struct{})
	reader := startCache(t, func(req *http.Request, next http.RoundTripper) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/statefulsets") {
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-release:
				return nil, errors.New("released")
			}
		}
		return next.RoundTrip(req)
	})
	t.Cleanup(func() { close(release) })
	create(t, namespace(t), gatewayHA("unlisted", 30))
	c := collectorOf(reader)
	start := time.Now()
	collected := make(chan int, 1)
	go func() { collected <- testutil.CollectAndCount(c) }()
	select {
	case n := <-collected:
		if elapsed := time.Since(start); elapsed > 6*time.Second {
			t.Errorf("the collection took %s, want at most the 5 s deadline", elapsed)
		}
		if n != 1 {
			t.Errorf("a collection whose list of the StatefulSets does not answer emits %d series, want one, for how long the cache has been behind", n)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the collection did not return in 15 s")
	}
}

func TestTwoControlPlanesOfOneNameHaveEachItsOwnQuota(t *testing.T) {
	var objs []client.Object
	for i, c := range []struct{ namespace, quota string }{{"team-a", "2Gi"}, {"team-b", "4Gi"}} {
		cp := gatewayHA("dev", 50+i)
		cp.Namespace = c.namespace
		objs = append(objs, cp, etcdOf(cp, c.quota))
	}
	const want = `
# HELP lodia_controlplane_datastore_quota_bytes The quota in the template of the StatefulSet <controlplane>-etcd: the database size at which etcd arms NOSPACE.
# TYPE lodia_controlplane_datastore_quota_bytes gauge
lodia_controlplane_datastore_quota_bytes{controlplane="dev",namespace="team-a"} 2.147483648e+09
lodia_controlplane_datastore_quota_bytes{controlplane="dev",namespace="team-b"} 4.294967296e+09
`
	if err := testutil.CollectAndCompare(collector(objs...), strings.NewReader(want), "lodia_controlplane_datastore_quota_bytes"); err != nil {
		t.Error(err)
	}
}
