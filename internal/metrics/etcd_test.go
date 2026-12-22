// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package metrics_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	datastorectrl "go.lodia.io/lodia/internal/controller/datastore"
)

func etcdOf(cp *lodiav1alpha1.ControlPlane, quota string, formed bool) *druidv1alpha1.Etcd {
	etcd := &druidv1alpha1.Etcd{
		ObjectMeta: metav1.ObjectMeta{
			Name: contract.EtcdName(cp.Name), Namespace: cp.Namespace, UID: types.UID("etcd-of-" + string(cp.UID)),
			Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
		},
		Spec: druidv1alpha1.EtcdSpec{
			Replicas: 1,
			Labels:   map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
			Etcd:     druidv1alpha1.EtcdConfig{Quota: new(resource.MustParse(quota))},
		},
	}
	if formed {
		etcd.Annotations = map[string]string{lodiav1alpha1.EtcdFormedAnnotation: string(etcd.UID)}
	}
	return etcd
}

func goldenEtcds(tenants []client.Object) []client.Object {
	var out []client.Object
	for _, obj := range tenants {
		cp := obj.(*lodiav1alpha1.ControlPlane)
		var etcd *druidv1alpha1.Etcd
		switch cp.Name {
		case "edge":
			etcd = etcdOf(cp, "8Gi", true)
		case "failed":
			etcd = etcdOf(cp, "2Gi", true)
		case "restored", "queued", "upgrading", "rolling", "paused", "deleting", "waiting":
			etcd = etcdOf(cp, "4Gi", true)
		case "starting":
			etcd = etcdOf(cp, "4Gi", false)
		case "overdue":
			etcd = etcdOf(cp, "4Gi", true)
			etcd.OwnerReferences[0].UID = "a-predecessor"
		default:
			continue
		}
		out = append(out, etcd)
	}
	return out
}

var goldenSamples = map[string]datastorectrl.EtcdSample{
	"edge":      {HasLeader: true, DBSize: new(int64(52428800))},
	"restored":  {HasLeader: true, DBSize: new(int64(1073741824))},
	"failed":    {HasLeader: true, DBSize: new(int64(2147487744)), Alarms: []string{lodiav1alpha1.MetricAlarmNoSpace}},
	"queued":    {HasLeader: true, DBSize: new(int64(31457280))},
	"upgrading": {HasLeader: true, DBSize: new(int64(41943040)), Alarms: []string{lodiav1alpha1.MetricAlarmCorrupt}},
	"rolling":   {DBSize: new(int64(62914560))},
	"waiting":   {},
}

func samplesOf(objs []client.Object) func(types.NamespacedName, types.UID) (datastorectrl.EtcdSample, bool) {
	uids := map[types.NamespacedName]types.UID{}
	for _, obj := range objs {
		if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
			uids[client.ObjectKeyFromObject(cp)] = cp.UID
		}
	}
	return func(key types.NamespacedName, uid types.UID) (datastorectrl.EtcdSample, bool) {
		sample, ok := goldenSamples[key.Name]
		return sample, ok && uids[key] == uid
	}
}

func TestACollectionWhoseEtcdListHangsEndsWithinTheDeadline(t *testing.T) {
	requireEnv(t)
	release := make(chan struct{})
	reader := startCache(t, func(req *http.Request, next http.RoundTripper) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/etcds") {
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
	c := collectorOf(reader, elected())
	start := time.Now()
	collected := make(chan int, 1)
	go func() { collected <- testutil.CollectAndCount(c) }()
	select {
	case n := <-collected:
		if elapsed := time.Since(start); elapsed > 6*time.Second {
			t.Errorf("the collection took %s, want at most the 5 s deadline", elapsed)
		}
		if n != 1 {
			t.Errorf("a collection whose Etcd list does not answer emits %d series, want one, for how long the cache has been behind", n)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the collection did not return in 15 s")
	}
}
