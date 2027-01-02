// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func answerConfigMap(manager, key, value string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{"uid": "7a3c", "resourceVersion": "7", "managedFields": []any{map[string]any{"manager": manager, "operation": "Apply", "fieldsV1": map[string]any{}}}},
			"data":     map[string]string{key: value},
		})
	}
}

func TestTheClusterCAsTimeOfAHeldTenantWaitsForBothCopies(t *testing.T) {
	t.Parallel()
	stamp := time.Date(2026, 12, 29, 11, 0, 0, 0, time.UTC)
	const bundle, old = "the new bundle", "the old bundle"
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
	cp.Status.Endpoint.APIServer = lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}
	info, err := clusterInfo(serverOf(cp.Status.Endpoint), []byte(bundle))
	if err != nil {
		t.Fatal(err)
	}
	shared := info.Object["data"].(map[string]any)[clusterInfoKey].(string)
	holds, behind := answerConfigMap(FieldManager, clusterInfoKey, shared), answerConfigMap(FieldManager, clusterInfoKey, "another")
	root := answerConfigMap("kube-controller-manager", corev1.ServiceAccountRootCAKey, bundle)
	missing := answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound)
	refuses := answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden)
	at := func(ago time.Duration) *metav1.Time { return &metav1.Time{Time: stamp.Add(-ago)} }
	for _, c := range []struct {
		name                string
		info, write, root   http.HandlerFunc
		restarted, reported *metav1.Time
		requests            int
		refused, fails      bool
		wants               bool
	}{
		{name: "both hold it", info: holds, root: root, restarted: at(0), requests: 2, wants: true},
		{name: "cluster-info is written", info: behind, write: holds, root: root, restarted: at(0), requests: 3, wants: true},
		{name: "an earlier one is reported", info: holds, root: root, restarted: at(0), reported: at(time.Hour), requests: 2, wants: true},
		{name: "this one is reported", info: holds, root: root, restarted: at(0), reported: at(0), requests: 1},
		{name: "cluster-info is refused", info: behind, write: refuses, root: root, restarted: at(0), requests: 3, refused: true},
		{name: "cluster-info is missing", info: missing, root: root, restarted: at(0), requests: 2},
		{name: "cluster-info is another owner's", info: answerConfigMap("kubectl", clusterInfoKey, "another"), root: root, restarted: at(0), requests: 2},
		{name: "no controller manager is known", info: holds, root: root, requests: 1},
		{name: "a controller manager is behind", info: behind, root: root, restarted: at(time.Second)},
		{name: "kube-root-ca.crt is behind", info: behind, root: answerConfigMap("kube-controller-manager", corev1.ServiceAccountRootCAKey, old), restarted: at(0), requests: 1},
		{name: "kube-root-ca.crt is missing", info: behind, root: missing, restarted: at(0), requests: 1},
		{name: "kube-root-ca.crt gives no answer", info: behind, root: answerStatus(http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable), restarted: at(0), requests: 1, fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			requests := 0
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				switch {
				case strings.HasSuffix(r.URL.Path, "/namespaces/kube-system/configmaps/kube-root-ca.crt"):
					c.root(w, r)
				case strings.HasSuffix(r.URL.Path, "/namespaces/kube-public/configmaps/cluster-info") && r.Method == http.MethodGet:
					c.info(w, r)
				case r.Method == http.MethodPatch && c.write != nil:
					c.write(w, r)
				default:
					t.Errorf("the pass sent %s %s", r.Method, r.URL)
				}
			}))
			cp := cp.DeepCopy()
			cp.Status.Components = &lodiav1alpha1.ComponentsStatus{ControllerManager: lodiav1alpha1.ComponentStatus{RestartTime: c.restarted}}
			cp.Status.Addons = &lodiav1alpha1.AddonsStatus{ClusterCATime: c.reported}
			r, stored, written := heldReconciler(t, cp)
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{lodiav1alpha1.RestartTimeAnnotation: stamp.Format(time.RFC3339)}},
				Data:       map[string][]byte{lodiav1alpha1.CACertKey: []byte(bundle)},
			}
			refused, err := r.shareClusterCA(t.Context(), tenantReads(stored), stored, api, secret)
			if (err != nil) != c.fails || (refused != nil) != c.refused || requests != c.requests {
				t.Errorf("the pass sent %d requests and returned the refusal %v and the error %v, want %d requests, a refusal: %t, and an error: %t", requests, refused, err, c.requests, c.refused, c.fails)
			}
			if *written == nil != !c.wants {
				t.Fatalf("the pass wrote its status: %t, want %t", *written != nil, c.wants)
			}
			if c.wants && !(*written).Status.Addons.ClusterCATime.Time.Equal(stamp) {
				t.Errorf("the pass reported %s, want %s", (*written).Status.Addons.ClusterCATime, stamp)
			}
		})
	}
}
