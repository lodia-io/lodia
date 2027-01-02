// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.lodia.io/lodia/internal/tenantclient"
)

func TestAnObjectAtAnotherVersionIsNotStale(t *testing.T) {
	t.Parallel()
	previous := []entry{
		{Group: "apps", Version: "v1beta2", Kind: "DaemonSet", Namespace: "kube-system", Name: "kube-proxy"},
		{Version: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "gone"},
	}
	desired := []entry{{Group: "apps", Version: "v1", Kind: "DaemonSet", Namespace: "kube-system", Name: "kube-proxy"}}
	if got, want := stale(previous, desired), previous[1:]; !slices.Equal(got, want) {
		t.Errorf("stale is %v, want %v", got, want)
	}
	if got := union(desired, previous); len(got) != 2 || got[1].Version != "v1" {
		t.Errorf("the union keeps %v, want the desired version of kube-proxy", got)
	}
}

func TestAnotherOwnersObjectIsNamedWithItsFieldManagers(t *testing.T) {
	t.Parallel()
	var managers managers
	for _, name := range []string{"kubectl", "helm", "kubectl", "my\ntool"} {
		managers.add(name)
	}
	if got, want := (foreignObject{managers: managers}).owners(), "its field managers are helm, kubectl, my tool"; got != want {
		t.Errorf("an object with field managers is named %q, want %q", got, want)
	}
	if got, want := (foreignObject{}).owners(), "it has no field manager"; got != want {
		t.Errorf("an object without a field manager is named %q, want %q", got, want)
	}
}

func TestAnEntryThatTheTenantWroteIsNamedOnOneLine(t *testing.T) {
	t.Parallel()
	for want, e := range map[string]entry{
		"ConfigMap kube-system/a b": {Version: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "a\nb"},
		"ClusterRole a b":           {Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole", Name: "a\nb"},
	} {
		if got := e.String(); got != want {
			t.Errorf("the entry is named %q, want %q", got, want)
		}
	}
}

func TestAManagerNameBeyondItsBoundIsKeptAndSearchedCut(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("m", 300)
	var managers managers
	for _, name := range []string{"helm", long, long, long + "x", "helm"} {
		managers.add(name)
	}
	if want := []string{"helm", long[:tenantclient.MaxName+1]}; !slices.Equal(managers.names, want) {
		t.Errorf("kept %d names, want helm and one name cut to %d bytes", len(managers.names), tenantclient.MaxName+1)
	}
	if managers.total != 5 || managers.more() != 0 {
		t.Errorf("counted %d entries, %d more than the names", managers.total, managers.more())
	}
}

func TestThePrunesGoOnPastARefusedOne(t *testing.T) {
	t.Parallel()
	refused, pruned := entry{Version: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "a-left-the-render"}, entry{Version: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "b-left-the-render"}
	listed, err := json.Marshal([]entry{refused, pruned, configMap})
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := json.Marshal(map[string]any{"data": map[string]string{inventoryKey: string(listed)}})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var deletes []string
	api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/"+refused.Name):
			mu.Lock()
			deletes = append(deletes, refused.Name)
			mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: "kept out"})
		case r.Method == http.MethodDelete:
			mu.Lock()
			deletes = append(deletes, pruned.Name)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Success"}`))
		case strings.HasSuffix(r.URL.Path, "/configmaps/"+inventoryName):
			_, _ = w.Write(inventory)
		default:
			_, _ = w.Write([]byte(`{"metadata":{"uid":"7a3c","resourceVersion":"42","managedFields":[{"manager":"` + FieldManager + `","operation":"Apply"}]}}`))
		}
	}))
	_, failures, applied, err := applyInventory(t.Context(), api, heldObjects()[:1])
	if err != nil {
		t.Fatal(err)
	}
	if len(failures) != 1 || failures[0].entry != refused || failures[0].verdict == "" {
		t.Errorf("the refusals are %v, want the one prune of %s", failures, refused)
	}
	if len(applied) != 1 || applied[0] != configMap {
		t.Errorf("applied %v, want %s", applied, configMap)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{refused.Name, pruned.Name}; !slices.Equal(deletes, want) {
		t.Errorf("the pass sent the deletes of %v, want %v: the prune of %s is refused, and %s, which stands behind it in the inventory, is still pruned", deletes, want, refused, pruned)
	}
}
