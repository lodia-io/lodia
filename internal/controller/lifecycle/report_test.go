// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestAPassWritesTheKubernetesVersionThroughAFailureAndADeadlineThatIsSpent(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.38.1", "", all("v1.38.1"), "")
	quietPass(t, cp)
	behind := getQuiet(t, cp)
	behind.Status.Kubernetes = nil
	stale := interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			behind.DeepCopyInto(obj.(*lodiav1alpha1.ControlPlane))
			return nil
		},
	})

	var sent []*lodiav1alpha1.KubernetesStatus
	pass := func(ctx context.Context, failure error) error {
		sent = nil
		c := interceptor.NewClient(stale, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				raw, err := patch.Data(obj)
				if err != nil {
					t.Fatal(err)
				}
				written := &lodiav1alpha1.ControlPlane{}
				if err := json.Unmarshal(raw, written); err != nil {
					t.Fatal(err)
				}
				sent = append(sent, written.Status.Kubernetes)
				if failure != nil {
					return failure
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		})
		_, err := passOf(ctx, deciding(c, stale, later, 5), cp)
		return err
	}
	wrote := func() bool { return len(sent) == 1 && sent[0] != nil && sent[0].Version == "v1.38.1" }

	injected := errors.New("injected: the API server did not answer")
	if err := pass(t.Context(), injected); !errors.Is(err, injected) || !wrote() {
		t.Errorf("a pass whose write fails returned %v after sending %+v, want the write's error", err, sent)
	}

	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := pass(expired, nil); err != nil || !wrote() {
		t.Errorf("a pass whose deadline is spent returned %v after sending %+v, want it to write the version", err, sent)
	}
}
