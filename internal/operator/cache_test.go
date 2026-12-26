// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"context"
	"path"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/operator"
)

func startCache(t *testing.T) (cache.Cache, client.Client) {
	t.Helper()
	cfg := start(t)
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.Scheme = operator.Scheme()
	informers, err := cache.New(cfg, options)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- informers.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	admin, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	return informers, admin
}

func TestTheCacheHoldsNoDataOfASecretWhicheverInformerReadsIt(t *testing.T) {
	informers, admin := startCache(t)
	written := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev-lodia-kubeconfig", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}},
		Data:       map[string][]byte{"kubeconfig": []byte("key material")},
	}
	if err := admin.Create(t.Context(), written, client.FieldOwner("lodia/controlplane")); err != nil {
		t.Fatal(err)
	}
	for _, manager := range []string{"lodia/controlplane", "kubectl"} {
		note := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{
			"namespace": written.Namespace, "name": written.Name, "annotations": map[string]any{"example.com/" + path.Base(manager): "a"},
		}}}
		if err := admin.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(note), client.FieldOwner(manager)); err != nil {
			t.Fatal(err)
		}
		written.ResourceVersion = note.GetResourceVersion()
	}
	typed, metadata := &corev1.Secret{}, &metav1.PartialObjectMetadata{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}}
	untyped := &unstructured.Unstructured{}
	untyped.SetAPIVersion("v1")
	untyped.SetKind("Secret")
	if err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		key := client.ObjectKeyFromObject(written)
		return informers.Get(ctx, key, typed) == nil && informers.Get(ctx, key, metadata) == nil && informers.Get(ctx, key, untyped) == nil, nil
	}); err != nil {
		t.Fatalf("the cache never held the Secret: %v", err)
	}
	if typed.ResourceVersion != written.ResourceVersion || metadata.ResourceVersion != written.ResourceVersion {
		t.Errorf("the cache holds the Secret at resourceVersion %q as a Secret and %q as metadata, want %q", typed.ResourceVersion, metadata.ResourceVersion, written.ResourceVersion)
	}
	if len(typed.Data) != 0 {
		t.Errorf("a Secret read from the cache holds %d keys, want none", len(typed.Data))
	}
	if data, found, _ := unstructured.NestedMap(untyped.Object, "data"); found {
		t.Errorf("an unstructured Secret read from the cache holds %d keys, want none", len(data))
	}
	for what, held := range map[string]client.Object{"typed": typed, "metadata": metadata, "unstructured": untyped} {
		entries := held.GetManagedFields()
		if len(entries) != 1 || entries[0].Manager != "lodia/controlplane" || entries[0].Operation != metav1.ManagedFieldsOperationApply || entries[0].Time.IsZero() {
			t.Errorf("the %s informer holds the managed fields %+v, want those that Lodia applied", what, entries)
			continue
		}
		if fields := string(entries[0].FieldsV1.GetRawBytes()); len(fields) == 0 || fields[0] != '"' {
			t.Errorf("the %s informer holds the fields %s, want their digest", what, fields)
		}
	}
}

func TestTheCacheHoldsAStatefulSetWithItsStatusAndOfItsSpecOnlyTheReplicas(t *testing.T) {
	informers, admin := startCache(t)
	written := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev-etcd", Labels: druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: "dev-etcd"})},
		Spec: appsv1.StatefulSetSpec{Replicas: new(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "etcd"}}, Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "etcd"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "example.com/etcd"}}},
		}},
	}
	if err := admin.Create(t.Context(), written); err != nil {
		t.Fatal(err)
	}
	written.Status = appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1}
	if err := admin.Status().Update(t.Context(), written); err != nil {
		t.Fatal(err)
	}
	held := &appsv1.StatefulSet{}
	if err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return informers.Get(ctx, client.ObjectKeyFromObject(written), held) == nil && held.ResourceVersion == written.ResourceVersion, nil
	}); err != nil {
		t.Fatalf("the cache never held the StatefulSet with its status: %v", err)
	}
	if held.Generation != 1 || held.Status.ReadyReplicas != 1 {
		t.Errorf("the cache holds the StatefulSet at generation %d with status %+v, want 1 and one ready member", held.Generation, held.Status)
	}
	if want := (appsv1.StatefulSetSpec{Replicas: new(int32(3))}); !equality.Semantic.DeepEqual(held.Spec, want) {
		t.Errorf("the cache holds the StatefulSet with the spec %+v, want its replicas alone", held.Spec)
	}
}
