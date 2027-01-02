// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/testenv"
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

func TestTheCacheHoldsTheStatefulSetOfAnEtcdWholeAndOfItsPodsWhatTheMembersControllerReads(t *testing.T) {
	informers, admin := startCache(t)
	cp := createControlPlane(t, admin)
	given := etcd.Inputs{
		ControlPlane: cp, Generation: 4, Revision: "v0.0.0-test+1",
		Class: &lodiav1alpha1.DatastoreClass{
			ObjectMeta: metav1.ObjectMeta{Name: "fast", UID: "class-of-the-cache", Generation: 7},
			Spec: lodiav1alpha1.DatastoreClassSpec{
				Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("64Gi")},
				Etcd:    &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("8Gi"))},
			},
		},
		Defaults: map[string]lodiav1alpha1.Resources{"etcd": {Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("3Gi")}}},
	}
	if _, err := etcdtest.Apply(t.Context(), admin, given); err != nil {
		t.Fatal(err)
	}
	ended := corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled", FinishedAt: metav1.Now().Rfc3339Copy()}
	if err := etcdtest.Serve(t.Context(), admin, cp.Namespace, cp.Name, etcdtest.Ended(0, ended)); err != nil {
		t.Fatal(err)
	}
	stands, written := &corev1.Pod{}, &appsv1.StatefulSet{}
	key := client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdPodName(cp.Name, 0)}
	if err := admin.Get(t.Context(), key, stands); err != nil {
		t.Fatal(err)
	}
	const word = `{"id":"1","from":"empty"}`
	metav1.SetMetaDataAnnotation(&stands.ObjectMeta, lodiav1alpha1.EtcdStartAnnotation, word)
	if err := admin.Update(t.Context(), stands); err != nil {
		t.Fatal(err)
	}
	if err := admin.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}, written); err != nil {
		t.Fatal(err)
	}
	set, pod := &appsv1.StatefulSet{}, &corev1.Pod{}
	testenv.Eventually(t, func() error {
		if err := errors.Join(informers.Get(t.Context(), client.ObjectKeyFromObject(written), set), informers.Get(t.Context(), key, pod)); err != nil {
			return err
		}
		if set.ResourceVersion != written.ResourceVersion || pod.ResourceVersion != stands.ResourceVersion {
			return fmt.Errorf("the cache has StatefulSet %s and Pod %s, want %s and %s", set.ResourceVersion, pod.ResourceVersion, written.ResourceVersion, stands.ResourceVersion)
		}
		return nil
	})

	wanted, uncounted := etcd.WantedMembers(set)
	birth, unborn := etcd.BirthOf(set)
	records, unread := etcd.RecordsOf(set)
	if err := errors.Join(uncounted, unborn, unread); err != nil {
		t.Fatal(err)
	}
	limits := etcd.Resources(set).Limits
	for what, is := range map[string][2]any{
		"the certificates' generation": {etcd.CertificateGeneration(cp.Name, set), 4},
		"the number of Secrets":        {len(etcd.Secrets(set)), 3},
		"the quota":                    {etcd.Quota(set).String(), "8Gi"},
		"etcd's memory limit":          {limits.Memory().String(), "3Gi"},
		"the wanted members":           {wanted, int32(1)},
		"the operator's revision":      {etcd.Revision(set), "v0.0.0-test+1"},
		"the class": {etcd.RecordedClass(set), lodiav1alpha1.DatastoreClassStatus{
			Name: "fast", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: "class-of-the-cache", Generation: 7},
		}},
		"that it has a birth":       {birth != nil && birth.From == etcdpage.FromEmpty, true},
		"that a cluster has formed": {records.Formed != nil, true},
		"its ready members":         {set.Status.ReadyReplicas, int32(1)},
	} {
		if is[0] != is[1] {
			t.Errorf("of the StatefulSet in the cache %s is %v, want %v", what, is[0], is[1])
		}
	}

	container := corev1.ContainerStatus{Name: etcd.ContainerName, Ready: true, State: stands.Status.ContainerStatuses[0].State, LastTerminationState: corev1.ContainerState{Terminated: &ended}}
	status := corev1.PodStatus{PodIP: stands.Status.PodIP, ContainerStatuses: []corev1.ContainerStatus{container}}
	for _, c := range stands.Status.Conditions {
		if c.Type == corev1.PodReady {
			status.Conditions = append(status.Conditions, c)
		}
	}
	if !equality.Semantic.DeepEqual(pod.Status, status) || status.PodIP == "" || !podstatus.Ready(pod) {
		t.Errorf("the cache holds the pod with the status %+v, want %+v", pod.Status, status)
	}
	if !maps.Equal(pod.Labels, stands.Labels) || pod.Annotations[lodiav1alpha1.EtcdStartAnnotation] != word {
		t.Errorf("the cache holds the pod with the labels %v and the annotations %v, want its labels and its word", pod.Labels, pod.Annotations)
	}
	spec := corev1.PodSpec{NodeName: stands.Spec.NodeName}
	for _, c := range stands.Spec.Containers {
		if c.Name == etcd.ContainerName {
			spec.Containers = append(spec.Containers, corev1.Container{Name: c.Name, Command: c.Command})
		}
	}
	for _, v := range stands.Spec.Volumes {
		if v.Secret != nil {
			spec.Volumes = append(spec.Volumes, v)
		}
	}
	if !equality.Semantic.DeepEqual(pod.Spec, spec) || spec.NodeName == "" || len(spec.Volumes) != len(etcd.Secrets(set)) || etcd.QuotaOf(pod.Spec).String() != "8Gi" {
		t.Errorf("the cache holds the pod with the spec %+v, want %+v", pod.Spec, spec)
	}
}

type cached struct {
	client.Client
	from client.Reader
}

func (c cached) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.from.Get(ctx, key, obj, opts...)
}

func TestTheWordGoesOffAnEtcdPodAndEveryOtherAnnotationStays(t *testing.T) {
	informers, admin := startCache(t)
	cp := createControlPlane(t, admin)
	if _, err := etcdtest.Apply(t.Context(), admin, etcd.Inputs{ControlPlane: cp, Class: &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fast"}, Spec: lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := etcdtest.Serve(t.Context(), admin, cp.Namespace, cp.Name); err != nil {
		t.Fatal(err)
	}
	pod, key := &corev1.Pod{}, client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdPodName(cp.Name, 0)}
	if err := admin.Get(t.Context(), key, pod); err != nil {
		t.Fatal(err)
	}
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, "k8s.ovn.org/pod-networks", `{"default":{}}`)
	others := maps.Clone(pod.Annotations)
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, lodiav1alpha1.EtcdStartAnnotation, `{"id":"1","from":"empty"}`)
	if err := admin.Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	r := &members.Reconciler{Client: cached{admin, informers}, Reader: admin, Clock: clock.RealClock{}, Etcd: &etcd.Client{Secrets: admin}}
	testenv.Eventually(t, func() error {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
			return err
		}
		if err := admin.Get(t.Context(), key, pod); err != nil {
			return err
		}
		if word := pod.Annotations[lodiav1alpha1.EtcdStartAnnotation]; word != "" {
			return fmt.Errorf("the pod still has the word %s", word)
		}
		return nil
	})
	if !maps.Equal(pod.Annotations, others) {
		t.Errorf("once its word is off, the pod has the annotations %v, want %v", pod.Annotations, others)
	}
}
