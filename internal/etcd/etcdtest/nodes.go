// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdtest

import (
	"context"
	"slices"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/etcd"
)

// NodeLabel is on each Node of a StandIn and has the tenant's namespace, since the Nodes of every test are in one cluster.
const NodeLabel = "etcdtest.lodia.io/namespace"

// AddNode gives the tenant one more Node than the three that New has made.
func (s *StandIn) AddNode() string {
	s.t.Helper()
	ctx := s.t.Context()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{GenerateName: "node-"}}
	if err := s.c.Create(ctx, node); err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() {
		if err := client.IgnoreNotFound(s.c.Delete(context.Background(), node)); err != nil {
			s.t.Error(err)
		}
	})
	// The API server taints a new Node until another says that it is ready
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/nodetaint/admission.go).
	before := node.DeepCopy()
	node.Spec.Taints, node.Labels = nil, map[string]string{NodeLabel: s.namespace, corev1.LabelHostname: node.Name}
	if err := s.c.Patch(ctx, node, client.MergeFrom(before)); err != nil {
		s.t.Fatal(err)
	}
	s.turns(node.Name, corev1.ConditionTrue)
	s.nodes = append(s.nodes, node.Name)
	return node.Name
}

// CutOff silences a Node and has nobody reach its pods, until Reconnect.
func (s *StandIn) CutOff(node string) {
	s.t.Helper()
	s.mu.Lock()
	s.off[node] = true
	s.breaks(func(line [2]*pod) bool { return line[0].node == node || line[1].node == node })
	s.mu.Unlock()
	s.Silence(node)
}

// Silence has the kubelet of a Node do nothing, while the processes of its pods go on and are reached, until Reconnect.
// The cluster has the Node as not Ready at once, and its pods, too
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/nodelifecycle/node_lifecycle_controller.go#L766-L785).
func (s *StandIn) Silence(node string) {
	s.t.Helper()
	s.mu.Lock()
	s.silent[node] = true
	s.mu.Unlock()
	s.turns(node, corev1.ConditionUnknown)
	for _, pod := range s.podsOn(node) {
		before := pod.DeepCopy()
		for i := range pod.Status.Conditions {
			if pod.Status.Conditions[i].Type == corev1.PodReady {
				pod.Status.Conditions[i].Status = corev1.ConditionFalse
			}
		}
		if err := report(s.t.Context(), s.c, &pod, before); err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *StandIn) Reconnect(node string) {
	s.t.Helper()
	s.mu.Lock()
	delete(s.silent, node)
	delete(s.off, node)
	s.mu.Unlock()
	s.turns(node, corev1.ConditionTrue)
}

// RemoveNode takes a Node away with all that runs there, and its pods as the collector of pods does
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/podgc/gc_controller.go).
func (s *StandIn) RemoveNode(node string) {
	s.t.Helper()
	s.mu.Lock()
	for uid, p := range s.pods {
		if p.node == node {
			p.kill()
			delete(s.pods, uid)
		}
	}
	s.mu.Unlock()
	s.nodes = slices.DeleteFunc(s.nodes, func(name string) bool { return name == node })
	if err := s.c.Delete(s.t.Context(), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}); err != nil {
		s.t.Fatal(err)
	}
	for _, pod := range s.podsOn(node) {
		if err := s.c.Delete(s.t.Context(), &pod, client.GracePeriodSeconds(0)); err != nil {
			s.t.Fatal(err)
		}
	}
}

// LoseVolume takes the PersistentVolume of a claim away, and the claim's phase says so
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/volume/persistentvolume/pv_controller.go#L494-L515).
func (s *StandIn) LoseVolume(claim *corev1.PersistentVolumeClaim) {
	s.t.Helper()
	s.removes(s.t.Context(), claim.Spec.VolumeName)
	before := claim.DeepCopy()
	claim.Status.Phase = corev1.ClaimLost
	if err := report(s.t.Context(), s.c, claim, before); err != nil {
		s.t.Fatal(err)
	}
}

func (s *StandIn) removes(ctx context.Context, volume string) {
	s.t.Helper()
	found := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: volume}}
	err := s.c.Patch(ctx, found, client.RawPatch("application/merge-patch+json", []byte(`{"metadata":{"finalizers":null}}`)))
	if err == nil {
		err = s.c.Delete(ctx, found)
	}
	if client.IgnoreNotFound(err) != nil {
		s.t.Error(err)
	}
}

func (s *StandIn) turns(node string, ready corev1.ConditionStatus) {
	s.t.Helper()
	is := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}
	before := is.DeepCopy()
	is.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}
	if err := s.c.Status().Patch(s.t.Context(), is, client.MergeFrom(before)); err != nil {
		s.t.Fatal(err)
	}
}

func (s *StandIn) podsOn(node string) []corev1.Pod {
	s.t.Helper()
	pods := &corev1.PodList{}
	if err := s.c.List(s.t.Context(), pods, client.InNamespace(s.namespace)); err != nil {
		s.t.Fatal(err)
	}
	return slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool { return pod.Spec.NodeName != node })
}

// takes is the Node for the pod of an ordinal, and empty where none is free for it or for its volume
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/scheduler/framework/plugins/volumebinding/volume_binding.go).
func (s *StandIn) takes(ctx context.Context, set *appsv1.StatefulSet, ordinal int) (string, error) {
	free := slices.Clone(s.nodes)
	for i := range etcd.MostMembers {
		pod := &corev1.Pod{}
		if err := client.IgnoreNotFound(s.c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: set.Name + "-" + strconv.Itoa(i)}, pod)); err != nil {
			return "", err
		}
		free = slices.DeleteFunc(free, func(node string) bool { return i != ordinal && node == pod.Spec.NodeName })
	}
	for _, template := range set.Spec.VolumeClaimTemplates {
		claim, volume := &corev1.PersistentVolumeClaim{}, &corev1.PersistentVolume{}
		if err := s.c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: template.Name + "-" + set.Name + "-" + strconv.Itoa(ordinal)}, claim); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return "", err
			}
			continue
		}
		switch {
		case claim.Status.Phase == corev1.ClaimLost || !claim.DeletionTimestamp.IsZero():
			return "", nil
		case claim.Spec.VolumeName == "":
			continue
		}
		if err := s.c.Get(ctx, client.ObjectKey{Name: claim.Spec.VolumeName}, volume); err != nil {
			return "", client.IgnoreNotFound(err)
		}
		if volume.Spec.NodeAffinity == nil {
			continue
		}
		hosts := volume.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions[0].Values
		free = slices.DeleteFunc(free, func(node string) bool { return !slices.Contains(hosts, node) })
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if at := slices.IndexFunc(free, func(node string) bool { return !s.silent[node] }); at >= 0 {
		return free[at], nil
	}
	return "", nil
}

// places gives a pod that waits for a Node what the StatefulSet controller, the scheduler and the provisioner have for it by now.
func (s *StandIn) places(ctx context.Context, set *appsv1.StatefulSet, pod *corev1.Pod, ordinal int) error {
	if err := s.release(ctx, set, pod.Name); err != nil {
		return err
	}
	if stay, err := claimed(ctx, s.c, set, pod.Name); err != nil || !stay {
		return err
	}
	on, err := s.takes(ctx, set, ordinal)
	if err != nil || on == "" {
		return err
	}
	if err := s.c.SubResource("binding").Create(ctx, pod, &corev1.Binding{Target: corev1.ObjectReference{Kind: "Node", Name: on}}); err != nil {
		return err
	}
	pod.Spec.NodeName = on
	return s.provides(ctx, set, pod)
}

// provides makes a volume for each claim that has none yet, on the pod's Node where the claim has a class, and else one that every Node has.
func (s *StandIn) provides(ctx context.Context, set *appsv1.StatefulSet, pod *corev1.Pod) error {
	if pod.Spec.NodeName == "" {
		return nil
	}
	for _, template := range set.Spec.VolumeClaimTemplates {
		claim := &corev1.PersistentVolumeClaim{}
		if err := s.c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: template.Name + "-" + pod.Name}, claim); err != nil {
			return err
		}
		if claim.Spec.VolumeName != "" {
			continue
		}
		volume := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + string(claim.UID)},
			Spec: corev1.PersistentVolumeSpec{
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("8Gi")}, AccessModes: claim.Spec.AccessModes,
				ClaimRef:               &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name, UID: claim.UID},
				PersistentVolumeSource: corev1.PersistentVolumeSource{NFS: &corev1.NFSVolumeSource{Server: "disks.example.com", Path: "/"}},
			},
		}
		if class := ptr.Deref(claim.Spec.StorageClassName, ""); class != "" {
			volume.Spec.StorageClassName, volume.Spec.PersistentVolumeSource = class, corev1.PersistentVolumeSource{Local: &corev1.LocalVolumeSource{Path: "/dev/disk"}}
			volume.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
				{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{pod.Spec.NodeName}},
			}}}}}
		}
		if err := s.c.Create(ctx, volume); err != nil {
			return err
		}
		s.t.Cleanup(func() { s.removes(context.Background(), volume.Name) })
		before := claim.DeepCopy()
		claim.Spec.VolumeName = volume.Name
		if err := s.c.Patch(ctx, claim, client.MergeFrom(before)); err != nil {
			return err
		}
		before = claim.DeepCopy()
		claim.Status.Phase = corev1.ClaimBound
		if err := report(ctx, s.c, claim, before); err != nil {
			return err
		}
	}
	return nil
}
