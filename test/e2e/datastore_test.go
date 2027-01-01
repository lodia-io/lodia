// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/versions"
)

const (
	tenant       = "team-e2e"
	controlPlane = "dev"
)

func TestDatastoreOnKind(t *testing.T) {
	var (
		k8s     client.WithWatch
		first   *corev1.Pod
		records etcd.Records
	)
	f := features.New("the etcd of a tenant of one member").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: tenant}})
			create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: "e2e"},
				Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: "Delete"}},
			})
			create(ctx, t, k8s, &lodiav1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{Name: controlPlane, Namespace: tenant},
				Spec: lodiav1alpha1.ControlPlaneSpec{
					Version:            kindNodeVersion(t),
					DatastoreClassName: "e2e",
					Endpoint:           lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
					Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
				},
			})
			return ctx
		}).
		Assess("DatastoreReady=True: the one member began its cluster by the word empty and serves it on generation 1 of the etcd certificates, without a token and under one NetworkPolicy", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 2*time.Minute, "generation 1 of the etcd certificates is issued", func(ctx context.Context) error {
				return issued(ctx, k8s, 1)
			})
			until(ctx, t, 5*time.Minute, "DatastoreReady=True for generation 1", func(ctx context.Context) error {
				return conditionIs(ctx, k8s, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
			})
			var set *appsv1.StatefulSet
			set, first, records = memberOn(ctx, t, k8s, 1)
			birth, err := etcd.BirthOf(set)
			if err != nil {
				t.Fatal(err)
			}
			minor, _ := versions.Minor(versions.EtcdVersion)
			if formed := records.Formed; birth == nil || birth.From != etcdpage.FromEmpty || formed.From != etcdpage.FromEmpty || *records.Born != formed.Cluster || formed.Minor != minor {
				t.Errorf("StatefulSet %s was created to begin from %+v and has born %s and the cluster %+v on record, want a first cluster from empty on etcd %s", set.Name, birth, *records.Born, formed, minor)
			}
			if started := records.Says.Started; started == nil || started.Cluster != records.Formed.Cluster || started.From != etcdpage.FromEmpty || started.Member != first.Name || started.Word == "" {
				t.Errorf("the start on record is %+v, want that of the cluster %s in pod %s by a word", started, records.Formed.Cluster, first.Name)
			}
			if quota := etcd.Quota(set); quota == nil || quota.String() != "4Gi" {
				t.Errorf("etcd's quota is %v, want 4Gi", quota)
			}
			if slices.ContainsFunc(first.Spec.Volumes, func(v corev1.Volume) bool {
				return v.Projected != nil && slices.ContainsFunc(v.Projected.Sources, func(s corev1.VolumeProjection) bool { return s.ServiceAccountToken != nil })
			}) {
				t.Errorf("pod %s has a token of its ServiceAccount", first.Name)
			}
			if policies := policiesOf(ctx, t, k8s, first); !slices.Equal(policies, []string{set.Name}) {
				t.Errorf("the NetworkPolicies of pod %s are %v, want %s alone", first.Name, policies, set.Name)
			}
			return ctx
		}).
		Assess("a member Secret deleted, generation 2 is issued under the same CA, and the members' controller moves the member onto it by a new pod, which serves the same cluster", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			ca := &corev1.Secret{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: contract.EtcdCertificateSecretName(controlPlane, contract.EtcdCARole, 1)}, ca); err != nil {
				t.Fatal(err)
			}
			rolling, cancel := context.WithTimeout(ctx, 10*time.Minute)
			defer cancel()
			conditions := watchFrom(rolling, t, k8s, &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(tenant), client.MatchingFields{metav1.ObjectNameField: controlPlane})
			member := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: tenant, Name: contract.EtcdCertificateSecretName(controlPlane, contract.EtcdClientRole, 1)}}
			if err := k8s.Delete(ctx, member); err != nil {
				t.Fatal(err)
			}
			t.Logf("Secret %s of generation 1 deleted", member.Name)
			until(ctx, t, 2*time.Minute, "generation 2 of the etcd certificates is issued", func(ctx context.Context) error {
				return issued(ctx, k8s, 2)
			})
			second := &corev1.Secret{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: contract.EtcdCertificateSecretName(controlPlane, contract.EtcdCARole, 2)}, second); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(ca.Data[lodiav1alpha1.CACertKey], second.Data[lodiav1alpha1.CACertKey]) {
				t.Fatalf("generation 2 is not under the CA of generation 1")
			}
			t.Logf("generation 2 is under the CA of generation 1")
			quorumLost(t, conditions)
			set, newer, after := memberOn(ctx, t, k8s, 2)
			until(ctx, t, 3*time.Minute, "DatastoreReady=True for generation 2", func(ctx context.Context) error {
				return conditionIs(ctx, k8s, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
			})
			if set.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
				t.Errorf("StatefulSet %s has the update strategy %s, so its controller and not the members' one replaces a pod", set.Name, set.Spec.UpdateStrategy.Type)
			}
			if *after.Born != *records.Born || !reflect.DeepEqual(after.Formed, records.Formed) {
				t.Errorf("the roll moved the record from %s with %+v to %s with %+v", *records.Born, records.Formed, *after.Born, after.Formed)
			}
			if newer.UID == first.UID {
				t.Errorf("pod %s is still the one of generation 1", newer.Name)
			}
			return ctx
		}).
		Assess("deleting the ControlPlane whose etcd is down waits for no API server, and removes etcd's StatefulSet, the member's claim and etcd's NetworkPolicy", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: controlPlane, Namespace: tenant}}
			until(ctx, t, 5*time.Minute, "the API server runs", func(ctx context.Context) error {
				pods, err := listAPIServerPods(ctx, k8s, client.ObjectKeyFromObject(cp))
				if err != nil {
					return err
				}
				if len(pods) != 1 {
					return fmt.Errorf("%d API server pods, want 1", len(pods))
				}
				return running(&pods[0])
			})
			set := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: tenant, Name: contract.EtcdName(controlPlane)}}
			if err := k8s.Patch(ctx, set, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"replicas":0}}`))); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 2*time.Minute, "DatastoreReady=False without a member", func(ctx context.Context) error {
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(set), set); err != nil {
					return err
				}
				if set.Status.ReadyReplicas != 0 {
					return fmt.Errorf("StatefulSet %s still counts %d members ready", set.Name, set.Status.ReadyReplicas)
				}
				return conditionIs(ctx, k8s, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost)
			})
			if err := deleteControlPlane(ctx, k8s, client.ObjectKeyFromObject(cp)); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, time.Minute, "the ControlPlane is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, client.ObjectKeyFromObject(cp), &lodiav1alpha1.ControlPlane{}))
			})
			left, err := listAPIServerPods(ctx, k8s, client.ObjectKeyFromObject(cp))
			if err != nil {
				t.Fatal(err)
			}
			if len(left) != 1 || containerStateOf(&left[0]).Running == nil {
				t.Errorf("%d API server pods are left once the ControlPlane is gone, want the one whose kube-apiserver still runs", len(left))
			}
			if err := gone(k8s.Get(ctx, client.ObjectKeyFromObject(set), &appsv1.StatefulSet{})); err != nil {
				t.Errorf("StatefulSet %s: %v", set.Name, err)
			}
			until(ctx, t, 2*time.Minute, "the member's claim is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: contract.EtcdClaimName(controlPlane, 0)}, &corev1.PersistentVolumeClaim{}))
			})
			until(ctx, t, 2*time.Minute, "the garbage collector deleted NetworkPolicy "+set.Name, func(ctx context.Context) error {
				return gone(k8s.Get(ctx, client.ObjectKeyFromObject(set), &networkingv1.NetworkPolicy{}))
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s != nil {
				for _, obj := range []client.Object{
					&lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: "e2e"}},
					&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: tenant}},
				} {
					if err := client.IgnoreNotFound(k8s.Delete(ctx, obj)); err != nil {
						t.Error(err)
					}
				}
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func create(ctx context.Context, t *testing.T, k8s client.Client, obj client.Object) {
	t.Helper()
	if err := k8s.Create(ctx, obj); err != nil {
		t.Fatal(err)
	}
}

func deleteControlPlane(ctx context.Context, k8s client.Client, key client.ObjectKey) error {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
	confirm := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DeletionConfirmedAnnotation+`":"true"}}}`))
	if err := k8s.Patch(ctx, cp, confirm); err != nil {
		return err
	}
	return k8s.Delete(ctx, cp)
}

func issued(ctx context.Context, k8s client.Client, generation int) error {
	secrets := &corev1.SecretList{}
	if err := k8s.List(ctx, secrets, client.InNamespace(tenant), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: controlPlane}); err != nil {
		return err
	}
	var names []string
	for _, secret := range secrets.Items {
		if secret.DeletionTimestamp.IsZero() {
			names = append(names, secret.Name)
		}
	}
	for _, certificate := range contract.EtcdCertificateRoles() {
		if name := contract.EtcdCertificateSecretName(controlPlane, certificate, generation); !slices.Contains(names, name) {
			return fmt.Errorf("%s is missing among %s", name, strings.Join(names, ", "))
		}
	}
	return nil
}

func until(ctx context.Context, t *testing.T, timeout time.Duration, what string, check func(context.Context) error) {
	t.Helper()
	start := time.Now()
	var last error
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, timeout, true, func(ctx context.Context) (bool, error) {
		err := check(ctx)
		if ctx.Err() == nil {
			last = err
		}
		return err == nil, nil
	})
	if err != nil {
		t.Fatalf("%s: %v: %v", what, err, last)
	}
	t.Logf("%s, after %s", what, time.Since(start).Round(time.Second))
}

func conditionIs(ctx context.Context, k8s client.Client, status metav1.ConditionStatus, reason string) error {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: controlPlane}, cp); err != nil {
		return err
	}
	condition := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if condition == nil {
		return fmt.Errorf("no %s condition yet", lodiav1alpha1.ConditionDatastoreReady)
	}
	if condition.Status != status || condition.Reason != reason || condition.ObservedGeneration != cp.Generation {
		return fmt.Errorf("%s=%s (%s, generation %d of %d): %s", condition.Type, condition.Status, condition.Reason, condition.ObservedGeneration, cp.Generation, condition.Message)
	}
	return nil
}

func running(pod *corev1.Pod) error {
	if pod.Status.Phase != corev1.PodRunning {
		return fmt.Errorf("pod %s is %s", pod.Name, pod.Status.Phase)
	}
	for _, container := range pod.Status.ContainerStatuses {
		if !container.Ready {
			return fmt.Errorf("container %s of pod %s is not ready", container.Name, pod.Name)
		}
	}
	return nil
}

func secretVolumes(pod *corev1.Pod) []string {
	var names []string
	for _, volume := range pod.Spec.Volumes {
		if volume.Secret != nil {
			names = append(names, volume.Secret.SecretName)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func memberOn(ctx context.Context, t *testing.T, k8s client.Client, generation int) (*appsv1.StatefulSet, *corev1.Pod, etcd.Records) {
	t.Helper()
	set, pod := &appsv1.StatefulSet{}, &corev1.Pod{}
	var records etcd.Records
	until(ctx, t, 5*time.Minute, fmt.Sprintf("the member serves the cluster on record with generation %d of the certificates, and holds no word any more", generation), func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: contract.EtcdName(controlPlane)}, set); err != nil {
			return err
		}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: tenant, Name: contract.EtcdPodName(controlPlane, 0)}, pod); err != nil {
			return err
		}
		var err error
		if records, err = etcdAtRest(set, 1); err != nil {
			return err
		}
		word, given := pod.Annotations[lodiav1alpha1.EtcdStartAnnotation]
		switch mounted := secretVolumes(pod); {
		case etcd.CertificateGeneration(controlPlane, set) != generation || !slices.Equal(mounted, etcd.Secrets(set)):
			return fmt.Errorf("pod %s mounts %s, and the template names %s", pod.Name, strings.Join(mounted, ", "), strings.Join(etcd.Secrets(set), ", "))
		case pod.Labels[appsv1.ControllerRevisionHashLabelKey] != set.Status.UpdateRevision:
			return fmt.Errorf("pod %s is of the revision %s, and the newest is %s", pod.Name, pod.Labels[appsv1.ControllerRevisionHashLabelKey], set.Status.UpdateRevision)
		case given:
			return fmt.Errorf("pod %s still holds the word %s", pod.Name, word)
		}
		return running(pod)
	})
	t.Logf("pod %s is %s and mounts %s; StatefulSet %s has the cluster %s of etcd %s from %s on record, with the voters %+v",
		pod.Name, pod.Status.Phase, strings.Join(secretVolumes(pod), ", "), set.Name, records.Formed.Cluster, records.Formed.Minor, records.Formed.From, records.Formed.Voters)
	return set, pod, records
}

func quorumLost(t *testing.T, events <-chan watch.Event) {
	t.Helper()
	start := time.Now()
	var last *metav1.Condition
	for event := range events {
		cp, ok := event.Object.(*lodiav1alpha1.ControlPlane)
		if !ok {
			t.Fatalf("the watch of the ControlPlane broke: %v", apierrors.FromObject(event.Object))
		}
		last = meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if last != nil && last.Status == metav1.ConditionFalse && last.Reason == lodiav1alpha1.ReasonQuorumLost {
			t.Logf("DatastoreReady reports the single member's roll as a quorum lost, after %s: %s", time.Since(start).Round(time.Second), last.Message)
			return
		}
	}
	t.Fatalf("DatastoreReady reports no quorum lost while the single member rolls: %+v", last)
}

func policiesOf(ctx context.Context, t *testing.T, k8s client.Client, pod *corev1.Pod) []string {
	t.Helper()
	policies := &networkingv1.NetworkPolicyList{}
	if err := k8s.List(ctx, policies, client.InNamespace(pod.Namespace)); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range policies.Items {
		selects, err := metav1.LabelSelectorAsSelector(&p.Spec.PodSelector)
		if err != nil {
			t.Fatal(err)
		}
		if selects.Matches(labels.Set(pod.Labels)) {
			names = append(names, p.Name)
		}
	}
	return names
}

func gone(err error) error {
	switch {
	case err == nil:
		return fmt.Errorf("still there")
	case apierrors.IsNotFound(err):
		return nil
	default:
		return err
	}
}
