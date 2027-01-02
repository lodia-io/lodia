// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && ha

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/distribution/reference"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	haTenant  = "team-ha"
	haClass   = "e2e-ha"
	gateBound = 5 * time.Second
	settle    = 30 * time.Second
	etcdLoop  = apiLoop + "-etcd"
	writeGap  = 10 * time.Second
)

func TestHighAvailabilityGate(t *testing.T) {
	var (
		k8s     client.WithWatch
		access  *tenantAccess
		loop    reference.NamedTagged
		loops   []apiLoopRun
		history *recorder
	)
	key := client.ObjectKey{Namespace: haTenant, Name: controlPlane}
	f := features.New("gate G2 on kind: an API server pod and the etcd leader's pod of a highly available control plane go away").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, haClass, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
			})
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			loop = image
			return ctx
		}).
		Assess("Ready, every component and etcd spread over the three zones, and a PodDisruptionBudget for each component", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			replicas := map[string]int{lodiav1alpha1.APIServerComponent: 2, "kube-controller-manager": 2, "kube-scheduler": 2, lodiav1alpha1.EtcdComponent: 3}
			zones := map[string][]string{}
			until(ctx, t, 3*time.Minute, "every replica and every etcd member runs", func(ctx context.Context) error {
				for name, want := range replicas {
					var err error
					if zones[name], err = zonesOf(ctx, k8s, key, name); err != nil {
						return err
					}
					if len(zones[name]) != want {
						return fmt.Errorf("%d of the %d pods of %s run", len(zones[name]), want, name)
					}
				}
				return nil
			})
			for name, want := range replicas {
				t.Logf("the pods of %s run in the zones %v", name, zones[name])
				if distinct := slices.Compact(slices.Sorted(slices.Values(zones[name]))); len(distinct) != want || slices.Contains(distinct, "") {
					t.Errorf("the pods of %s run in the zones %v; want %d zones", name, zones[name], want)
				}
			}
			for _, component := range []string{lodiav1alpha1.APIServerComponent, "kube-controller-manager", "kube-scheduler"} {
				budget := &policyv1.PodDisruptionBudget{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-" + component}, budget); err != nil {
					t.Fatal(err)
				}
				if s := budget.Spec; s.MaxUnavailable == nil || s.MaxUnavailable.String() != "1" || ptr.Deref(s.UnhealthyPodEvictionPolicy, "") != policyv1.AlwaysAllow {
					t.Errorf("the PodDisruptionBudget of %s is %+v", component, s)
				}
			}
			return ctx
		}).
		Assess("a node joins, and the loops outside and inside the tenant and through its tunnel answer", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			access = openTenant(ctx, t, k8s, key)
			node := joinOneNode(ctx, t, cfg, k8s, key, access)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			loops = startLoops(ctx, t, cfg, k8s, access, key, node, loop)
			readLoops(ctx, t, "every loop answers on new and reused connections", loops)
			history = record(ctx, t, k8s, key)
			return ctx
		}).
		Assess("an API server pod deleted, Ready stays True and no loop loses a request", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before := readLoops(ctx, t, "every loop's counts are read before the step", loops)
			pods := apiServerPods(ctx, t, k8s, key)
			pod := apiServerPod(ctx, t, k8s, key)
			start := time.Now()
			if err := k8s.Delete(ctx, pod); err != nil {
				t.Fatal(err)
			}
			t.Logf("pod %s deleted at %s", pod.Name, start.Format(time.RFC3339Nano))
			until(ctx, t, 4*time.Minute, "pod "+pod.Name+" is gone and two API server replicas are ready", func(ctx context.Context) error {
				if err := gone(k8s.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})); err != nil {
					return fmt.Errorf("pod %s: %w", pod.Name, err)
				}
				d := &appsv1.Deployment{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-" + lodiav1alpha1.APIServerComponent}, d); err != nil {
					return err
				}
				if d.Status.ReadyReplicas != 2 || d.Status.AvailableReplicas != 2 {
					return fmt.Errorf("%d replicas ready, %d available", d.Status.ReadyReplicas, d.Status.AvailableReplicas)
				}
				return nil
			})
			time.Sleep(settle)
			end := time.Now()
			history.check(t, start, end, gateBound)
			after, logs := readLoopsPast(ctx, t, end, loops)
			checkLoops(t, loops, before, after, logs)
			gatesExited(ctx, t, cfg, k8s, key, pods)
			return ctx
		}).
		Assess("the etcd leader's pod deleted, Ready stays True, each loop loses at most one request on each kind of connection, to a call etcd ended without a status, and writes into etcd are answered again within "+writeGap.String(), func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			writes := writeIntoEtcd(ctx, t, cfg, k8s, access, key, loop)
			before := readLoops(ctx, t, "every loop's counts are read before the step", loops)
			leader := etcdLeader(ctx, t, cfg, k8s, key)
			start := time.Now()
			if err := k8s.Delete(ctx, leader); err != nil {
				t.Fatal(err)
			}
			t.Logf("pod %s, the etcd leader, deleted at %s", leader.Name, start.Format(time.RFC3339Nano))
			until(ctx, t, 5*time.Minute, "pod "+leader.Name+" is replaced and runs", func(ctx context.Context) error {
				pod := &corev1.Pod{}
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(leader), pod); err != nil {
					return err
				}
				if pod.UID == leader.UID {
					return fmt.Errorf("pod %s is the one deleted", pod.Name)
				}
				return running(pod)
			})
			t.Logf("pod %s is the etcd leader now", etcdLeader(ctx, t, cfg, k8s, key).Name)
			time.Sleep(settle)
			end := time.Now()
			history.check(t, start, end, gateBound)
			after, logs := readLoopsPast(ctx, t, end, loops)
			checkLoopsTolerating(t, loops, before, after, logs, endedWithoutStatus)
			checkWrites(ctx, t, end, writes)
			loops = append(loops, writes)
			return ctx
		}).
		Assess("deleting the ControlPlane, both API servers end by themselves within "+apiServerEndsWithin.String()+" and before etcd's StatefulSet is deleted", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			stopLoops(ctx, t, loops)
			deleteInOrder(ctx, t, cfg, k8s, key, 2)
			until(ctx, t, controlPlaneGoneIn, "the ControlPlane is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, key, &lodiav1alpha1.ControlPlane{}))
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if history != nil {
				history.stop()
			}
			closeTenant(ctx, t, k8s, key, haClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func writeIntoEtcd(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, access *tenantAccess, key client.ObjectKey, image reference.NamedTagged) apiLoopRun {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	written := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: etcdLoop}}
	create(ctx, t, access.client, written)
	server := apiServerURL(cp)
	pod := loopPod(key.Namespace, etcdLoop, apiLoop, image, server, "--write="+written.Namespace+"/"+written.Name, "--change")
	create(ctx, t, k8s, pod)
	writes := apiLoopRun{writesIntoEtcd, "outside the tenant, writing into etcd, to " + server, pod, kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())}
	readLoops(ctx, t, "the loop that writes into etcd answers on new and reused connections", []apiLoopRun{writes})
	return writes
}

func checkWrites(ctx context.Context, t *testing.T, end time.Time, writes apiLoopRun) {
	t.Helper()
	counts, logs := readLoopsPast(ctx, t, end, []apiLoopRun{writes})
	for _, mode := range []string{"fresh", "reused"} {
		gap, err := longestGap(logs[0], mode)
		if err != nil {
			t.Fatal(err)
		}
		total := counts[0].of(mode)
		t.Logf("%s on %s connections: %d answered, %d failed, %s at the longest without an answer: %q", writes.where, mode, total.OK, total.Failed, gap, failures(logs[0], mode, 0, total.Failed))
		if gap > writeGap {
			t.Errorf("%s on %s connections: no answer for %s, want one within %s", writes.where, mode, gap, writeGap)
		}
	}
}

func zonesOf(ctx context.Context, k8s client.Client, key client.ObjectKey, name string) ([]string, error) {
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: name}); err != nil {
		return nil, err
	}
	var zones []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() || running(pod) != nil {
			continue
		}
		node := &corev1.Node{}
		if err := k8s.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node); err != nil {
			return nil, err
		}
		zones = append(zones, node.Labels[corev1.LabelTopologyZone])
	}
	return zones, nil
}

func etcdLeader(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey) *corev1.Pod {
	t.Helper()
	set := &appsv1.StatefulSet{}
	var records etcd.Records
	until(ctx, t, 2*time.Minute, "three members of etcd serve the cluster on record", func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, set); err != nil {
			return err
		}
		var err error
		records, err = etcdAtRest(set, 3)
		return err
	})
	c, hangUp := dialEtcd(ctx, t, cfg, k8s, key)
	defer hangUp()
	said, err := c.Status(ctx, c.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	leader := etcdpage.ID(said.Leader)
	i := slices.IndexFunc(records.Formed.Voters, func(v etcd.Voter) bool { return v.ID == leader })
	if i < 0 {
		t.Fatalf("the etcd leader is %s, none of the voters on record %+v", leader, records.Formed.Voters)
	}
	pod := &corev1.Pod{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: records.Formed.Voters[i].Name}, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func (r *recorder) check(t *testing.T, from, to time.Time, bound time.Duration) {
	t.Helper()
	r.log(t, from, to)
	if longest := r.longestNotTrue(lodiav1alpha1.ConditionReady, from, to); longest > bound {
		t.Errorf("Ready was not True for %s, longer than %s", longest, bound)
	}
}
