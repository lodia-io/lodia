// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const (
	apiServerEndsWithin = 30 * time.Second
	controlPlaneGoneIn  = 3 * time.Minute
)

func deleteInOrder(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.WithWatch, key client.ObjectKey, apiServers int) {
	t.Helper()
	watching, cancel := context.WithTimeout(ctx, controlPlaneGoneIn+2*time.Minute)
	defer cancel()
	pods := &corev1.PodList{}
	podEvents := watchFrom(watching, t, k8s, pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	})
	etcdEvents := watchFrom(watching, t, k8s, &appsv1.StatefulSetList{}, client.InNamespace(key.Namespace), client.MatchingFields{metav1.ObjectNameField: contract.EtcdName(key.Name)})
	if len(pods.Items) != apiServers {
		t.Fatalf("%d API server pods before the delete, want %d", len(pods.Items), apiServers)
	}
	api := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
	logs := map[string]<-chan string{}
	for _, pod := range pods.Items {
		logs[pod.Name] = apiServerLog(watching, api, client.ObjectKeyFromObject(&pod))
	}
	if err := deleteControlPlane(ctx, k8s, key); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	deleted, ended := map[string]time.Time{}, map[string]bool{}
	var wrong, outlived []string
	etcdDeleted := false
	for len(ended) < apiServers || !etcdDeleted {
		var event watch.Event
		var open bool
		select {
		case event, open = <-podEvents:
		case event, open = <-etcdEvents:
		}
		if !open {
			t.Fatalf("a watch ended %s after the delete of the ControlPlane; it saw %d of %d kube-apiservers end, and the delete of etcd's StatefulSet: %t", time.Since(start).Round(time.Second), len(ended), apiServers, etcdDeleted)
		}
		switch obj := event.Object.(type) {
		case *corev1.Pod:
			if deleted[obj.Name].IsZero() && !obj.DeletionTimestamp.IsZero() {
				deleted[obj.Name] = obj.DeletionTimestamp.Add(-time.Duration(ptr.Deref(obj.DeletionGracePeriodSeconds, 0)) * time.Second)
			}
			end := containerStateOf(obj).Terminated
			if end == nil || deleted[obj.Name].IsZero() || ended[obj.Name] {
				continue
			}
			ended[obj.Name] = true
			took := end.FinishedAt.Sub(deleted[obj.Name])
			t.Logf("kube-apiserver in pod %s ended with exit code %d, %s after the delete of its pod", obj.Name, end.ExitCode, took)
			if end.ExitCode != 0 || took > apiServerEndsWithin {
				wrong = append(wrong, fmt.Sprintf("in pod %s with exit code %d after %s", obj.Name, end.ExitCode, took))
				if log, ok := logs[obj.Name]; ok {
					t.Logf("the log of kube-apiserver in pod %s since the delete:\n%s", obj.Name, <-log)
				}
			}
		case *appsv1.StatefulSet:
			if etcdDeleted || event.Type != watch.Deleted && obj.DeletionTimestamp.IsZero() {
				continue
			}
			etcdDeleted = true
			left, err := listAPIServerPods(ctx, k8s, key)
			if err != nil {
				t.Fatal(err)
			}
			for i := range left {
				if containerStateOf(&left[i]).Running != nil {
					outlived = append(outlived, left[i].Name)
				}
			}
			t.Logf("StatefulSet %s is deleted, %s after the delete of the ControlPlane; kube-apiserver still runs in the pods %v", obj.Name, time.Since(start).Round(time.Second), outlived)
		default:
			t.Fatalf("a watch broke: %v", apierrors.FromObject(event.Object))
		}
	}
	if len(wrong) > 0 {
		t.Fatalf("kube-apiserver ended %s; want exit code 0 within %s of the delete of its pod", strings.Join(wrong, " and "), apiServerEndsWithin)
	}
	if len(outlived) > 0 {
		t.Errorf("etcd's StatefulSet was deleted while kube-apiserver still ran in the pods %v", outlived)
	}
}

func watchFrom(ctx context.Context, t *testing.T, k8s client.WithWatch, list client.ObjectList, opts ...client.ListOption) <-chan watch.Event {
	t.Helper()
	if err := k8s.List(ctx, list, opts...); err != nil {
		t.Fatal(err)
	}
	w, err := watchtools.NewRetryWatcherWithContext(ctx, list.GetResourceVersion(), &cache.ListWatch{WatchFuncWithContext: func(ctx context.Context, raw metav1.ListOptions) (watch.Interface, error) {
		return k8s.Watch(ctx, list, append(slices.Clip(opts), &client.ListOptions{Raw: &raw})...)
	}})
	if err != nil {
		t.Fatal(err)
	}
	return w.ResultChan()
}

func containerStateOf(pod *corev1.Pod) corev1.ContainerState {
	for _, c := range pod.Status.ContainerStatuses {
		if c.Name == lodiav1alpha1.APIServerComponent {
			return c.State
		}
	}
	return corev1.ContainerState{}
}

func apiServerLog(ctx context.Context, api kubernetes.Interface, pod client.ObjectKey) <-chan string {
	log := make(chan string, 1)
	go func() {
		raw, err := api.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: lodiav1alpha1.APIServerComponent, Follow: true, TailLines: new(int64(0))}).DoRaw(ctx)
		if err != nil {
			raw = fmt.Appendf(raw, "\nit broke off: %v", err)
		}
		log <- string(raw)
	}()
	return log
}
