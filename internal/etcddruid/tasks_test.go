// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
)

func TestAFailedCopySaysWhyByItsMessageThenItsLastErrorThenItsReason(t *testing.T) {
	s := runtime.NewScheme()
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	at := metav1.NewTime(time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC))
	const deleteFailed = "could not delete job team-a/restore-1-worker: the server is currently unable to handle the request"
	for _, c := range []struct {
		name, message string
		lastError     *string
		why           string
	}{
		{"a message and a lastError", "Job has reached the specified backoff limit", new(deleteFailed), "Job has reached the specified backoff limit"},
		{"a lastError alone, on two lines", "", new(strings.Replace(deleteFailed, ": ", ":\n\t", 1)), deleteFailed},
		{"neither", "", nil, "BackoffLimitExceeded"},
	} {
		t.Run(c.name, func(t *testing.T) {
			task := &druidv1alpha1.EtcdCopyBackupsTask{
				ObjectMeta: metav1.ObjectMeta{Name: "restore-1", Namespace: "team-a"},
				Status: druidv1alpha1.EtcdCopyBackupsTaskStatus{
					Conditions: []druidv1alpha1.Condition{{
						Type: druidv1alpha1.EtcdCopyBackupsTaskFailed, Status: druidv1alpha1.ConditionTrue, Reason: "BackoffLimitExceeded", Message: c.message,
						LastTransitionTime: at, LastUpdateTime: at,
					}},
					LastError: c.lastError,
				},
			}
			copied, err := (&etcddruid.Engine{}).CopyOf(t.Context(), fake.NewClientBuilder().WithScheme(s).WithObjects(task).Build(), client.ObjectKeyFromObject(task))
			if err != nil {
				t.Fatal(err)
			}
			if why, when, failed := copied.Failed(); !failed || why != c.why || !when.Equal(at.Time) {
				t.Errorf("the copy failed %t at %s because %q, want at %s because %q", failed, when, why, at.Time, c.why)
			}
		})
	}
}

func TestTheJobPoliciesSelectTheirJobsPodsAlone(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	e := &etcddruid.Engine{}
	location := lodiav1alpha1.SnapshotLocation{Provider: "S3", Bucket: "backups", Prefix: "p"}
	var objects []client.Object
	for _, name := range []string{"dev", "other"} {
		objects = append(objects, &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-etcd", Namespace: "team-a", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: name}},
			Spec:       druidv1alpha1.EtcdSpec{Backup: druidv1alpha1.BackupSpec{Store: &druidv1alpha1.StoreSpec{Provider: new(druidv1alpha1.StorageProvider("S3")), Container: new("etcd"), Prefix: name}}},
		})
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objects...).WithStatusSubresource(&corev1.Pod{}).Build()
	pods := map[string]map[string]string{}
	for _, name := range []string{"dev", "other"} {
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"}}
		store, err := e.Get(ctx, c, cp)
		if err != nil || store == nil {
			t.Fatalf("read the Etcd of %s: %v", name, err)
		}
		meta := func(task string) metav1.ObjectMeta {
			return metav1.ObjectMeta{Name: task, Namespace: "team-a", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: name}}
		}
		if err := e.CopyTo(ctx, c, "lodia", meta(name+"-backup"), store, location); err != nil {
			t.Fatal(err)
		}
		if err := e.CopyFrom(ctx, c, meta(name+"-restore"), location, "credentials", store); err != nil {
			t.Fatal(err)
		}
		for _, task := range []string{name + "-backup", name + "-restore"} {
			pod, err := druidtest.CopyPod(ctx, c, "team-a", task)
			if err != nil {
				t.Fatal(err)
			}
			pods[name+" copy of "+task] = pod.Labels
		}
		job, err := druidtest.CompactionJob(ctx, c, "team-a", name)
		if err != nil {
			t.Fatal(err)
		}
		pods[name+" compaction"] = job.Spec.Template.Labels
		member, err := druidtest.MemberPod(ctx, c, "team-a", name, 0)
		if err != nil {
			t.Fatal(err)
		}
		pods[name+" member"] = member.Labels
		pods[name+" rehearsal of a restore"] = map[string]string{lodiav1alpha1.ControlPlaneLabel: name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent, contract.RehearsalLabel: contract.RestoreRehearsal}
		pods[name+" rehearsal of a minor step"] = map[string]string{lodiav1alpha1.ControlPlaneLabel: name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}
	}
	policies, err := e.JobPolicies(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}, egress.Default())
	if err != nil {
		t.Fatal(err)
	}
	selectors := map[string]map[string]string{"the etcd client rule": etcddruid.ClientEgress(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}).To[0].PodSelector.MatchLabels}
	for _, p := range policies {
		selectors[*p.Name] = p.Spec.PodSelector.MatchLabels
	}
	want := map[string][]string{
		"the etcd client rule": {"dev member"},
		"dev-etcd-compaction":  {"dev compaction"},
		"dev-etcd-copy":        {"dev copy of dev-backup", "dev copy of dev-restore"},
		"dev-etcd-rehearsal":   {"dev rehearsal of a restore"},
	}
	if len(selectors) != len(want) {
		t.Fatalf("the selectors are %v, want those of %d", selectors, len(want))
	}
	for selector, matchLabels := range selectors {
		var selected []string
		for name, podLabels := range pods {
			if labels.SelectorFromSet(matchLabels).Matches(labels.Set(podLabels)) {
				selected = append(selected, name)
			}
		}
		slices.Sort(selected)
		if !slices.Equal(selected, want[selector]) {
			t.Errorf("%s selects the pods of %v, want %v", selector, selected, want[selector])
		}
	}
}
