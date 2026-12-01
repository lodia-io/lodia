// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"slices"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Location is where an Etcd that backup renders for cp puts its snapshots,
// as Render names its store, without a class.
func (e *Engine) Location(cp *lodiav1alpha1.ControlPlane, backup lodiav1alpha1.EtcdBackup, namespaceUID types.UID) lodiav1alpha1.SnapshotLocation {
	return *(&Store{etcd: &druidv1alpha1.Etcd{Spec: druidv1alpha1.EtcdSpec{Backup: druidv1alpha1.BackupSpec{Store: store(cp, backup, namespaceUID)}}}}).Snapshots()
}

// CopyGone deletes the copy task key names, read through reader, which must
// not be the cache, and says whether it is gone: etcd-druid keeps a task until
// its Job is gone
// (etcd-druid@v0.39.2 internal/controller/etcdcopybackupstask/reconciler.go#L187-L212).
func (e *Engine) CopyGone(ctx context.Context, c client.Client, reader client.Reader, key client.ObjectKey) (bool, error) {
	task := &druidv1alpha1.EtcdCopyBackupsTask{}
	if err := reader.Get(ctx, key, task); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("read EtcdCopyBackupsTask %s: %w", key.Name, err)
	}
	if task.DeletionTimestamp.IsZero() {
		if err := client.IgnoreNotFound(c.Delete(ctx, task, client.Preconditions{UID: &task.UID})); err != nil {
			return false, fmt.Errorf("delete EtcdCopyBackupsTask %s: %w", key.Name, err)
		}
	}
	return false, nil
}

// Writers names what may still write into a store under the names given, an
// Etcd's and its copy tasks', in namespace, listed through reader, which must
// not be the cache, by the labels etcd-druid puts on them
// (etcd-druid@v0.39.2 api/core/v1alpha1/helper.go#L284-L289,
// internal/controller/compaction/reconciler.go#L716-L724,
// internal/controller/etcdcopybackupstask/reconciler.go#L389-L396): a Job not
// being deleted, a compaction Job of the Etcd, which makes pods until it is
// (kubernetes@v1.37.3 pkg/controller/job/job_controller.go#L1139), and every
// pod outside a terminal phase, since etcd-druid lets an Etcd go once its
// objects are gone, not their pods
// (etcd-druid@v0.39.2 internal/controller/etcd/reconcile_delete.go#L56-L72).
func (e *Engine) Writers(ctx context.Context, reader client.Reader, namespace string, names ...string) ([]string, error) {
	var writers []string
	for _, name := range names {
		labels := client.MatchingLabels{druidv1alpha1.LabelManagedByKey: druidv1alpha1.LabelManagedByValue, druidv1alpha1.LabelPartOfKey: name}
		jobs := &batchv1.JobList{}
		if err := reader.List(ctx, jobs, client.InNamespace(namespace), labels); err != nil {
			return nil, fmt.Errorf("list the Jobs of %s: %w", name, err)
		}
		for _, job := range jobs.Items {
			if job.DeletionTimestamp.IsZero() {
				writers = append(writers, "Job "+job.Name)
			}
		}
		pods := &corev1.PodList{}
		if err := reader.List(ctx, pods, client.InNamespace(namespace), labels); err != nil {
			return nil, fmt.Errorf("list the pods of %s: %w", name, err)
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
				writers = append(writers, "pod "+pod.Name)
			}
		}
	}
	slices.Sort(writers)
	return slices.Compact(writers), nil
}
