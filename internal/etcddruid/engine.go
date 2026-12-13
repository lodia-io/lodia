// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcddruid runs a ControlPlane's etcd through etcd-druid, and alone
// names it in production code (docs/decisions/etcd-druid-behind-a-seam.md).
package etcddruid

import (
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

type Engine struct {
	Namespace  string
	Deployment string
	// Version is the tag and the digest that the operator was given. The
	// Deployment can still run another.
	Version string
	// StatusSync is etcd-druid's etcdStatusSyncPeriod.
	StatusSync time.Duration
	sightings  map[client.ObjectKey]sighting
}

func AddToScheme(scheme *runtime.Scheme) error {
	return druidv1alpha1.AddToScheme(scheme)
}

func (e *Engine) StoreObject() client.Object { return &druidv1alpha1.Etcd{} }

func (e *Engine) StoreChanged() predicate.Funcs { return etcdChanged() }

func (e *Engine) SnapshotTaskObject() client.Object { return &druidv1alpha1.EtcdOpsTask{} }

func (e *Engine) CopyTaskObject() client.Object { return &druidv1alpha1.EtcdCopyBackupsTask{} }
