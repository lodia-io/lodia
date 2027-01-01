// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcddruid runs a ControlPlane's etcd through etcd-druid, and alone names it in production code
// (docs/decisions/etcd-druid-behind-a-seam.md).
package etcddruid

import (
	"context"
	"net"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"go.lodia.io/lodia/internal/contract"
)

type Engine struct {
	Namespace  string
	Deployment string
	// Version is the tag and the digest that the operator was given. The Deployment can still run another.
	Version string
	// Poll is how often a request that etcd-druid has not served yet is looked at again, since its Deployment brings no event.
	Poll time.Duration
	// DialContext is for tests: nothing outside a cluster resolves a tenant's names.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
}

func AddToScheme(scheme *runtime.Scheme) error {
	return druidv1alpha1.AddToScheme(scheme)
}

func (e *Engine) StoreObject() client.Object { return &druidv1alpha1.Etcd{} }

func (e *Engine) StoreChanged() predicate.Funcs { return etcdChanged() }

func (e *Engine) RolloutObject() client.Object { return &appsv1.StatefulSet{} }

func (e *Engine) RolloutChanged() predicate.Funcs { return rolloutChanged() }

// ControlPlaneOf goes by the name of an Etcd or of its StatefulSet, whose owner is the Etcd and which carries no label of Lodia's
// (etcd-druid@v0.40.1 internal/component/statefulset/builder.go#L125-L140).
func (e *Engine) ControlPlaneOf(_ context.Context, obj client.Object) []reconcile.Request {
	cp, ok := contract.ControlPlaneOfEtcd(obj.GetName())
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: cp}}}
}

// Labelled selects what etcd-druid labels, the StatefulSets of its Etcds among it.
func Labelled() labels.Selector {
	return labels.SelectorFromSet(labels.Set{druidv1alpha1.LabelManagedByKey: druidv1alpha1.LabelManagedByValue})
}

func (e *Engine) SnapshotTaskObject() client.Object { return &druidv1alpha1.EtcdOpsTask{} }

func (e *Engine) CopyTaskObject() client.Object { return &druidv1alpha1.EtcdCopyBackupsTask{} }
