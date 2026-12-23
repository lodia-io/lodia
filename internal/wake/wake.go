// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package wake builds a controller's watch of its ControlPlane from the copy that its pass reads
// (docs/decisions/a-controller-wakes-for-what-it-reads.md),
// and finds the ControlPlane of what carries its label.
package wake

import (
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// On wakes for an update that keeps the resourceVersion: that is a resync.
func On(reads, wakes func(*lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane) predicate.Funcs {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*lodiav1alpha1.ControlPlane)
		after, ok2 := e.ObjectNew.(*lodiav1alpha1.ControlPlane)
		return !ok || !ok2 || before.ResourceVersion == after.ResourceVersion || !equality.Semantic.DeepEqual(wakes(reads(before)), wakes(reads(after)))
	}}
}

// Copy holds no labels, annotations, owner references or managed fields.
func Copy(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		TypeMeta: cp.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:              cp.Name,
			Namespace:         cp.Namespace,
			UID:               cp.UID,
			Generation:        cp.Generation,
			ResourceVersion:   cp.ResourceVersion,
			CreationTimestamp: cp.CreationTimestamp,
			DeletionTimestamp: cp.DeletionTimestamp.DeepCopy(),
			Finalizers:        slices.Clone(cp.Finalizers),
		},
		Spec: *cp.Spec.DeepCopy(),
	}
}

func Clear(c *lodiav1alpha1.ControlPlane) {
	c.ResourceVersion, c.CreationTimestamp, c.Finalizers = "", metav1.Time{}, nil
}

type Part uint8

const (
	Status Part = 1 << iota
	Reason
	ObservedGeneration
	// True holds the condition only while it is True.
	True
	// Whole is a controller's own condition, whose transition time the pass goes by, or which it writes back.
	Whole
)

func Conditions(cp *lodiav1alpha1.ControlPlane, parts map[string]Part) []metav1.Condition {
	var out []metav1.Condition
	for _, c := range cp.Status.Conditions {
		part, ok := parts[c.Type]
		switch {
		case !ok, part == True && c.Status != metav1.ConditionTrue:
			continue
		case part == Whole:
			out = append(out, *c.DeepCopy())
			continue
		}
		kept := metav1.Condition{Type: c.Type}
		if part&(Status|True) != 0 {
			kept.Status = c.Status
		}
		if part&Reason != 0 {
			kept.Reason = c.Reason
		}
		if part&ObservedGeneration != 0 {
			kept.ObservedGeneration = c.ObservedGeneration
		}
		out = append(out, kept)
	}
	return out
}

// Endpoint leaves of status.endpoint its apiServer, and the rest only while that is empty.
// It is for a pass that reads whether there is an endpoint, and its apiServer.
func Endpoint(c *lodiav1alpha1.ControlPlane) {
	if e := &c.Status.Endpoint; e.APIServer != (lodiav1alpha1.HostPort{}) {
		*e = lodiav1alpha1.EndpointStatus{APIServer: e.APIServer}
	}
}

func Labelled(_ context.Context, obj client.Object) []reconcile.Request {
	cp, ok := obj.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	if !ok {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: cp}}}
}
