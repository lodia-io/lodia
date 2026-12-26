// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"fmt"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/testenv"
)

func TestAMessageBringsTheBuilderAPassOnlyFromAConditionThatItDoesNotWrite(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const name = "spoken-of"
	createClass(t, newClass("speaks", "Retain"))
	create(t, controlPlane(ns, name, "speaks"))
	waitEtcd(t, ns, name, namesGeneration(1))
	readyOn(t, ns, name, 1)
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
	key := client.ObjectKey{Namespace: ns, Name: name}
	cp := getControlPlane(t, ns, name)

	said := 0
	testenv.Eventually(t, func() error {
		before := managerReads.passesOf(key)
		said++
		buildertest.SetCondition(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, fmt.Sprintf("answer %d", said))
		time.Sleep(time.Second)
		if after := managerReads.passesOf(key); after != before {
			return fmt.Errorf("another message of DatastoreReady, which the builder writes, had it read the ControlPlane %d times", after-before)
		}
		return nil
	})

	buildertest.SetCondition(t, k8s, cp, lodiav1alpha1.ConditionReachable, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, "a")
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
	buildertest.SetCondition(t, k8s, cp, lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "an answer")
	buildertest.SetCondition(t, k8s, cp, lodiav1alpha1.ConditionReachable, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, "b")
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "has quorum")
}

func TestAMessageOfItsOwnBringsNoPassOverABackup(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	runBackupReconciler(t, &source{ns: ns})
	backup := createBackup(t, ns, "spoken-of", nil)
	awaitBackup(t, ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))

	spoken := getBackup(t, ns, backup.Name)
	patch := client.MergeFrom(spoken.DeepCopy())
	meta.FindStatusCondition(spoken.Status.Conditions, lodiav1alpha1.ConditionReady).Message = "an answer"
	if err := k8s.Status().Patch(t.Context(), spoken, patch); err != nil {
		t.Fatal(err)
	}
	consistently(t, func() error {
		return readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "an answer")(getBackup(t, ns, backup.Name))
	})

	patch = client.MergeFrom(spoken.DeepCopy())
	metav1.SetMetaDataAnnotation(&spoken.ObjectMeta, "example.com/note", "a")
	if err := k8s.Patch(t.Context(), spoken, patch); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
}
