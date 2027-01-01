// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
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
	runBackupReconciler(t, ns)
	backup := createBackup(t, ns, "spoken-of", nil)
	awaitBackup(t, ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))

	spoken, said := &lodiav1alpha1.Backup{}, 0
	testenv.Eventually(t, func() error {
		spoken = getBackup(t, ns, backup.Name)
		patch := client.MergeFrom(spoken.DeepCopy())
		said++
		answer := fmt.Sprintf("answer %d", said)
		meta.FindStatusCondition(spoken.Status.Conditions, lodiav1alpha1.ConditionReady).Message = answer
		if err := k8s.Status().Patch(t.Context(), spoken, patch); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		return readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, answer)(getBackup(t, ns, backup.Name))
	})

	patch := client.MergeFrom(spoken.DeepCopy())
	metav1.SetMetaDataAnnotation(&spoken.ObjectMeta, "example.com/note", "a")
	if err := k8s.Patch(t.Context(), spoken, patch); err != nil {
		t.Fatal(err)
	}
	awaitBackup(t, ns, backup.Name, readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src"))
}

func TestADenialInOtherWordsAtEachTryIsRetriedByTheBackOffAlone(t *testing.T) {
	t.Parallel()
	t.Run("the builder", func(t *testing.T) {
		ns := namespace(t)
		const name = "counted"
		denials := countDenials(t, ns, admissionregistrationv1.Create, druidv1alpha1.SchemeGroupVersion, "etcds", func() error {
			return k8s.Create(t.Context(), &druidv1alpha1.Etcd{
				ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns}, Spec: druidv1alpha1.EtcdSpec{Replicas: 1, Labels: map[string]string{"app": "etcd"}},
			}, client.DryRunAll)
		})
		createClass(t, newClass("counts", "Retain"))
		create(t, controlPlane(ns, name, "counts"))
		retriedMoreRarely(t, denials, func(last string) error {
			c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			if c == nil || c.Reason != lodiav1alpha1.ReasonRefused || !strings.HasSuffix(c.Message, last) {
				return fmt.Errorf("DatastoreReady is %+v, want it Refused with %q", c, last)
			}
			return nil
		})
	})
	t.Run("the Backup controller", func(t *testing.T) {
		ns := namespace(t)
		backup := createBackup(t, ns, "counted", nil)
		denials := countDenials(t, ns, admissionregistrationv1.Update, lodiav1alpha1.GroupVersion, "backups", func() error {
			return k8s.Patch(t.Context(), backup.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"probe":"a"}}}`)), client.DryRunAll)
		})
		runBackupReconciler(t, ns)
		retriedMoreRarely(t, denials, func(last string) error {
			return readyIs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, last)(getBackup(t, ns, backup.Name))
		})
	})
}

func countDenials(t *testing.T, ns string, operation admissionregistrationv1.OperationType, gv schema.GroupVersion, resource string, probe func() error) *atomic.Int32 {
	t.Helper()
	denials := new(atomic.Int32)
	hook := testenv.DenyingWith(t, http.StatusForbidden, func() string { return fmt.Sprintf("denial %d", denials.Add(1)) })
	configuration := testenv.RefusingWebhook(hook, admissionregistrationv1.RuleWithOperations{
		Operations: []admissionregistrationv1.OperationType{operation},
		Rule:       admissionregistrationv1.Rule{APIGroups: []string{gv.Group}, APIVersions: []string{gv.Version}, Resources: []string{resource}},
	}, &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: ns}})
	create(t, configuration)
	t.Cleanup(func() { _ = client.IgnoreNotFound(k8s.Delete(context.Background(), configuration)) })
	testenv.Eventually(t, func() error {
		if err := probe(); !apierrors.IsForbidden(err) {
			return fmt.Errorf("the webhook denies no %s yet: %w", resource, err)
		}
		return nil
	})
	return denials
}

func retriedMoreRarely(t *testing.T, denials *atomic.Int32, told func(last string) error) {
	t.Helper()
	count, since := denials.Load(), time.Now()
	testenv.Eventually(t, func() error {
		if now := denials.Load(); now != count {
			count, since = now, time.Now()
		}
		if time.Since(since) < 3*time.Second {
			return fmt.Errorf("denial %d came less than 3 seconds ago", count)
		}
		return told(fmt.Sprintf("denied the request: denial %d", count))
	})
}
