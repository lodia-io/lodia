// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/distribution/reference"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	componentLoop = apiLoop + "-component"
	refusedWithin = 15 * time.Second
)

func componentCredential(key client.ObjectKey) *lodiav1alpha1.ComponentCredential {
	return &lodiav1alpha1.ComponentCredential{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name + ".e2e", Namespace: key.Namespace},
		Spec:       &lodiav1alpha1.ComponentCredentialSpec{Access: lodiav1alpha1.ComponentAccessClusterAdmin},
	}
}

func credentialIs(ctx context.Context, k8s client.Client, cc *lodiav1alpha1.ComponentCredential, status metav1.ConditionStatus, reason string) error {
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cc), cc); err != nil {
		return err
	}
	c := meta.FindStatusCondition(cc.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil || c.Status != status || c.Reason != reason {
		return fmt.Errorf("Ready is %+v, want %s, %s", c, status, reason)
	}
	return nil
}

func credentialEndsAtItsDeletion(ctx context.Context, t *testing.T, management kubernetes.Interface, k8s client.Client, key client.ObjectKey, image reference.NamedTagged) {
	t.Helper()
	cc := componentCredential(key)
	create(ctx, t, k8s, cc)
	until(ctx, t, time.Minute, "ComponentCredential "+cc.Name+" is Ready, Issued", func(ctx context.Context) error {
		return credentialIs(ctx, k8s, cc, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	})
	pod := loopPod(key.Namespace, componentLoop, lodiav1alpha1.ComponentCredentialSecretName(cc.Name), image, "")
	create(ctx, t, k8s, pod)
	defer func() {
		if err := client.IgnoreNotFound(k8s.Delete(context.Background(), pod)); err != nil {
			t.Error(err)
		}
	}()
	until(ctx, t, 2*time.Minute, "pod "+pod.Name+" reads the tenant through "+lodiav1alpha1.APIServerServiceURL(key.Namespace, key.Name), func(ctx context.Context) error {
		_, _, err := readLoop(ctx, management, pod)
		return err
	})
	deleted := time.Now()
	if err := k8s.Delete(ctx, cc); err != nil {
		t.Fatal(err)
	}
	until(ctx, t, time.Minute, "ComponentCredential "+cc.Name+" is gone", func(ctx context.Context) error {
		return gone(k8s.Get(ctx, client.ObjectKeyFromObject(cc), &lodiav1alpha1.ComponentCredential{}))
	})
	var refused time.Time
	until(ctx, t, time.Minute, "pod "+pod.Name+"'s reads are refused with 401", func(ctx context.Context) error {
		raw, err := management.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			return err
		}
		if refused = firstRefusal(string(raw), deleted); refused.IsZero() {
			return fmt.Errorf("no read started after the deletion at %s is refused with 401", deleted.UTC().Format(time.RFC3339Nano))
		}
		return nil
	})
	if took := refused.Sub(deleted); took > refusedWithin {
		t.Errorf("the first read refused with 401 started %s after the deletion, want within %s", took, refusedWithin)
	}
	quiet := refused.Add(apiLoopTimeout)
	until(ctx, t, time.Minute, "pod "+pod.Name+" has counted 10 s of reads past "+quiet.UTC().Format(time.RFC3339Nano), func(ctx context.Context) error {
		raw, err := management.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			return err
		}
		at, last, err := countsAround(string(raw), quiet)
		switch {
		case err != nil:
			return err
		case last.Time.Before(quiet.Add(10 * time.Second)):
			return fmt.Errorf("its last count is at %s", last.Time)
		case last.Fresh.OK != at.Fresh.OK || last.Reused.OK != at.Reused.OK:
			t.Errorf("reads succeeded after the first 401: %+v at %s, %+v at %s", at, at.Time, last, last.Time)
		}
		return nil
	})
}

func firstRefusal(log string, since time.Time) time.Time {
	for line := range strings.Lines(log) {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "failed" || !strings.Contains(line, "status 401") {
			continue
		}
		if at, err := time.Parse(time.RFC3339Nano, fields[1]); err == nil && !at.Before(since) {
			return at
		}
	}
	return time.Time{}
}

func countsAround(log string, at time.Time) (loopCounts, loopCounts, error) {
	var first, last loopCounts
	found := false
	for line := range strings.Lines(log) {
		raw, ok := strings.CutPrefix(line, "counts ")
		if !ok {
			continue
		}
		var counts loopCounts
		if err := json.Unmarshal([]byte(raw), &counts); err != nil {
			return loopCounts{}, loopCounts{}, err
		}
		if !found && !counts.Time.Before(at) {
			first, found = counts, true
		}
		last = counts
	}
	if !found {
		return loopCounts{}, loopCounts{}, fmt.Errorf("no counts at or after %s", at)
	}
	return first, last, nil
}
