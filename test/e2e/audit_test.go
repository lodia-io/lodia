// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	auditTenant = "team-audit"
	auditClass  = "e2e-audit"
)

func auditPolicy(level lodiav1alpha1.AuditLevel) lodiav1alpha1.Audit {
	return lodiav1alpha1.Audit{Policy: lodiav1alpha1.AuditPolicy{
		OmitStages: []lodiav1alpha1.AuditStage{"RequestReceived"},
		Rules: []lodiav1alpha1.AuditPolicyRule{
			{Level: level, Resources: []lodiav1alpha1.AuditGroupResources{{Resources: []string{"configmaps"}}}},
			{Level: "None"},
		},
	}}
}

func auditEvent(ctx context.Context, logs kubernetes.Interface, k8s client.Client, key client.ObjectKey, name string) (map[string]any, string, error) {
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	}); err != nil {
		return nil, "", err
	}
	for _, pod := range pods.Items {
		raw, err := logs.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: "audit"}).DoRaw(ctx)
		if err != nil {
			return nil, "", err
		}
		scanner := bufio.NewScanner(bytes.NewReader(raw))
		scanner.Buffer(nil, 4<<20)
		for scanner.Scan() {
			var event map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &event); err != nil || event["kind"] != "Event" {
				return nil, "", fmt.Errorf("pod %s's audit container logs a line that is no event: %.200s", pod.Name, scanner.Text())
			}
			ref, _ := event["objectRef"].(map[string]any)
			if ref["resource"] == "configmaps" && ref["name"] == name && event["verb"] == "create" {
				return event, pod.Name, nil
			}
		}
	}
	return nil, "", fmt.Errorf("no API server pod's audit container logs the creation of ConfigMap %s", name)
}

func TestAuditOnKind(t *testing.T) {
	var (
		k8s    client.Client
		access *tenantAccess
		logs   kubernetes.Interface
	)
	key := client.ObjectKey{Namespace: auditTenant, Name: controlPlane}
	audited := func(ctx context.Context, t *testing.T, name string, level lodiav1alpha1.AuditLevel) string {
		t.Helper()
		var pod string
		until(ctx, t, 3*time.Minute, "the creation of ConfigMap "+name+" in the audit container's log", func(ctx context.Context) error {
			err := access.client.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name}, Data: map[string]string{"k": "v"}})
			if client.IgnoreAlreadyExists(err) != nil {
				return err
			}
			event, at, err := auditEvent(ctx, logs, k8s, key, name)
			if err != nil {
				return err
			}
			pod = at
			if event["level"] != string(level) || (event["requestObject"] != nil) != (level == "RequestResponse") {
				t.Errorf("the creation of ConfigMap %s is recorded at %v with the request %v, want %s", name, event["level"], event["requestObject"] != nil, level)
			}
			return nil
		})
		return pod
	}
	f := features.New("audit: a tenant's requests in the log of its API server's audit container, by its policy").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			logs = kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
			createTenant(ctx, t, k8s, key, auditClass, func(s *lodiav1alpha1.ControlPlaneSpec) {
				s.APIServer = &lodiav1alpha1.APIServer{Audit: auditPolicy("Metadata"), Admission: limitedAndRestricted()}
			})
			return ctx
		}).
		Assess("a request inside the tenant is an event of the audit container's log at the policy's level", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			audited(ctx, t, "first", "Metadata")
			return ctx
		}).
		Assess("its admission configuration limits core Events alone and holds the pods of every namespace without a label but kube-system", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			onlyCoreEventsOfAFloodAreRefused(ctx, t, access)
			onlyALabelLetsAPrivilegedPodIn(ctx, t, access)
			thePodsOfKubeSystemComeBack(ctx, t, access)
			return ctx
		}).
		Assess("an edit of the policy that takes admission away rolls the API server, and the next request is recorded by the new policy", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before := apiServers(ctx, t, k8s, key)
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			cp.Spec.APIServer.Audit, cp.Spec.APIServer.Admission = auditPolicy("RequestResponse"), lodiav1alpha1.Admission{}
			if err := k8s.Update(ctx, cp); err != nil {
				t.Fatal(err)
			}
			edited := time.Now()
			until(ctx, t, 5*time.Minute, "Ready=True at the edit's generation on other API server pods", func(ctx context.Context) error {
				if err := controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{}); err != nil {
					return err
				}
				for pod := range apiServers(ctx, t, k8s, key) {
					if _, old := before[pod]; old {
						return fmt.Errorf("pod %s of the old template still runs", pod)
					}
				}
				return nil
			})
			t.Logf("the API server rolled %s after the policy's edit", time.Since(edited).Round(time.Second))
			pod := audited(ctx, t, "second", "RequestResponse")
			raw, err := logs.CoreV1().Pods(key.Namespace).GetLogs(pod, &corev1.PodLogOptions{Container: "audit"}).DoRaw(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), `{"kind":"AuditGap"`) {
				t.Errorf("pod %s's copier wrote a gap record on its first start:\n%s", pod, raw)
			}
			admissionIsUpstreamsAgain(ctx, t, k8s, key, access)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, auditClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
