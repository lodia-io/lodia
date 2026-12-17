// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && ha && lastrelease

package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/distribution/reference"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/e2e-framework/third_party/helm"
	"sigs.k8s.io/kind/pkg/apis/config/defaults"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const publishedChart = "oci://ghcr.io/lodia-io/charts/lodia"

var breaking = regexp.MustCompile(`^[a-z]+(\([^)]*\))?!:`)

func init() { install = installLastRelease }

func installLastRelease(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
	err := helm.New(cfg.KubeconfigFile()).RunUpgrade(
		helm.WithName(release), helm.WithChart(publishedChart), helm.WithNamespace(operatorNamespace), helm.WithContext(ctx),
		helm.WithArgs("--install", "--create-namespace", "--devel"), helm.WithWait(), helm.WithTimeout("5m"))
	if err != nil {
		return ctx, fmt.Errorf("install the last release: %w", err)
	}
	return ctx, nil
}

func TestUpgradeFromTheLastRelease(t *testing.T) {
	const class = "e2e-last-release"
	var (
		k8s     client.WithWatch
		access  *tenantAccess
		loop    reference.NamedTagged
		loops   []apiLoopRun
		history *recorder
		next    lodiaImages
	)
	key := client.ObjectKey{Namespace: "team-last-release", Name: controlPlane}
	f := features.New("nightly on kind: a highly available tenant of the last release moves to the checkout's under three loops").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			last := "v" + operatorDeployment(ctx, t, k8s).Labels["app.kubernetes.io/version"]
			if title := breakSince(ctx, t, last); title != "" {
				t.Skipf("%s may break the tenants of %s", title, last)
			}
			var err error
			if next, err = buildLodia(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			if loop, err = build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop); err != nil {
				t.Fatal(err)
			}
			nodeImage = defaults.Image
			createTenant(ctx, t, k8s, key, class, func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.Version = nodeVersion(t, nodeImage)
				spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
			})
			t.Logf("the tenant is made by %s", last)
			return ctx
		}).
		Assess("the tenant is Ready, a node joins, and the loops run", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 8*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			access = openTenant(ctx, t, k8s, key)
			node := joinOneNode(ctx, t, cfg, k8s, key, access)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			loops = startLoops(ctx, t, cfg, k8s, access, key, node, loop)
			history = record(ctx, t, k8s, key)
			return ctx
		}).
		Assess("the checkout's chart moves it to another revision, Ready stays True, and each loop loses at most one request on each kind of connection, to a call etcd ended without a status", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before := readLoops(ctx, t, "every loop answers on new and reused connections", loops)
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			revision := cp.Status.Target.OperatorRevision
			start := time.Now()
			if err := next.install(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 10*time.Minute, "the tenant is Ready and Idle at another revision than "+revision, func(ctx context.Context) error {
				if err := controlPlaneReady(ctx, k8s, key, cp); err != nil {
					return err
				}
				if cp.Status.Target.OperatorRevision == revision {
					return fmt.Errorf("target.operatorRevision is still %q", revision)
				}
				if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing); c == nil || c.Reason != lodiav1alpha1.ReasonIdle {
					return fmt.Errorf("Progressing is %+v", c)
				}
				return nil
			})
			t.Logf("the tenant moved from %s to %s", revision, cp.Status.Target.OperatorRevision)
			time.Sleep(settle)
			end := time.Now()
			history.check(t, start, end, gateBound)
			after, logs := readLoopsPast(ctx, t, end, loops)
			checkLoops(t, loops, before, after, logs, endedWithoutStatus...)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if history != nil {
				history.stop()
			}
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func breakSince(ctx context.Context, t *testing.T, tag string) string {
	t.Helper()
	log := exec.CommandContext(ctx, "git", "log", "--format=%s", tag+"..HEAD")
	log.Dir = root
	titles, err := log.Output()
	if err != nil {
		t.Fatalf("git finds no changes since %s, for which it needs the tags and the whole history: %v", tag, err)
	}
	for title := range strings.Lines(string(titles)) {
		if breaking.MatchString(title) {
			return strings.TrimSpace(title)
		}
	}
	return ""
}
