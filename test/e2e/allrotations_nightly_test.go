// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && hold

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/distribution/reference"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const stopsOfThreeMembersInTwoRolls = 6

func TestEveryRotationAtOnce(t *testing.T) {
	var (
		k8s       client.WithWatch
		access    *tenantAccess
		node      string
		loops     []apiLoopRun
		history   *recorder
		rotations map[lodiav1alpha1.RotationCredential]*lodiav1alpha1.CredentialRotation
	)
	key := client.ObjectKey{Namespace: "team-rotations", Name: controlPlane}
	const class = "e2e-rotations"
	gateway := tenantsGateway(key.Namespace)
	f := features.New("a rotation of every credential at once, of a tenant behind the Gateway with three API servers and three members of etcd, under a loop outside and one in a pod").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			clusterTraffic(ctx, t, k8s)
			createGateway(ctx, t, k8s, gateway)
			createTenant(ctx, t, k8s, key, class, behindTheGateway(key.Namespace), func(spec *lodiav1alpha1.ControlPlaneSpec) {
				spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
				spec.APIServer = &lodiav1alpha1.APIServer{Replicas: 3}
			})
			return ctx
		}).
		Assess("the tenant is Ready, a node joins, and a loop outside and one in a pod get answers", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 8*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			kubeconfig := requestKubeconfig(ctx, t, k8s, key)
			throughTheGateway(kubeconfig)
			access = connect(t, kubeconfig)
			nodeImages = []reference.NamedTagged{execImage(ctx, t, access)}
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			loops = slices.DeleteFunc(startLoops(ctx, t, cfg, k8s, access, key, node, image), func(l apiLoopRun) bool { return l.role == writesThroughTheTunnel })
			history = record(ctx, t, k8s, key)
			return ctx
		}).
		Assess("eight CredentialRotations made in one breath: the five that cut nobody off are Completed and the other three in their grace, with the node Ready all the while and no request lost but to a member of etcd that stopped", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before := readLoops(ctx, t, "every loop's counts are read before the rotations", loops)
			rotationPolicyInForce(ctx, t, k8s)
			start := time.Now()
			rotations = map[lodiav1alpha1.RotationCredential]*lodiav1alpha1.CredentialRotation{}
			for _, credential := range []lodiav1alpha1.RotationCredential{
				lodiav1alpha1.RotationCredentialClusterCA, lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.RotationCredentialClientCA, lodiav1alpha1.RotationCredentialEtcdCA,
				lodiav1alpha1.RotationCredentialFrontProxyCA, lodiav1alpha1.RotationCredentialKubeconfigRequestCA, lodiav1alpha1.RotationCredentialServiceAccountKey, lodiav1alpha1.RotationCredentialEncryptionKey,
			} {
				spec := lodiav1alpha1.CredentialRotationSpec{Credential: credential}
				if credential == lodiav1alpha1.RotationCredentialEncryptionKey {
					spec.GracePeriodSeconds = new(int64)
				}
				rotations[credential] = createRotation(ctx, t, k8s, key, strings.ToLower(string(credential)), spec)
			}
			for _, credential := range []lodiav1alpha1.RotationCredential{
				lodiav1alpha1.RotationCredentialClientCA, lodiav1alpha1.RotationCredentialFrontProxyCA, lodiav1alpha1.RotationCredentialEncryptionKey, lodiav1alpha1.RotationCredentialEtcdCA, lodiav1alpha1.RotationCredentialClusterCA,
			} {
				rotationReads(ctx, t, k8s, rotations[credential], lodiav1alpha1.ReasonCompleted, 50*time.Minute)
			}
			for _, credential := range []lodiav1alpha1.RotationCredential{lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.RotationCredentialKubeconfigRequestCA} {
				rotationReads(ctx, t, k8s, rotations[credential], lodiav1alpha1.ReasonPrepared, 5*time.Minute)
			}
			end := time.Now()
			t.Logf("five of the eight rotations took %s to Completed", end.Sub(start).Round(time.Second))
			saKey := rotations[lodiav1alpha1.RotationCredentialServiceAccountKey]
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(saKey), saKey); err != nil {
				t.Fatal(err)
			}
			if c := meta.FindStatusCondition(saKey.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Reason != lodiav1alpha1.ReasonPreparing && c.Reason != lodiav1alpha1.ReasonPrepared {
				t.Errorf("the rotation of the ServiceAccount key is %+v, want it Preparing or Prepared", c)
			}
			stayedReady(ctx, t, access, []string{node}, start)
			history.log(t, start, end)
			after, logs := readLoopsPast(ctx, t, end.Add(apiLoopTimeout+time.Second), loops)
			lostToEtcdAlone(t, loops, before, after, logs)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if history != nil {
				history.stop()
			}
			if k8s == nil {
				return ctx
			}
			if err := client.IgnoreNotFound(k8s.Delete(ctx, gateway)); err != nil {
				t.Error(err)
			}
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func lostToEtcdAlone(t *testing.T, loops []apiLoopRun, before, after []loopCounts, logs []string) {
	t.Helper()
	for i, l := range loops {
		for _, mode := range []string{"fresh", "reused"} {
			from, to := before[i].of(mode), after[i].of(mode)
			lost := failures(logs[i], mode, from.Failed, to.Failed)
			where := fmt.Sprintf("%s on %s connections", l.where, mode)
			t.Logf("%s: %d answered, %d failed: %q", where, to.OK-from.OK, to.Failed-from.Failed, lost)
			if other := slices.DeleteFunc(slices.Clone(lost), func(err string) bool { return tolerable(err, endedWithoutStatus) }); len(other) > 0 || len(lost) > stopsOfThreeMembersInTwoRolls || int64(len(lost)) != to.Failed-from.Failed {
				t.Errorf("%s: %d requests failed, %d of them not as a call that etcd ended, want at most %d that etcd ended", where, to.Failed-from.Failed, len(other), stopsOfThreeMembersInTwoRolls)
			}
			if expected := apiLoopRate * after[i].Time.Sub(before[i].Time).Seconds(); float64(to.OK-from.OK) < 0.95*expected {
				t.Errorf("%s: %d answered, want at least 95%% of %.0f", where, to.OK-from.OK, expected)
			}
		}
	}
}
