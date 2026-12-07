// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/testenv"
)

func apiServerIssuers(t *testing.T, cp *lodiav1alpha1.ControlPlane) []string {
	t.Helper()
	return serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command)
}

func listedIssuers(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var out []string
	for _, e := range get(t, cp).Status.ServiceAccount.Issuers {
		entry := e.URL
		if e.StoppedSigningTime != nil {
			entry += " stopped"
		}
		out = append(out, entry)
	}
	return strings.Join(out, ", ")
}

func expectIssuers(t *testing.T, cp *lodiav1alpha1.ControlPlane, template []string, listed string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if got := apiServerIssuers(t, cp); !slices.Equal(got, template) {
			return fmt.Errorf("the API server accepts %v, want %v", got, template)
		}
		if got := listedIssuers(t, cp); got != listed {
			return fmt.Errorf("status.serviceAccount.issuers is %q, want %q", got, listed)
		}
		return nil
	})
}

func TestAnIssuerChangeTakesTwoRolloutsAndKeepsTheIssuerItReplaces(t *testing.T) {
	const issuer = "https://issuer.example.com/dev"
	cp := running(t)
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	taken := get(t, cp).Generation
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
	testenv.Eventually(t, func() error {
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, allReady+strings.TrimPrefix(stepping(issuer), "; "))
	})
	if jwks := "--service-account-jwks-uri=" + defaultIssuer + "/openid/v1/jwks"; !slices.Contains(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command, jwks) {
		t.Errorf("the first step does not keep %s", jwks)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectIssuers(t, cp, []string{issuer, defaultIssuer}, issuer+", "+defaultIssuer)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) {
		s.ObservedGeneration = deployment(t, cp, "kube-apiserver").Generation
		s.UpdatedReplicas, s.TerminatingReplicas = 1, new(int32(1))
	})
	testenv.Eventually(t, func() error {
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
			allReady+"the ServiceAccount issuer "+issuer+" signs once kube-apiserver has rolled out on every replica, and 1 replicas of an older template terminate")
	})
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectIssuers(t, cp, []string{issuer, defaultIssuer}, issuer+", "+defaultIssuer+" stopped")
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	if jwks := "--service-account-jwks-uri=" + issuer + "/openid/v1/jwks"; !slices.Contains(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command, jwks) {
		t.Errorf("the second step does not write %s", jwks)
	}
}

func TestALostStatusApplyOrARefusedWriteLosesNoIssuer(t *testing.T) {
	const issuer = "https://issuer.example.com/dev"
	t.Run("a lost status apply", func(t *testing.T) {
		cp := running(t)
		pause(t, cp)
		update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
			s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
		})
		lost := interceptor.NewClient(unpaused(), interceptor.Funcs{
			SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
				return errors.New("the operator stopped before its status apply")
			},
		})
		r := operatorAt(lost, revision)
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
			t.Fatal("the pass wrote its status")
		}
		expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer)
		passOf(t, operatorAt(unpaused(), revision), cp)
		expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
	})
	t.Run("a refused write of the first step", func(t *testing.T) {
		cp := running(t)
		pause(t, cp)
		update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
			s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
		})
		refusing := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "Deployment" && keyOf(t, obj).Name == "dev-kube-apiserver" {
				return apierrors.NewForbidden(appsv1.Resource("deployments"), "dev-kube-apiserver", errors.New("denied by a policy"))
			}
			return c.Apply(ctx, obj, opts...)
		}})
		if err := heldPass(t, operatorAt(refusing, revision), cp); !apistatus.Refused(err) {
			t.Fatalf("a pass whose API server Deployment is refused returned %v", err)
		}
		expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
		passOf(t, operatorAt(unpaused(), revision), cp)
		expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
	})
}

func TestAHeldPassTakesNoStepAndTheGrantTakesIt(t *testing.T) {
	const issuer = "https://issuer.example.com/dev"
	cp := running(t)
	pause(t, cp)
	setTargetAt(t, cp, version, next)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	passOf(t, operatorAt(unpaused(), revision), cp)
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	passOf(t, operatorAt(unpaused(), next), cp)
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
}

func TestAJWTAuthenticatorNamingAnIssuerAReplicaAcceptsIsWrittenOnceThatIssuerLeaves(t *testing.T) {
	const kept = "https://kept.example.com/dev"
	cp := running(t, withJWT(oidc()))
	pause(t, cp)
	r := operatorAt(unpaused(), revision)
	stopped := func(at time.Time) {
		t.Helper()
		applyStatus(t, cp, "test/issuers", map[string]any{"serviceAccount": map[string]any{"issuers": []any{
			map[string]any{"url": kept, "stoppedSigningTime": at.UTC().Format(time.RFC3339)},
		}}})
	}
	stopped(time.Now().Add(-time.Hour))
	passOf(t, r, cp)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, r, cp)
	expectIssuers(t, cp, []string{defaultIssuer, kept}, defaultIssuer+", "+kept+" stopped")
	stopped(time.Now().Add(-8784*time.Hour - time.Hour))

	jwt := append(oidc(), oidc()[0])
	jwt[1].Issuer.URL = kept
	taken := get(t, cp).Generation
	update(t, cp, withJWT(jwt))
	file := func() string { return authenticationConfig(t, cp).Data["authentication-config.yaml"] }
	pending := allReady + "the ServiceAccount issuer " + kept + " keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it"
	passOf(t, r, cp)
	if got := apiServerIssuers(t, cp); !slices.Equal(got, []string{defaultIssuer}) {
		t.Errorf("the API server accepts %v, want the kept issuer pruned with the edit that names it", got)
	}
	if strings.Contains(file(), `"url":"`+kept) || !strings.Contains(file(), `"url":"`+jwt[0].Issuer.URL) {
		t.Errorf("while a replica may accept %s the authentication configuration is\n%s", kept, file())
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, pending); err != nil {
		t.Error(err)
	}
	if err := k8s.Delete(t.Context(), authenticationConfig(t, cp)); err != nil {
		t.Fatal(err)
	}
	passOf(t, r, cp)
	if strings.Contains(file(), `"url":"`+kept) || !strings.Contains(file(), `"url":"`+jwt[0].Issuer.URL) {
		t.Errorf("written again while a replica may accept %s, the authentication configuration is\n%s", kept, file())
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, pending); err != nil {
		t.Error(err)
	}
	applyStatus(t, cp, "test/issuers", map[string]any{})
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer+", "+kept+" stopped")

	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, r, cp)
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	if strings.Contains(file(), `"url":"`+kept) {
		t.Errorf("on the pass that finds the template without %s rolled out, which status still listed, the authentication configuration is\n%s", kept, file())
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, pending); err != nil {
		t.Error(err)
	}
	passOf(t, r, cp)
	if !strings.Contains(file(), `"url":"`+kept) {
		t.Errorf("once %s left status the authentication configuration is\n%s", kept, file())
	}
	if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Error(err)
	}
}

func TestAHeldWaitKeepsTheNoteOfJWTAuthenticatorsKeptOut(t *testing.T) {
	const kept = "https://kept.example.com/dev"
	cp := running(t, withJWT(oidc()))
	pause(t, cp)
	r := operatorAt(unpaused(), revision)
	stopped := func(at time.Time) {
		t.Helper()
		applyStatus(t, cp, "test/issuers", map[string]any{"serviceAccount": map[string]any{"issuers": []any{
			map[string]any{"url": kept, "stoppedSigningTime": at.UTC().Format(time.RFC3339)},
		}}})
	}
	stopped(time.Now().Add(-time.Hour))
	passOf(t, r, cp)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, r, cp)
	expectIssuers(t, cp, []string{defaultIssuer, kept}, defaultIssuer+", "+kept+" stopped")
	stopped(time.Now().Add(-8784*time.Hour - time.Hour))
	jwt := append(oidc(), oidc()[0])
	jwt[1].Issuer.URL = kept
	update(t, cp, withJWT(jwt))
	passOf(t, r, cp)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	passOf(t, r, cp)
	note := "the ServiceAccount issuer " + kept + " keeps out the JWT authenticators of spec.apiServer.authentication with that issuer until no replica of the API server accepts it"
	unavailable := condition(t, cp)
	if unavailable.Status != metav1.ConditionFalse || !strings.HasSuffix(unavailable.Message, "; "+note) {
		t.Fatalf("APIServerReady is %+v, want False ending with %q", unavailable, note)
	}

	setTargetAt(t, cp, version, next)
	applyStatus(t, cp, "test/datastore", map[string]any{})
	passOf(t, r, cp)
	if got := condition(t, cp); got.Status != unavailable.Status || got.Reason != unavailable.Reason || got.Message != unavailable.Message || got.ObservedGeneration != unavailable.ObservedGeneration {
		t.Errorf("a held wait for status.datastore.etcdServers left APIServerReady %+v, want it kept as it is, %+v", got, unavailable)
	}
}

func TestDiscoveryUnsupportedStandsOnEveryPassAndHoldsNothing(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}
	})
	note := allReady + "the ServiceAccount issuer stays " + defaultIssuer + ": spec.serviceAccount.discovery is Public, and the operator has no discovery.url"
	unpublished := operatorAt(unpaused(), revision)
	passOf(t, unpublished, cp)
	g := get(t, cp).Generation
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, note); err != nil {
		t.Errorf("a pass: %v", err)
	}
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	setSecret(t, cp, lodiav1alpha1.KonnectivityKubeconfigSecret, "")
	passOf(t, unpublished, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, note); err != nil {
		t.Errorf("a wait: %v", err)
	}
	createSecrets(t, cp, "one")
	setTargetAt(t, cp, version, next)
	passOf(t, unpublished, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, note); err != nil {
		t.Errorf("a held pass: %v", err)
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, revision); after.Status.Target.OperatorRevision != revision {
		t.Errorf("Lifecycle left status.target.operatorRevision at %s under DiscoveryUnsupported, want %s granted", after.Status.Target.OperatorRevision, revision)
	}
}

func TestAReleaseBetweenTheTwoStepsIsGrantedAtOnceOnceNoOlderReplicaIsLeft(t *testing.T) {
	const issuer = "https://issuer.example.com/dev"
	cp := running(t, closedWindow)
	pause(t, cp)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	passOf(t, operatorAt(unpaused(), revision), cp)
	applyStatus(t, cp, "test/datastore", map[string]any{"datastore": map[string]any{
		"etcdServers":     []any{map[string]any{"host": "dev-etcd-client." + cp.Namespace + ".svc", "port": int64(2379)}},
		"desiredReplicas": int64(1), "readyReplicas": int64(1), "updatedReplicas": int64(1),
	}})
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.TerminatingReplicas = new(int32(1)) })
	passOf(t, operatorAt(unpaused(), next), cp)
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
	if updated := get(t, cp).Status.Components.APIServer.UpdatedReplicas; updated == nil || *updated != 0 {
		t.Errorf("status.components.apiServer.updatedReplicas is %d while a replica of the older template terminates, want 0", ptr.Deref(updated, -1))
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision || after.Status.Target.ScheduleTime == nil {
		t.Fatalf("Lifecycle left status.target at %+v in a closed window while a replica of the older template terminates, want %s scheduled for the window", after.Status.Target, revision)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, operatorAt(unpaused(), next), cp)
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != next || after.Status.Target.ScheduleTime != nil {
		t.Fatalf("Lifecycle left status.target at %+v in a closed window between the two steps, want %s at once", after.Status.Target, next)
	}
	passOf(t, operatorAt(unpaused(), next), cp)
	expectIssuers(t, cp, []string{issuer, defaultIssuer}, issuer+", "+defaultIssuer)
}

func TestAHeldPassTriesTheIssuersTheGrantRenders(t *testing.T) {
	const issuer = "https://issuer.example.com/dev"
	cp := running(t)
	pause(t, cp)
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	var tried []string
	capturing := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if dryRun(opts) && kindOf(t, obj) == "Deployment" && keyOf(t, obj).Name == "dev-kube-apiserver" {
			raw, err := json.Marshal(obj)
			if err != nil {
				return err
			}
			var d appsv1.Deployment
			if err := json.Unmarshal(raw, &d); err != nil {
				return err
			}
			tried = serviceAccountIssuers(d.Spec.Template.Spec.Containers[0].Command)
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(capturing, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass under the refusal returned %v", err)
	}
	if want := []string{defaultIssuer, issuer}; !slices.Equal(tried, want) {
		t.Errorf("the held pass tried the API server's Deployment with the issuers %v, want the grant's %v", tried, want)
	}
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
}
