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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

const (
	notWritten  = "the authentication configuration of spec.apiServer.authentication is not written: "
	nopeRefusal = notWritten + "kube-apiserver 1.37 refuses it: jwt[0].userValidationRules[0].expression: Invalid value: \"user.nope == 'x'\": compilation failed: ERROR: <input>:1:5: undefined field 'nope'\n | user.nope == 'x'\n | ....^"
	servesLast  = "; the API server serves its last valid configuration"
	servesNone  = "; the API server serves no JWT authenticator"
	allReady    = "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready; "
)

func oidc(rules ...string) []lodiav1alpha1.JWTAuthenticator {
	a := lodiav1alpha1.JWTAuthenticator{
		Issuer:               lodiav1alpha1.Issuer{URL: "https://login.example.com/realms/team-a", Audiences: []string{"team-a-cluster"}},
		ClaimValidationRules: []lodiav1alpha1.ClaimValidationRule{{Expression: "claims.tenant == 'team-a'", Message: "the token is not team-a's"}},
		ClaimMappings: lodiav1alpha1.ClaimMappings{
			Username: lodiav1alpha1.PrefixedClaimOrExpression{Expression: "'oidc:' + claims.sub"},
			Groups:   lodiav1alpha1.PrefixedClaimOrExpression{Expression: "dyn(claims.roles).map(r, 'oidc:' + r)"},
			UID:      lodiav1alpha1.ClaimOrExpression{Expression: "claims.sub"},
			Extra:    []lodiav1alpha1.ExtraMapping{{Key: "example.com/tenant", ValueExpression: "claims.tenant"}},
		},
	}
	for _, rule := range rules {
		a.UserValidationRules = append(a.UserValidationRules, lodiav1alpha1.UserValidationRule{Expression: rule})
	}
	return []lodiav1alpha1.JWTAuthenticator{a}
}

func withJWT(jwt []lodiav1alpha1.JWTAuthenticator) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(s *lodiav1alpha1.ControlPlaneSpec) {
		if s.APIServer == nil {
			s.APIServer = &lodiav1alpha1.APIServer{}
		}
		s.APIServer.Authentication = &lodiav1alpha1.Authentication{JWT: jwt}
	}
}

func authenticationConfig(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.ConfigMap {
	t.Helper()
	c := &corev1.ConfigMap{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-authentication-config"}, c); err != nil {
		t.Fatal(err)
	}
	return c
}

func egressData(t *testing.T, cp *lodiav1alpha1.ControlPlane) []byte {
	t.Helper()
	c := &corev1.ConfigMap{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-egress-selector"}, c); err != nil {
		t.Fatal(err)
	}
	return []byte(c.Data["egress-selector.yaml"])
}

func expectAuthenticationInvalid(cp *lodiav1alpha1.ControlPlane, generation int64, message string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonAuthenticationInvalid || !strings.HasPrefix(c.Message, allReady) || !strings.Contains(c.Message, message) || c.ObservedGeneration != generation {
		return fmt.Errorf("APIServerReady is %+v, want True AuthenticationInvalid with %q at generation %d", c, message, generation)
	}
	return nil
}

func TestAJWTEditReloadsAndAnInvalidOneIsNeverWritten(t *testing.T) {
	cp := running(t)
	hashed, generations := hashes(t, cp), generationsOf(t, cp)
	unchanged := func(step string) {
		t.Helper()
		if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
			t.Errorf("%s: the restart hashes are %v, then %v", step, hashed, after)
		}
	}
	if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
		t.Fatalf("without JWT authenticators Workloads writes\n%s", authn)
	}

	update(t, cp, withJWT(oidc("!user.groups.includes('oidc:suspended')")))
	testenv.Eventually(t, func() error {
		authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]
		if !strings.Contains(authn, `"url":"https://login.example.com/realms/team-a"`) || !strings.Contains(authn, `"egressSelectorType":"cluster"`) || !strings.Contains(authn, "includes") {
			return errors.New("the authentication configuration is\n" + authn)
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	unchanged("the JWT authenticators added")
	if after := generationsOf(t, cp); fmt.Sprint(after) != fmt.Sprint(generations) {
		t.Errorf("the JWT authenticators added rolled the Deployments: generations %v, then %v", generations, after)
	}
	valid := authenticationConfig(t, cp)
	taken := get(t, cp).Generation

	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(oidc("user.nope == 'x'"))(s)
		s.APIServer.ExtraArgs = map[string]lodiav1alpha1.FlagValue{"event-ttl": "2h"}
	})
	testenv.Eventually(t, func() error {
		if err := expectAuthenticationInvalid(cp, taken, "the authentication configuration of spec.apiServer.authentication is not written: kube-apiserver 1.37 refuses it: jwt[0].userValidationRules[0].expression: Invalid value: \"user.nope == 'x'\": compilation failed"); err != nil {
			return err
		}
		if !strings.Contains(strings.Join(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command, " "), "--event-ttl=2h") {
			return errors.New("the API server's Deployment does not run the edit beside the invalid configuration")
		}
		return nil
	})
	if refused := authenticationConfig(t, cp); refused.ResourceVersion != valid.ResourceVersion || refused.Data["authentication-config.yaml"] != valid.Data["authentication-config.yaml"] {
		t.Errorf("the ConfigMap was written after a configuration that does not compile:\n%s", refused.Data["authentication-config.yaml"])
	}
	unchanged("an invalid configuration")
	markAvailable(t, deployment(t, cp, "kube-apiserver"))

	update(t, cp, withJWT(oidc("!('oidc:suspended' in user.groups)")))
	testenv.Eventually(t, func() error {
		if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, "in user.groups)") {
			return errors.New("the fixed configuration is not written:\n" + authn)
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	unchanged("the configuration fixed")
}

func withoutRule(t *testing.T, crd *unstructured.Unstructured, containing string, path ...string) {
	t.Helper()
	versions, _, err := unstructured.NestedSlice(crd.Object, "spec", "versions")
	if err != nil || len(versions) != 1 {
		t.Fatalf("the CRD has versions %v: %v", versions, err)
	}
	path = append(append([]string{"schema", "openAPIV3Schema", "properties", "spec"}, path...), "x-kubernetes-validations")
	version := versions[0].(map[string]any)
	rules, _, err := unstructured.NestedSlice(version, path...)
	if err != nil {
		t.Fatal(err)
	}
	kept := slices.DeleteFunc(rules, func(r any) bool {
		return strings.Contains(r.(map[string]any)["rule"].(string), containing)
	})
	if len(kept) != len(rules)-1 {
		t.Fatalf("the CRD has %d rules on %s, not one", len(rules)-len(kept), containing)
	}
	if err := unstructured.SetNestedSlice(version, kept, path...); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions"); err != nil {
		t.Fatal(err)
	}
}

func controlPlanesCRD(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: "controlplanes.lodia.io"}, crd); err != nil {
		t.Fatal(err)
	}
	return crd
}

func updateCRD(ctx context.Context, crd *unstructured.Unstructured) error {
	current := &unstructured.Unstructured{}
	current.SetGroupVersionKind(crd.GroupVersionKind())
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(crd), current); err != nil {
		return err
	}
	crd.SetResourceVersion(current.GetResourceVersion())
	return k8s.Update(ctx, crd)
}

func serveCRD(t *testing.T, crd *unstructured.Unstructured, ns string, probe func(*lodiav1alpha1.ControlPlaneSpec), refused string) {
	t.Helper()
	if err := updateCRD(t.Context(), crd); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		cp := &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: ns},
			Spec: lodiav1alpha1.ControlPlaneSpec{
				Version:  version,
				Endpoint: loadBalancer(),
				Network:  lodiav1alpha1.Network{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			},
		}
		probe(&cp.Spec)
		got := ""
		if err := k8s.Create(t.Context(), cp, client.DryRunAll); err != nil {
			got = err.Error()
		}
		if (got == "") != (refused == "") || !strings.Contains(got, refused) {
			return fmt.Errorf("the probe ControlPlane gets %q, want %q", got, refused)
		}
		return nil
	})
}

func reportedAPIServer(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	if c := get(t, cp).Status.Components; c != nil && c.APIServer.ComponentStatus != (lodiav1alpha1.ComponentStatus{}) {
		return c.APIServer.Version
	}
	return ""
}

func serviceAccountIssuers(command []string) []string {
	var out []string
	for _, arg := range command {
		if value, found := strings.CutPrefix(arg, "--service-account-issuer="); found {
			out = append(out, value)
		}
	}
	return out
}

func expectAReplicaLoads(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	container := deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0]
	minor, ok := versions.Minor(container.Image[strings.LastIndex(container.Image, ":")+1:])
	if !ok {
		t.Fatalf("the API server's image %s has no version", container.Image)
	}
	issuers := serviceAccountIssuers(container.Command)
	file := authenticationConfig(t, cp).Data["authentication-config.yaml"]
	egress := egressData(t, cp)
	if err := authnconfig.Validate([]byte(file), issuers, egress); err != nil {
		t.Errorf("with --service-account-issuer %v Validate refuses the file Workloads keeps: %v\n%s", issuers, err, file)
	}
	if minor != envtestMinor(t) {
		return
	}
	if s, err := startTenantAPIServer(t, egress, []byte(file), issuers...); err != nil {
		t.Errorf("kube-apiserver %s with --service-account-issuer %v does not start on the file Workloads keeps: %v; %s", minor, issuers, err, s.failure())
		return
	}
	t.Logf("kube-apiserver %s with --service-account-issuer %v starts on the file Workloads keeps", minor, issuers)
}

func overlapErrors(issuer string, accepted ...string) string {
	return "kube-apiserver 1.37 refuses it: " + overlapError(issuer, accepted...)
}

func overlapError(issuer string, accepted ...string) string {
	listed := slices.Sorted(slices.Values(append([]string{issuer}, accepted...)))
	e := "jwt[0].issuer.url: Invalid value: \"" + issuer + "\": URL must not overlap with disallowed issuers: [" + strings.Join(listed, " ") + "]"
	if len(e) > 256 {
		e = e[:256] + "…"
	}
	return e
}

func conditionsWhile(t *testing.T, cp *lodiav1alpha1.ControlPlane, do func(), done func() error) []metav1.Condition {
	t.Helper()
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := k8s.List(t.Context(), list, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, &client.ListOptions{Namespace: cp.Namespace, Raw: &metav1.ListOptions{ResourceVersion: list.ResourceVersion}})
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	listed := ""
	for _, item := range list.Items {
		if item.Name == cp.Name {
			listed = item.ResourceVersion
		}
	}
	do()
	testenv.Eventually(t, func() error {
		if get(t, cp).ResourceVersion == listed {
			return errors.New("no write of the ControlPlane since the list")
		}
		return done()
	})
	current := get(t, cp).ResourceVersion
	var seen []metav1.Condition
	for last := ""; last != current; {
		select {
		case event, open := <-events.ResultChan():
			if !open {
				t.Fatal("the watch of the ControlPlanes closed")
			}
			fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane)
			if !ok {
				t.Fatalf("the watch of the ControlPlanes sent %s %+v", event.Type, event.Object)
			}
			if fresh.Name != cp.Name {
				continue
			}
			last = fresh.ResourceVersion
			if c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c != nil {
				seen = append(seen, *c)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("the watch did not reach resourceVersion %s", current)
		}
	}
	return seen
}

func expectSaidOnEveryPass(t *testing.T, cp *lodiav1alpha1.ControlPlane, generation int64, seen []metav1.Condition, refusal string) {
	t.Helper()
	reconcileNow(t, cp)
	if err := expectAt(cp, generation, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+refusal); err != nil {
		t.Errorf("the pass after: %v", err)
	}
	for _, c := range seen {
		if strings.Contains(c.Message, notWritten) && !strings.HasSuffix(c.Message, refusal) {
			t.Errorf("APIServerReady said %q, want it to end with %q", c.Message, refusal)
		}
	}
}

func stepping(issuer string) string {
	return "; the ServiceAccount issuer " + issuer + " signs after two rollouts of kube-apiserver, the first to accept it on every replica"
}

func relaxedIssuerRule(t *testing.T, ns string, probe func(*lodiav1alpha1.ControlPlaneSpec)) {
	t.Helper()
	head := controlPlanesCRD(t)
	relaxed := head.DeepCopy()
	withoutRule(t, relaxed, "a.issuer.url == self.serviceAccount.issuer")
	t.Cleanup(func() {
		if err := updateCRD(context.Background(), head.DeepCopy()); err != nil {
			t.Error(err)
		}
	})
	serveCRD(t, relaxed, ns, probe, "")
}

func TestAServiceAccountIssuerMovedOntoAJWTIssuerRemovesTheJWTAuthenticatorsWhileItIsAccepted(t *testing.T) {
	const shared = "https://login.example.com/realms/team-a"
	cp := running(t, withJWT(oidc()))
	authenticationData(t, cp, `"url":"`+shared)
	hashed := hashes(t, cp)
	relaxedIssuerRule(t, cp.Namespace, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(oidc())(s)
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: shared}
	})
	taken := get(t, cp).Generation
	refusal := notWritten + overlapErrors(shared, defaultIssuer) + servesNone
	seen := conditionsWhile(t, cp, func() {
		update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
			s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: shared}
		})
	}, func() error {
		if issuers := serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command); !slices.Equal(issuers, []string{defaultIssuer, shared}) {
			return fmt.Errorf("the API server's Deployment accepts %v", issuers)
		}
		if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
			return errors.New("the authentication configuration is\n" + authn)
		}
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+refusal+stepping(shared))
	})
	expectSaidOnEveryPass(t, cp, taken, seen, refusal+stepping(shared))
	expectAReplicaLoads(t, cp)
	if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
		t.Errorf("the restart hashes are %v, then %v", hashed, after)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	testenv.Eventually(t, func() error {
		if issuers := serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command); !slices.Equal(issuers, []string{shared, defaultIssuer}) {
			return fmt.Errorf("the API server's Deployment accepts %v", issuers)
		}
		return nil
	})
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.ServiceAccount = nil })
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	testenv.Eventually(t, func() error {
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
		issuers := get(t, cp).Status.ServiceAccount.Issuers
		if len(issuers) != 2 || issuers[0].URL != defaultIssuer || issuers[1].URL != shared || issuers[1].StoppedSigningTime == nil {
			return fmt.Errorf("status.serviceAccount.issuers is %+v, want %s kept as one that stopped", issuers, shared)
		}
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+notWritten+overlapErrors(shared, defaultIssuer)+servesNone)
	})
	stopped := get(t, cp).Status.ServiceAccount.Issuers[1].StoppedSigningTime.Time
	if again := reconcileNow(t, cp).RequeueAfter; again > time.Until(stopped.Add(8784*time.Hour))+time.Minute || again < time.Until(stopped.Add(8784*time.Hour))-time.Minute {
		t.Errorf("the pass comes again after %s, want when %s may leave, 8784 hours after %s", again, shared, stopped)
	}
	expectAReplicaLoads(t, cp)
}

func publishing(url string) *workloads.Reconciler {
	r := operatorAt(unpaused(), revision)
	r.DiscoveryURL = url
	return r
}

func publishedAt(t *testing.T, cp *lodiav1alpha1.ControlPlane, url string, change ...func(*lodiav1alpha1.ControlPlaneSpec)) string {
	t.Helper()
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}
		for _, c := range change {
			c(s)
		}
	})
	issuer := url + "/" + string(cp.UID)
	r := publishing(url)
	for range 2 {
		passOf(t, r, cp)
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
	}
	passOf(t, r, cp)
	if issuers := get(t, cp).Status.ServiceAccount.Issuers; len(issuers) != 2 || issuers[0].URL != issuer || issuers[1].URL != defaultIssuer || issuers[1].StoppedSigningTime == nil {
		t.Fatalf("status.serviceAccount.issuers is %+v after both steps, want %s signing and %s stopped", issuers, issuer, defaultIssuer)
	}
	if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
		t.Fatal(err)
	}
	return issuer
}

func unserved(signing, wanted string) string {
	return "; the ServiceAccount issuer " + signing + " is under the discovery URL " + signing[:strings.LastIndex(signing, "/")] + ", not the operator's " + wanted[:strings.LastIndex(wanted, "/")] + ", which serves no document for it, until " + wanted + " signs"
}

func TestADiscoveryURLMovedOntoAJWTIssuerRemovesTheJWTAuthenticators(t *testing.T) {
	const first, moved = "https://first.example.com/lodia", "https://oidc.example.com/lodia"
	cp := running(t)
	pause(t, cp)
	jwt := oidc()
	jwt[0].Issuer.URL = moved + "/" + string(cp.UID)
	issuer := publishedAt(t, cp, first, withJWT(jwt))
	authenticationData(t, cp, `"url":"`+jwt[0].Issuer.URL)
	g := get(t, cp).Generation
	hashed := hashes(t, cp)
	passOf(t, publishing(moved), cp)
	if issuers := serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command); !slices.Equal(issuers, []string{issuer, jwt[0].Issuer.URL, defaultIssuer}) {
		t.Errorf("the API server's Deployment accepts %v", issuers)
	}
	if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
		t.Errorf("the authentication configuration is\n%s", authn)
	}
	want := allReady + notWritten + overlapErrors(jwt[0].Issuer.URL, issuer, defaultIssuer) + servesNone + stepping(jwt[0].Issuer.URL) + unserved(issuer, jwt[0].Issuer.URL)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, want); err != nil {
		t.Error(err)
	}
	expectAReplicaLoads(t, cp)
	if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
		t.Errorf("the restart hashes are %v, then %v", hashed, after)
	}
}

func TestAPredecessorsOrphanedFileIsReplacedForATenantWhoseAPIServerRefusesIt(t *testing.T) {
	const issuer = "https://issuer.example.com/orphan"
	jwt := oidc()
	jwt[0].Issuer.URL = issuer
	predecessor := running(t, withJWT(jwt))
	written := string(authenticationData(t, predecessor, `"url":"`+issuer))

	ns := namespace(t)
	relaxedIssuerRule(t, ns, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(jwt)(s)
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	orphan := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-authentication-config", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}},
		Data:       map[string]string{"authentication-config.yaml": written},
	}
	if err := k8s.Create(t.Context(), orphan); err != nil {
		t.Fatal(err)
	}
	cp := create(t, ns, loadBalancer(), func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.Version = "v1.35.0"
		withJWT(jwt)(s)
		s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Issuer: issuer}
	})
	seen := conditionsWhile(t, cp, func() {
		setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
		setTargetAt(t, cp, "v1.35.0", revision)
		inputsReadyBesidesTheTarget(t, cp)
		for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
			markAvailable(t, eventuallyDeployment(t, cp, component))
		}
	}, func() error {
		if c := authenticationConfig(t, cp); !strings.Contains(c.Data["authentication-config.yaml"], `"jwt":[]`) || !metav1.IsControlledBy(c, get(t, cp)) {
			return fmt.Errorf("the authentication configuration, controlled by %v, is\n%s", metav1.GetControllerOf(c), c.Data["authentication-config.yaml"])
		}
		return expectAt(cp, get(t, cp).Generation, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+notWritten+overlapErrors(issuer)+servesNone)
	})
	expectSaidOnEveryPass(t, cp, get(t, cp).Generation, seen, notWritten+overlapErrors(issuer)+servesNone)
	expectAReplicaLoads(t, cp)
	hashed := hashes(t, cp)

	update(t, cp, withJWT(oidc("!('oidc:suspended' in user.groups)")))
	testenv.Eventually(t, func() error {
		if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, "in user.groups)") {
			return errors.New("the fixed configuration is not written:\n" + authn)
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	expectAReplicaLoads(t, cp)
	if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
		t.Errorf("the restart hashes are %v, then %v", hashed, after)
	}
}

func TestAStoredFileEditedByHandIntoOneTheMinorRefusesIsReplaced(t *testing.T) {
	for _, c := range []struct {
		name, from, to string
	}{
		{"a claim rule that does not compile", "claims.tenant == 'team-a'", "claims.tenant =="},
		{"an issuer reached through an egress Workloads does not configure", `"egressSelectorType":"cluster"`, `"egressSelectorType":"controlplane"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := running(t, withJWT(oidc()))
			authenticationData(t, cp, c.from)
			hashed := hashes(t, cp)
			taken := get(t, cp).Generation
			update(t, cp, withJWT(oidc("user.nope == 'x'")))
			testenv.Eventually(t, func() error { return expectAuthenticationInvalid(cp, taken, nopeRefusal+servesLast) })

			edited := authenticationConfig(t, cp)
			edited.Data["authentication-config.yaml"] = strings.Replace(edited.Data["authentication-config.yaml"], c.from, c.to, 1)
			seen := conditionsWhile(t, cp, func() {
				if err := k8s.Update(t.Context(), edited); err != nil {
					t.Fatal(err)
				}
			}, func() error {
				if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
					return errors.New("the authentication configuration is\n" + authn)
				}
				return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesNone)
			})
			expectSaidOnEveryPass(t, cp, taken, seen, nopeRefusal+servesNone)
			expectAReplicaLoads(t, cp)
			if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
				t.Errorf("the restart hashes are %v, then %v", hashed, after)
			}
		})
	}
}

func TestATenantThatNeverHadAJWTAuthenticatorIsToldItServesNone(t *testing.T) {
	cp := running(t)
	stored := authenticationConfig(t, cp)
	if authn := stored.Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
		t.Fatalf("without JWT authenticators Workloads writes\n%s", authn)
	}
	taken := get(t, cp).Generation
	seen := conditionsWhile(t, cp, func() { update(t, cp, withJWT(oidc("user.nope == 'x'"))) }, func() error {
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesNone)
	})
	expectSaidOnEveryPass(t, cp, taken, seen, nopeRefusal+servesNone)
	if after := authenticationConfig(t, cp); after.ResourceVersion != stored.ResourceVersion {
		t.Errorf("the ConfigMap was written:\n%s", after.Data["authentication-config.yaml"])
	}
}

func TestThisControlPlanesOwnValidFileIsKeptWithoutARoll(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	valid := authenticationConfig(t, cp)
	hashed, generations := hashes(t, cp), generationsOf(t, cp)
	taken := get(t, cp).Generation

	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	testenv.Eventually(t, func() error {
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast)
	})
	reconcileNow(t, cp)
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast); err != nil {
		t.Errorf("the pass after: %v", err)
	}
	if kept := authenticationConfig(t, cp); kept.ResourceVersion != valid.ResourceVersion {
		t.Errorf("the ConfigMap was written:\n%s", kept.Data["authentication-config.yaml"])
	}
	expectAReplicaLoads(t, cp)
	if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
		t.Errorf("the restart hashes are %v, then %v", hashed, after)
	}
	if after := generationsOf(t, cp); fmt.Sprint(after) != fmt.Sprint(generations) {
		t.Errorf("a refused configuration rolled the Deployments: generations %v, then %v", generations, after)
	}
}

func TestAKeptFileInJSONWithEscapesGoYAMLLacksIsSaidToBeServed(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	taken := get(t, cp).Generation
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	testenv.Eventually(t, func() error { return expectAuthenticationInvalid(cp, taken, nopeRefusal+servesLast) })

	edited := authenticationConfig(t, cp)
	compact, err := yaml.YAMLToJSON([]byte(edited.Data["authentication-config.yaml"]))
	if err != nil {
		t.Fatal(err)
	}
	file := strings.Replace(strings.ReplaceAll(string(compact), "https://", `https:\/\/`), `"message":"`, `"message":"\ud83d\ude00 `, 1)
	if err := yaml.Unmarshal([]byte(file), &map[string]any{}); err == nil {
		t.Fatalf("go-yaml reads\n%s", file)
	}
	edited.Data["authentication-config.yaml"] = file
	if err := k8s.Update(t.Context(), edited); err != nil {
		t.Fatal(err)
	}
	reconcileNow(t, cp)
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast); err != nil {
		t.Error(err)
	}
	if kept := authenticationConfig(t, cp).Data["authentication-config.yaml"]; kept != file {
		t.Errorf("the ConfigMap was written:\n%s", kept)
	}
	expectAReplicaLoads(t, cp)
}

// A wait over a refused configuration that a False count names after its own reason counts what runs and names no refusal, since nothing reads a message; a held pass over it, and a held wait that renders past the input it waits for, validate the field while the condition is not True and name the refusal; and a held wait that cannot build the render keeps the False count as it is, unless its target is one the table does not hold, which no pass under the running revision passes, where it counts what runs.
func TestAHeldPassOrAWaitOverARefusalUnderAFalseCountReportsWhatRuns(t *testing.T) {
	const (
		named   = "named"
		counted = "counted"
		kept    = "kept"
	)
	onTheDatastore := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
		applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionDatastoreReady, map[string]any{"conditions": []any{map[string]any{
			"type": lodiav1alpha1.ConditionDatastoreReady, "status": "False", "reason": "Unavailable", "message": "etcd has no quorum",
			"observedGeneration": get(t, cp).Generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
		}}})
		conditionSeen(t, cp, lodiav1alpha1.ConditionDatastoreReady)
	}
	onAHash := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
		setSecretSeen(t, cp, lodiav1alpha1.KonnectivityKubeconfigSecret, "")
	}
	held := func(wait func(*testing.T, *lodiav1alpha1.ControlPlane)) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			setTargetAt(t, cp, version, next)
			wait(t, cp)
		}
	}
	for name, c := range map[string]struct {
		trigger func(*testing.T, *lodiav1alpha1.ControlPlane)
		report  string
	}{
		"a held pass": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setTargetAt(t, cp, version, next) }, named},
		"a held wait whose target the table does not hold": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			setTargetAt(t, cp, "v1.34.1", next)
		}, counted},
		"a held pass that counts a report outside the table": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			setTargetAt(t, cp, version, next)
			testenv.Eventually(t, func() error {
				d := deployment(t, cp, "kube-apiserver")
				d.Spec.Template.Spec.Containers[0].Image = "registry.k8s.io/kube-apiserver:v1.33.2"
				return k8s.Update(t.Context(), d)
			})
			markAvailable(t, deployment(t, cp, "kube-apiserver"))
			testenv.Eventually(t, func() error {
				if got := reportedAPIServer(t, cp); got != "v1.33.2" {
					return fmt.Errorf("the API server reports %q", got)
				}
				return nil
			})
		}, named},
		"a wait on a Secret's data hash":      {onAHash, counted},
		"a held wait on a Secret's data hash": {held(onAHash), kept},
		"a wait on the datastore":             {onTheDatastore, counted},
		"a held wait on the datastore":        {held(onTheDatastore), named},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			valid := authenticationConfig(t, cp).Data["authentication-config.yaml"]
			setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
			g := get(t, cp).Generation
			update(t, cp, withJWT(oidc("user.nope == 'x'")))
			const down = "kube-apiserver has 0 of 1 replicas ready; " + nopeRefusal + servesNone
			testenv.Eventually(t, func() error {
				return expectAt(cp, g, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, down)
			})

			c.trigger(t, cp)
			markAvailable(t, deployment(t, cp, "kube-apiserver"))
			reports := func() error {
				switch c.report {
				case named:
					return expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesNone)
				case kept:
					return expectAt(cp, g, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, down)
				}
				if c := condition(t, cp); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonReady || c.ObservedGeneration != g || strings.Contains(c.Message, notWritten) {
					return fmt.Errorf("APIServerReady is %+v, want True Ready at generation %d", c, g)
				}
				return nil
			}
			testenv.Eventually(t, reports)
			reconcileNow(t, cp)
			if err := reports(); err != nil {
				t.Errorf("the pass after: %v", err)
			}
			if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; authn != valid {
				t.Errorf("the ConfigMap changed:\n%s", authn)
			}
		})
	}
}

func lifecyclePass(t *testing.T, cp *lodiav1alpha1.ControlPlane, running string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return lifecyclePassThrough(t, k8s, cp, running)
}

func lifecyclePassThrough(t *testing.T, c client.WithWatch, cp *lodiav1alpha1.ControlPlane, running string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	generation := get(t, cp).Generation
	condition := func(conditionType, status, reason string) map[string]any {
		return map[string]any{
			"type": conditionType, "status": status, "reason": reason, "message": "set by the test",
			"observedGeneration": generation, "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
		}
	}
	applyStatus(t, cp, lifecycle.FieldManager, map[string]any{"conditions": []any{condition(lodiav1alpha1.ConditionProgressing, "False", lodiav1alpha1.ReasonIdle)}})
	var others []any
	for _, conditionType := range []string{lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading} {
		others = append(others, condition(conditionType, "True", "Fine"))
	}
	applyStatus(t, cp, "test/others", map[string]any{"conditions": others})
	r := &lifecycle.Reconciler{Client: c, Reader: c, Clock: clock.RealClock{}, Revision: running, MaxConcurrentRollouts: 1000, Settling: time.Minute}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	return get(t, cp)
}

func expectLifecycle(t *testing.T, cp *lodiav1alpha1.ControlPlane, generation int64, status metav1.ConditionStatus, reason, message, revision string) {
	t.Helper()
	if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != status || c.Reason != reason || c.Message != message || c.ObservedGeneration != generation {
		t.Errorf("Ready is %+v, want %s %s %q at generation %d", c, status, reason, message, generation)
	}
	if got := cp.Status.Target.OperatorRevision; got != revision {
		t.Errorf("status.target.operatorRevision is %s after Lifecycle's pass, want %s; Progressing is %+v", got, revision, meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing))
	}
}

// A refusal of the configuration that a wait at a later generation cannot see is named again by the first pass that validates the field, past the wait, and a held pass at a later generation names it under the False count, before the grant and past it.
func TestARefusalBehindAWaitIsNamedAgainByThePassThatValidates(t *testing.T) {
	const unavailable = "kube-apiserver has 0 of 1 replicas ready"
	refusedWhileUnavailable := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) int64 {
		setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
		testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable) })
		g := get(t, cp).Generation
		update(t, cp, withJWT(oidc("user.nope == 'x'")))
		testenv.Eventually(t, func() error {
			return expectAt(cp, g, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, unavailable+"; "+nopeRefusal+servesLast)
		})
		return g
	}
	edit := func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.APIServer.ExtraArgs = map[string]lodiav1alpha1.FlagValue{"event-ttl": "2h"}
	}
	for name, c := range map[string]struct {
		refuse func(*testing.T, *lodiav1alpha1.ControlPlane) int64
		later  func(*testing.T, *lodiav1alpha1.ControlPlane)
		past   func(*testing.T, *lodiav1alpha1.ControlPlane)
		named  bool
	}{
		"AuthenticationInvalid, then Unavailable in a wait at the next generation": {
			refuse: func(t *testing.T, cp *lodiav1alpha1.ControlPlane) int64 {
				g := get(t, cp).Generation
				update(t, cp, withJWT(oidc("user.nope == 'x'")))
				testenv.Eventually(t, func() error {
					return expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast)
				})
				return g
			},
			later: func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				changeSpec(t, cp, edit)
				setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			},
			past: func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { update(t, cp, edit) },
		},
		"refused while Unavailable, then a wait at the next generation": {
			refuse: refusedWhileUnavailable,
			later:  func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { changeSpec(t, cp, edit) },
			past:   func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { update(t, cp, edit) },
		},
		"refused while Unavailable, then a held pass at the next generation": {
			refuse: refusedWhileUnavailable,
			later: func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setTargetAt(t, cp, version, next)
				update(t, cp, edit)
			},
			past:  func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setTargetAt(t, cp, version, revision) },
			named: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t, withJWT(oidc()))
			valid := authenticationConfig(t, cp)
			g := c.refuse(t, cp)
			c.later(t, cp)
			down, up := unavailable, strings.TrimSuffix(allReady, "; ")
			reason := lodiav1alpha1.ReasonReady
			if c.named {
				down, up, reason = unavailable+"; "+nopeRefusal+servesLast, allReady+nopeRefusal+servesLast, lodiav1alpha1.ReasonAuthenticationInvalid
			}
			testenv.Eventually(t, func() error {
				return expectAt(cp, g, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, down)
			})
			markAvailable(t, deployment(t, cp, "kube-apiserver"))
			testenv.Eventually(t, func() error {
				return expectAt(cp, g, metav1.ConditionTrue, reason, up)
			})
			c.past(t, cp)
			testenv.Eventually(t, func() error {
				return expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast)
			})
			if kept := authenticationConfig(t, cp); kept.ResourceVersion != valid.ResourceVersion {
				t.Errorf("the ConfigMap was written:\n%s", kept.Data["authentication-config.yaml"])
			}
		})
	}
}

func TestAHeldPassOrAWaitCountsTheServedFileOnceTheIssuerMoves(t *testing.T) {
	const first, moved = "https://first.example.com/lodia", "https://oidc.example.com/lodia"
	for name, c := range map[string]struct {
		stop    func(*testing.T, *lodiav1alpha1.ControlPlane)
		running string
	}{
		"a held pass": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setTargetAt(t, cp, version, next) }, revision},
		"a wait on a Secret's data hash": {
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setSecret(t, cp, lodiav1alpha1.KonnectivityKubeconfigSecret, "")
			}, next,
		},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			jwt := oidc()
			jwt[0].Issuer.URL = moved + "/" + string(cp.UID)
			issuer := publishedAt(t, cp, first, withJWT(jwt))
			ready := *condition(t, cp)
			stored := authenticationConfig(t, cp)
			c.stop(t, cp)
			passOf(t, publishing(first), cp)

			passOf(t, publishing(moved), cp)
			if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, ready.Message+unserved(issuer, jwt[0].Issuer.URL)); err != nil {
				t.Error(err)
			}
			if after := authenticationConfig(t, cp); after.ResourceVersion != stored.ResourceVersion {
				t.Errorf("the ConfigMap was written:\n%s", after.Data["authentication-config.yaml"])
			}
			expectAReplicaLoads(t, cp)
			expectLifecycle(t, lifecyclePassThrough(t, unpaused(), cp, c.running), ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
				"LoadBalancerReady, CertificatesReady, DatastoreReady, APIServerReady, AccessReady, AddonsApplied, Reachable and ControllersLeading are True", c.running)
			if c.running != revision {
				return
			}

			passOf(t, publishing(moved), cp)
			if issuers := serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command); !slices.Equal(issuers, []string{issuer, jwt[0].Issuer.URL, defaultIssuer}) {
				t.Errorf("the API server's Deployment accepts %v", issuers)
			}
			if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
				t.Errorf("the authentication configuration is\n%s", authn)
			}
			if err := expectAuthenticationInvalid(cp, ready.ObservedGeneration, overlapError(jwt[0].Issuer.URL, issuer, defaultIssuer)); err != nil {
				t.Error(err)
			}
			expectAReplicaLoads(t, cp)
		})
	}
}

// A held pass over a refused configuration validates the field again on every pass and says what the file it keeps serves, nothing when it cannot tell, under AuthenticationInvalid, which blocks.
func TestAHeldPassValidatesTheFieldWithWhatTheFileItKeepsServes(t *testing.T) {
	const first, moved = "https://first.example.com/lodia", "https://oidc.example.com/lodia"
	for name, lost := range map[string]bool{
		"a pass that replaced the file, its status write lost": true,
		"the issuer moved under the hold":                      false,
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			jwt := oidc()
			jwt[0].Issuer.URL = moved + "/" + string(cp.UID)
			issuer := publishedAt(t, cp, first, withJWT(jwt))
			refused := oidc("user.nope == 'x'")
			refused[0].Issuer.URL = jwt[0].Issuer.URL
			g := get(t, cp).Generation
			update(t, cp, withJWT(refused))
			passOf(t, publishing(first), cp)
			if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast); err != nil {
				t.Fatal(err)
			}
			stored := authenticationConfig(t, cp)

			setTargetAt(t, cp, version, next)
			passOf(t, publishing(first), cp)
			accepted := []string{issuer, jwt[0].Issuer.URL, defaultIssuer}
			served, notes := "", unserved(issuer, jwt[0].Issuer.URL)
			if lost {
				stopped := interceptor.NewClient(unpaused(), interceptor.Funcs{
					SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
						return errors.New("the operator stopped before its status apply")
					},
				})
				granted := &workloads.Reconciler{Client: stopped, Reader: k8s, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: next, DiscoveryURL: moved}
				if _, err := granted.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
					t.Fatal("the granted revision's pass wrote its status")
				}
				if issuers := serviceAccountIssuers(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command); !slices.Equal(issuers, accepted) {
					t.Fatalf("the API server's Deployment accepts %v, want %v", issuers, accepted)
				}
				if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
					t.Fatal("the authentication configuration is\n" + authn)
				}
				served, notes = servesNone, stepping(jwt[0].Issuer.URL)+notes
			}

			passOf(t, publishing(moved), cp)
			const refuses = "kube-apiserver 1.37 refuses it: "
			refusal := notWritten + refuses + overlapError(jwt[0].Issuer.URL, issuer, defaultIssuer) + "; " + strings.TrimPrefix(nopeRefusal, notWritten+refuses)
			if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+refusal+served+notes); err != nil {
				t.Error(err)
			}
			if lost {
				return
			}
			if after := authenticationConfig(t, cp); after.ResourceVersion != stored.ResourceVersion {
				t.Errorf("the ConfigMap was written:\n%s", after.Data["authentication-config.yaml"])
			}
			expectAReplicaLoads(t, cp)
		})
	}
}

func TestAWaitAtALaterGenerationCountsUnderTheRefusalOfTheGenerationItNames(t *testing.T) {
	cp := running(t)
	g := get(t, cp).Generation
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	testenv.Eventually(t, func() error { return expectAuthenticationInvalid(cp, g, "Invalid value: \"user.nope == 'x'\"") })
	refused := *condition(t, cp)

	changeSpec(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		s.APIServer.ExtraArgs = map[string]lodiav1alpha1.FlagValue{"event-ttl": "2h"}
	})
	reconcileNow(t, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, refused.Message); err != nil {
		t.Errorf("a wait at generation %d: %v", g+2, err)
	}
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	reconcileNow(t, cp)
	if err := expectAt(cp, g, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"); err != nil {
		t.Errorf("a wait at generation %d once the API server has no ready replica: %v", g+2, err)
	}
}

func TestAWaitAtALaterGenerationThatFixesTheFieldKeepsTheRefusal(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	g := get(t, cp).Generation
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	testenv.Eventually(t, func() error {
		return expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast)
	})

	changeSpec(t, cp, withJWT(oidc("user.username != 'x'")))
	reconcileNow(t, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast); err != nil {
		t.Errorf("a wait at generation %d, whose spec fixes the field: %v", g+2, err)
	}
}

// A held pass at a later generation whose spec fixes the field validates it and ends the refusal, at the generation it describes.
func TestAHeldPassAtALaterGenerationThatFixesTheFieldEndsTheRefusal(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	g := get(t, cp).Generation
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	testenv.Eventually(t, func() error {
		return expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast)
	})

	setTargetAt(t, cp, version, next)
	update(t, cp, withJWT(oidc("user.username != 'x'")))
	reconcileNow(t, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Errorf("a held pass at generation %d, whose spec fixes the field: %v", g+2, err)
	}
}

func TestAWaitAtALaterRefusedGenerationCountsTheValidOneItNamesAsItWas(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	ready := *condition(t, cp)

	changeSpec(t, cp, withJWT(oidc("user.nope == 'x'")))
	reconcileNow(t, cp)
	if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, ready.Message); err != nil {
		t.Errorf("a wait at generation %d, whose spec is refused, over generation %d, whose file is written: %v", get(t, cp).Generation, ready.ObservedGeneration, err)
	}
}

func TestAHeldPassAtALaterRefusedGenerationCountsTheValidOneItNamesAsItWas(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	ready := *condition(t, cp)

	setTargetAt(t, cp, version, next)
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	reconcileNow(t, cp)
	if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, ready.Message); err != nil {
		t.Errorf("a held pass at generation %d, whose spec is refused, over generation %d, whose file is written: %v", get(t, cp).Generation, ready.ObservedGeneration, err)
	}
}

const (
	refusedRunes = "the token is not acme's \u007f\u0080\u0085\u009f\ufffe\uffff"
	escapedRunes = "the token is not acme's \\u007f\\u0080\\u0085\\u009f\\ufffe\\uffff"
)

func filled(n int, tag string) string {
	return tag + strings.Repeat("\u0080", n-len([]rune(tag)))
}

func inExpression(prefix string, tag string) string {
	return prefix + filled(2048-len(prefix)-1, tag) + `"`
}

func largeAuthenticators(count int) []lodiav1alpha1.JWTAuthenticator {
	var out []lodiav1alpha1.JWTAuthenticator
	for i := range count {
		a := lodiav1alpha1.JWTAuthenticator{
			Issuer: lodiav1alpha1.Issuer{URL: fmt.Sprintf("https://issuer%d.example.com/", i), AudienceMatchPolicy: "MatchAny"},
			ClaimMappings: lodiav1alpha1.ClaimMappings{
				Username: lodiav1alpha1.PrefixedClaimOrExpression{Expression: inExpression(`claims.sub + "`, "u")},
				Groups:   lodiav1alpha1.PrefixedClaimOrExpression{Expression: inExpression(`claims.sub + "`, "g")},
				UID:      lodiav1alpha1.ClaimOrExpression{Expression: inExpression(`claims.sub + "`, "i")},
			},
		}
		for j := range 8 {
			a.Issuer.Audiences = append(a.Issuer.Audiences, filled(512, fmt.Sprintf("a%d", j)))
			a.ClaimValidationRules = append(a.ClaimValidationRules, lodiav1alpha1.ClaimValidationRule{Expression: inExpression(`claims.sub != "`, fmt.Sprintf("c%d", j)), Message: filled(256, "m")})
			a.ClaimMappings.Extra = append(a.ClaimMappings.Extra, lodiav1alpha1.ExtraMapping{Key: fmt.Sprintf("example.org/k%d", j), ValueExpression: inExpression(`claims.sub + "`, fmt.Sprintf("e%d", j))})
			a.UserValidationRules = append(a.UserValidationRules, lodiav1alpha1.UserValidationRule{Expression: inExpression(`user.username != "`, fmt.Sprintf("v%d", j)), Message: filled(256, "m")})
		}
		out = append(out, a)
	}
	return out
}

func TestAConfigurationWhoseEscapedFilePassesAConfigMapIsRefusedAndTheRestIsWritten(t *testing.T) {
	cp := running(t, withJWT(oidc()))
	taken := get(t, cp).Generation
	large := largeAuthenticators(3)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(large)(s)
		s.APIServer.ExtraArgs = map[string]lodiav1alpha1.FlagValue{"event-ttl": "2h"}
	})
	spec, err := json.Marshal(get(t, cp).Spec.APIServer.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	if len(spec) > 1<<20/2 {
		t.Fatalf("the authenticators are %d bytes of JSON, want their file to pass 1 MiB by its escapes alone", len(spec))
	}
	testenv.Eventually(t, func() error {
		if err := expectAuthenticationInvalid(cp, taken, "the authentication configuration of spec.apiServer.authentication is not written: its file of "); err != nil {
			return err
		}
		if !strings.Contains(strings.Join(deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command, " "), "--event-ttl=2h") {
			return errors.New("the API server's Deployment does not run the edit beside the refused configuration")
		}
		return nil
	})
	c := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	if !strings.Contains(c.Message, " bytes does not fit the 1048576 a ConfigMap holds"+servesLast) {
		t.Errorf("APIServerReady says %q", c.Message)
	}
}

func TestAnExpressionThatDoesNotCompileWithRunesAnApplyRefusesIsReported(t *testing.T) {
	cp := running(t)
	taken := get(t, cp).Generation
	update(t, cp, withJWT(oidc("user.nope == '\u0080\u0085'")))
	testenv.Eventually(t, func() error {
		return expectAuthenticationInvalid(cp, taken, "jwt[0].userValidationRules[0].expression: Invalid value: \"user.nope == '\\u0080\\u0085'\": compilation failed: ERROR: <input>:1:5: undefined field 'nope'\n | user.nope == '\\u0080\\u0085'")
	})
}
