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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/controlplane"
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

func withARefusedFile(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := running(t, withJWT(oidc()))
	refuse(t, cp.Namespace, "", "configmaps", cp.Name+"-authentication-config", authenticationConfig(t, cp))
	jwt := oidc()
	jwt[0].Issuer.URL = "https://other.example.com"
	update(t, cp, withJWT(jwt))
	testenv.Eventually(t, func() error { return refusesTheFile(t, cp) })
	return cp
}

func refusesTheFile(t *testing.T, cp *lodiav1alpha1.ControlPlane) error {
	t.Helper()
	if c := condition(t, cp); c == nil || c.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(c.Message, "ConfigMap "+cp.Name+"-authentication-config") {
		return fmt.Errorf("APIServerReady is %+v, want the refusal of the authentication file", c)
	}
	return nil
}

func TestAHeldPassCreatesTheAPIServerOnTheStoredEgressFileWhichTheGrantRolls(t *testing.T) {
	t.Parallel()
	createdOnTheStoredFile(t, "egress-selector", "egress-selector.yaml", func(file string) string {
		return file + "# as another release renders it\n"
	})
}

func TestAHeldPassCreatesTheAPIServerOnTheStoredAnonymousSectionWhichTheGrantRolls(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(string) string{
		"another anonymous section":      func(file string) string { return strings.Replace(file, `{"path":"/healthz"},`, "", 1) },
		"a field that nobody can decode": func(file string) string { return strings.Replace(file, `"jwt":`, `"edited":true,"jwt":`, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			createdOnTheStoredFile(t, "authentication-config", "authentication-config.yaml", change)
		})
	}
}

func createdOnTheStoredFile(t *testing.T, suffix, key string, change func(string) string) {
	t.Helper()
	cp := running(t, withJWT(oidc()))
	onTheRendered := hashes(t, cp)["kube-apiserver"]
	pause(t, cp)
	file := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-" + suffix}}
	var rendered, stored string
	byHand(t, file, func() {
		rendered = file.Data[key]
		stored = change(rendered)
		file.Data[key] = stored
	})
	if stored == rendered {
		t.Fatalf("the change leaves the file as it is rendered\n%s", rendered)
	}
	if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
		t.Fatal(err)
	}
	holds := func(want string) {
		t.Helper()
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(file), file); err != nil {
			t.Fatal(err)
		}
		if file.Data[key] != want {
			t.Errorf("the stored file holds\n%s\nwant\n%s", file.Data[key], want)
		}
	}

	held := operatorAt(unpaused(), next)
	passOf(t, held, cp)
	holds(stored)
	if created := hashes(t, cp)["kube-apiserver"]; created == onTheRendered {
		t.Errorf("the Deployment a held pass created hashes %s, the rendered file's, while its pods mount another", created)
	}

	grant(t, cp)
	passOf(t, held, cp)
	holds(rendered)
	if granted := hashes(t, cp)["kube-apiserver"]; granted != onTheRendered {
		t.Errorf("the grant's write of the file leaves the restart hash at %s, want %s", granted, onTheRendered)
	}
}

func TestAHeldPassCreatesTheAPIServerOnTheHashOfAFileWithOtherAuthenticators(t *testing.T) {
	t.Parallel()
	cp := running(t, withJWT(oidc()))
	before := hashes(t, cp)["kube-apiserver"]
	pause(t, cp)
	jwt := oidc()
	jwt[0].Issuer.URL = "https://other.example.com"
	update(t, cp, withJWT(jwt))
	if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
		t.Fatal(err)
	}
	held := operatorAt(unpaused(), next)
	expectAuthenticator := func(who, issuer string) {
		t.Helper()
		if file := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(file, `"url":"`+issuer+`"`) {
			t.Errorf("after the pass of %s the file names another issuer than %s\n%s", who, issuer, file)
		}
		if hash := hashes(t, cp)["kube-apiserver"]; hash != before {
			t.Errorf("after the pass of %s the restart hash is %s, want %s whatever the authenticators", who, hash, before)
		}
	}
	passOf(t, held, cp)
	expectAuthenticator("a held tenant", oidc()[0].Issuer.URL)
	grant(t, cp)
	passOf(t, held, cp)
	expectAuthenticator("the grant", jwt[0].Issuer.URL)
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
	t.Parallel()
	cp := running(t)
	hashed, generations := hashes(t, cp), generationsOf(t, cp)
	unchanged := func(step string) {
		t.Helper()
		if after := hashes(t, cp); fmt.Sprint(after) != fmt.Sprint(hashed) {
			t.Errorf("%s: the restart hashes are %v, then %v", step, hashed, after)
		}
	}
	if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
		t.Fatalf("without JWT authenticators Lodia writes\n%s", authn)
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
		s.APIServer.ExtraArgs = []lodiav1alpha1.Arg{{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("2h"))}}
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
	if err := authnconfig.Validate([]byte(file), issuers); err != nil {
		t.Errorf("with --service-account-issuer %v Validate refuses the file that Lodia keeps: %v\n%s", issuers, err, file)
	}
	if minor != envtestMinor(t) {
		return
	}
	if s, err := startTenantAPIServer(t, egressData(t, cp), []byte(file), issuers...); err != nil {
		t.Errorf("kube-apiserver %s with --service-account-issuer %v does not start on the file that Lodia keeps: %v; %s", minor, issuers, err, s.failure())
		return
	}
	t.Logf("kube-apiserver %s with --service-account-issuer %v starts on the file that Lodia keeps", minor, issuers)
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

func stepping(issuer string) string {
	return "; the ServiceAccount issuer " + issuer + " signs after two rollouts of kube-apiserver, the first to accept it on every replica"
}

func publishing(url string) *controlplane.Reconciler { return publishingAt(url, revision) }

func publishingAt(url, rev string) *controlplane.Reconciler {
	b := operatorAt(unpaused(), rev)
	b.Parts.DiscoveryURL = url
	return b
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
	t.Parallel()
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
	if issuers := apiServerIssuers(t, cp); !slices.Equal(issuers, []string{issuer, jwt[0].Issuer.URL, defaultIssuer}) {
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

func TestAHeldPassOrAWaitCountsWhatServesOnceTheIssuerMovesOntoAJWTIssuer(t *testing.T) {
	t.Parallel()
	const first, moved = "https://first.example.com/lodia", "https://oidc.example.com/lodia"
	for name, c := range map[string]struct {
		stop  func(*testing.T, *lodiav1alpha1.ControlPlane) (end func())
		rev   string
		ready metav1.ConditionStatus
	}{
		"a held pass": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) func() { return func() { grant(t, cp) } }, next, metav1.ConditionTrue},
		"a wait for the certificates": {func(t *testing.T, cp *lodiav1alpha1.ControlPlane) func() {
			return takeSecrets(t, cp, clusterCASecrets...)
		}, revision, metav1.ConditionFalse},
	} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			jwt := oidc()
			jwt[0].Issuer.URL = moved + "/" + string(cp.UID)
			issuer := publishedAt(t, cp, first, withJWT(jwt))
			ready := *condition(t, cp)
			stored := authenticationConfig(t, cp)
			end := c.stop(t, cp)
			passOf(t, publishingAt(first, c.rev), cp)
			if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, ready.Message); err != nil {
				t.Fatal(err)
			}

			stopped := publishingAt(moved, c.rev)
			passOf(t, stopped, cp)
			refusal := notWritten + overlapErrors(jwt[0].Issuer.URL, issuer, defaultIssuer)
			if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+refusal+unserved(issuer, jwt[0].Issuer.URL)); err != nil {
				t.Error(err)
			}
			if after := authenticationConfig(t, cp); after.ResourceVersion != stored.ResourceVersion {
				t.Errorf("the ConfigMap was written:\n%s", after.Data["authentication-config.yaml"])
			}
			expectAReplicaLoads(t, cp)
			fresh := get(t, cp)
			if ready := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Status != c.ready {
				t.Errorf("Ready is %+v over a tenant that serves, want %s", ready, c.ready)
			}
			if got := fresh.Status.Target.OperatorRevision; got != revision {
				t.Errorf("%s was granted over the refusal", got)
			}

			end()
			passOf(t, stopped, cp)
			if issuers := apiServerIssuers(t, cp); !slices.Equal(issuers, []string{issuer, jwt[0].Issuer.URL, defaultIssuer}) {
				t.Errorf("the API server's Deployment accepts %v", issuers)
			}
			if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
				t.Errorf("the authentication configuration is\n%s", authn)
			}
			if err := expectAt(cp, ready.ObservedGeneration, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid,
				allReady+refusal+servesNone+stepping(jwt[0].Issuer.URL)+unserved(issuer, jwt[0].Issuer.URL)); err != nil {
				t.Error(err)
			}
			expectAReplicaLoads(t, cp)
		})
	}
}

func TestAHeldPassValidatesTheFieldWithWhatTheFileItKeepsServes(t *testing.T) {
	t.Parallel()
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

			passOf(t, publishingAt(first, next), cp)
			if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal+servesLast); err != nil {
				t.Fatal(err)
			}
			accepted := []string{issuer, jwt[0].Issuer.URL, defaultIssuer}
			served, notes := "", unserved(issuer, jwt[0].Issuer.URL)
			if lost {
				grant(t, cp)
				if got := buildertest.Decide(t, publishingAt(moved, next), cp).Status.Target.OperatorRevision; got != next {
					t.Fatalf("status.target.operatorRevision is %s after the request, want %s", got, next)
				}
				granted := operatorAt(interceptor.NewClient(unpaused(), interceptor.Funcs{
					SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
						return errors.New("the operator stopped before its status write")
					},
				}), next)
				granted.Parts.DiscoveryURL = moved
				if _, err := granted.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err == nil {
					t.Fatal("the granted revision's pass wrote its status")
				}
				if issuers := apiServerIssuers(t, cp); !slices.Equal(issuers, accepted) {
					t.Fatalf("the API server's Deployment accepts %v, want %v", issuers, accepted)
				}
				if authn := authenticationConfig(t, cp).Data["authentication-config.yaml"]; !strings.Contains(authn, `"jwt":[]`) {
					t.Fatal("the authentication configuration is\n" + authn)
				}
				served, notes = servesNone, stepping(jwt[0].Issuer.URL)+notes
			}

			passOf(t, publishingAt(moved, next), cp)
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

func TestAPassThatCannotReadTheStoredFileStillWritesItsStatusBesideAVersionOutsideTheTable(t *testing.T) {
	t.Parallel()
	cp := running(t)
	taken := get(t, cp).Generation
	pause(t, cp)
	update(t, cp, withJWT(oidc("user.nope == 'x'")))
	b := operatorAt(unpaused(func(_ client.ObjectKey, obj client.Object) {
		if cached, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
			cached.Status.Components.APIServer.Version = "v1.33.2"
		}
	}), revision)
	b.Reader = interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == cp.Name+"-authentication-config" {
				return apierrors.NewServiceUnavailable("injected")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if err := heldPass(t, buildertest.Drive(b), cp); !apierrors.IsServiceUnavailable(err) {
		t.Errorf("the pass returned %v, want the injected error", err)
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, allReady+nopeRefusal); err != nil {
		t.Error(err)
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
	t.Parallel()
	cp := running(t, withJWT(oidc()))
	taken := get(t, cp).Generation
	large := largeAuthenticators(3)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(large)(s)
		s.APIServer.ExtraArgs = []lodiav1alpha1.Arg{{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("2h"))}}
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
