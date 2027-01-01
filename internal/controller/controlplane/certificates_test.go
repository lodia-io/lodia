// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane_test

import (
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/testenv"
)

func TestTheCertificatesForAnAddressAreWrittenInThePassThatFindsIt(t *testing.T) {
	const address = "203.0.113.20"
	cp := controlPlane(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint = lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}}
	})
	b := operatorAt(k8s, revisionA)
	buildertest.Certify(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonWaitingForEndpoint {
		t.Fatalf("CertificatesReady is %+v before the load balancers have an address, want False WaitingForEndpoint", c)
	}
	for _, name := range []string{lodiav1alpha1.APIServerServiceName(cp.Name), lodiav1alpha1.KonnectivityServiceName(cp.Name)} {
		svc := &corev1.Service{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, svc); err != nil {
			t.Fatal(err)
		}
		svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: address, IPMode: new(corev1.LoadBalancerIPModeVIP)}}
		if err := k8s.Status().Update(t.Context(), svc); err != nil {
			t.Fatal(err)
		}
	}
	buildertest.Decide(t, b, cp)
	mustPass(t, b, cp)
	if host := get(t, cp).Status.Endpoint.APIServer.Host; host != address {
		t.Fatalf("status.endpoint has the API server at %q, want %s", host, address)
	}
	for _, name := range []lodiav1alpha1.Secret{lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.KonnectivityServerSecret} {
		secret := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name.Name(cp.Name)}, secret); err != nil {
			t.Errorf("the pass that found the address left no %s: %v", name.Name(cp.Name), err)
			continue
		}
		chain, err := certs.ParseCerts(secret.Data[lodiav1alpha1.TLSCertKey])
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(chain[0].IPAddresses, net.ParseIP(address).Equal) {
			t.Errorf("%s is for %v, want %s among them", secret.Name, chain[0].IPAddresses, address)
		}
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue {
		t.Errorf("CertificatesReady is %+v after the pass that found the address, want True", c)
	}
}

func TestCertificatesThatCannotBeCheckedLeaveTheLastAnswerAndWithoutOneTheDeploymentsWait(t *testing.T) {
	cp := ran(t)
	remembers := operatorAt(k8s, revisionA)
	buildertest.Decide(t, remembers, cp)
	mustPass(t, remembers, cp)
	buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.FrontProxyClientSecret.Name(cp.Name))
	etcd, issued := etcdOf(t, cp), condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	const secrets, unchecked = "SecretList", "the certificates of this ControlPlane could not be checked: "
	for _, row := range []struct {
		name     string
		b        *controlplane.Reconciler
		unlisted string
		change   func(*testing.T, *lodiav1alpha1.ControlPlane)
		made     bool
		message  string
	}{
		{"with the last answer", remembers, secrets, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
		}, true, "kube-scheduler has 0 of 1 replicas ready"},
		{"with the last answer, of the spec before an edit", remembers, secrets, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			remove(t, cp, lodiav1alpha1.SchedulerComponent)
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
				cp.Spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("700"))}}}
			})
		}, false, "CertificatesReady is not True for generation 2"},
		{"after a start", operatorAt(k8s, revisionA), secrets, func(*testing.T, *lodiav1alpha1.ControlPlane) {}, false, unchecked + "list the Secrets of the ControlPlane: injected"},
		{"after a start, without the CredentialRotations", operatorAt(k8s, revisionA), "CredentialRotationList", func(*testing.T, *lodiav1alpha1.ControlPlane) {}, false, unchecked + "list the CredentialRotations: injected"},
	} {
		t.Run(row.name, func(t *testing.T) {
			row.change(t, cp)
			row.b.PKI.Client, row.b.PKI.Reader = unlisted(row.unlisted), unlisted(row.unlisted)
			buildertest.Decide(t, row.b, cp)
			if _, err := pass(t.Context(), row.b, cp); !apierrors.IsServiceUnavailable(err) {
				t.Errorf("the pass returned %v, want the error of the list", err)
			}
			if made := deployment(t, cp, lodiav1alpha1.SchedulerComponent) != nil; made != row.made {
				t.Errorf("the scheduler's Deployment is made again: %t, want %t", made, row.made)
			}
			if after := etcdOf(t, cp); !equality.Semantic.DeepEqual(after.Spec, etcd.Spec) {
				t.Errorf("the Etcd went from\n%+v to\n%+v", etcd.Spec, after.Spec)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); !equality.Semantic.DeepEqual(c, issued) {
				t.Errorf("CertificatesReady went from %+v to %+v", issued, c)
			}
			if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); !strings.Contains(c.Message, row.message) {
				t.Errorf("APIServerReady is %+v, want it to hold %q", c, row.message)
			}
		})
	}
}

func TestAPassOverATenantAtRestReadsNoSecretLive(t *testing.T) {
	for name, spec := range map[string]func(*lodiav1alpha1.ControlPlaneSpec){
		"on node ports": func(*lodiav1alpha1.ControlPlaneSpec) {}, "behind load balancers": balanced,
	} {
		t.Run(name, func(t *testing.T) {
			cp := ran(t, spec)
			var requests testenv.Requests
			b := operatorAt(k8s, revisionA)
			b.Reader = requests.Server(k8s)
			buildertest.Decide(t, buildertest.Drive(b), cp)
			live := func() []string {
				t.Helper()
				mustPass(t, b, cp)
				return slices.DeleteFunc(requests.Take(), func(request string) bool { return !strings.Contains(request, " Secret") })
			}
			if first := live(); !slices.Contains(first, "list SecretList") {
				t.Fatalf("the first pass of a process read %q live, want the Secrets listed", first)
			}
			if second := live(); len(second) != 0 {
				t.Errorf("the next pass read %q live, want none", second)
			}
		})
	}
}

func TestAnAnswerWhoseStatusWriteConflictedIsWrittenByTheNextPassWithoutARun(t *testing.T) {
	cp := ran(t)
	edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.ControllerManager = &lodiav1alpha1.Component{ExtraArgs: []lodiav1alpha1.Arg{{Name: "terminated-pod-gc-threshold", Value: new(lodiav1alpha1.FlagValue("700"))}}}
	})
	var requests testenv.Requests
	b := operatorAt(k8s, revisionA)
	b.Reader = requests.Server(k8s)
	passThrough := func(c client.WithWatch) (issued *metav1.Condition, runs bool) {
		t.Helper()
		buildertest.Decide(t, buildertest.Drive(b), cp)
		requests.Take()
		b.Client = c
		mustPass(t, buildertest.Drive(b), cp)
		b.Client = k8s
		return condition(t, cp, lodiav1alpha1.ConditionCertificatesReady), slices.Contains(requests.Take(), "list SecretList")
	}
	if issued, runs := passThrough(testenv.Overtaken(k8s)); !runs || issued.ObservedGeneration != 1 {
		t.Fatalf("the pass whose status write conflicted ran PKI: %t, and left CertificatesReady %+v, want a run and generation 1", runs, issued)
	}
	if issued, runs := passThrough(k8s); runs || issued.Status != metav1.ConditionTrue || issued.ObservedGeneration != 2 {
		t.Errorf("the next pass ran PKI: %t, and left CertificatesReady %+v, want no run and True at generation 2", runs, issued)
	}
}

func TestTheRotationsOfAPausedOrDeletedTenantSayWhyAndNoSecretIsWritten(t *testing.T) {
	for _, row := range []struct {
		name, reason string
		change       func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"paused", lodiav1alpha1.ReasonPaused, pause},
		{"being deleted", lodiav1alpha1.ReasonControlPlaneNotFound, startDeletion},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			rotations := []*lodiav1alpha1.CredentialRotation{
				rotate(t, cp, "client", lodiav1alpha1.RotationCredentialClientCA),
				rotate(t, cp, "requests", lodiav1alpha1.RotationCredentialKubeconfigRequestCA),
			}
			row.change(t, cp)
			buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.FrontProxyClientSecret.Name(cp.Name))
			requests := testenv.Requests{Answer: func(request string) error {
				if request == "patch status of CredentialRotation client" {
					return apierrors.NewServiceUnavailable("injected")
				}
				return nil
			}}
			b := operatorAt(requests.Writes(k8s), revisionA)
			for range 2 {
				if _, err := pass(t.Context(), b, cp); !apierrors.IsServiceUnavailable(err) {
					t.Errorf("a pass that could not tell a rotation returned %v, want the injected error", err)
				}
			}
			requests.Answer = nil
			mustPass(t, b, cp)
			if sent := requests.Take(); slices.ContainsFunc(sent, func(request string) bool { return strings.Contains(request, " Secret ") }) {
				t.Errorf("the passes sent %q, want no Secret written", sent)
			}
			for _, rotation := range rotations {
				expectTold(t, rotation, row.reason)
			}
		})
	}
}

func TestAPassLinksANewClusterCAToTheOldOneOnceNodesMayTrustThat(t *testing.T) {
	enforceRotations(t)
	for _, c := range []struct {
		name        string
		etcd        bool
		links, told int
	}{
		{"before the first Etcd", false, 0, 1},
		{"beside an Etcd", true, 1, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, b := controlPlane(t), operatorAt(k8s, revisionA)
			b.PKI.PolicyGrace = 0
			buildertest.Certify(t, b, cp)
			if c.etcd {
				buildertest.SetDatastore(t, k8s, cp, revisionA)
			}
			held := func(secret, key string) []*x509.Certificate {
				s := &corev1.Secret{}
				if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + secret}, s); err != nil {
					t.Fatal(err)
				}
				list, _ := certs.ParseCerts(s.Data[key])
				return list
			}
			old := held("-cakey-cluster", lodiav1alpha1.TLSCertKey)[0]
			rotate(t, cp, "cluster", lodiav1alpha1.RotationCredentialClusterCA)
			mustPass(t, b, cp)
			links, told := held("-cakey-cluster", "links.crt"), held("-ca-bundle", lodiav1alpha1.CACertKey)
			if held("-cakey-cluster", lodiav1alpha1.TLSCertKey)[0].Equal(old) || len(links) != c.links || len(told) != c.told {
				t.Errorf("the pass left a cluster CA with %d links and a bundle of %d, want a new one with %d and %d", len(links), len(told), c.links, c.told)
			}
		})
	}
}

func enforceRotations(t *testing.T) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "charts", "lodia", "files", "policies", "credentialrotations.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for document := range strings.SplitSeq(string(raw), "\n---\n") {
		policy := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(document), policy); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Create(t.Context(), policy); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
}

func TestARotationRestartsItsComponentBesideALostKeyOfAnotherAndTakesNoEditAlong(t *testing.T) {
	enforceRotations(t)
	const api, manager = lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent
	for _, row := range []struct {
		credential lodiav1alpha1.RotationCredential
		secret     lodiav1alpha1.Secret
		component  string
		lost       string
		etcdGone   bool
		restarts   bool
	}{
		{lodiav1alpha1.RotationCredentialClientCA, lodiav1alpha1.ClientCASecret, api, "cakey-etcd", false, true},
		{lodiav1alpha1.RotationCredentialClientCA, lodiav1alpha1.ClientCASecret, api, "cakey-cluster", false, true},
		{lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ClientCASecret, api, "cakey-client", false, true},
		{lodiav1alpha1.RotationCredentialServiceAccountKey, lodiav1alpha1.ServiceAccountKeysSecret, api, "cakey-cluster", false, true},
		{lodiav1alpha1.RotationCredentialServiceAccountKey, lodiav1alpha1.ServiceAccountKeysSecret, api, "cakey-cluster", true, false},
		{lodiav1alpha1.RotationCredentialServiceAccountKey, lodiav1alpha1.ServiceAccountKeysSecret, api, "encryption-config", false, false},
		{lodiav1alpha1.RotationCredentialClusterCA, lodiav1alpha1.CABundleSecret, manager, "cakey-etcd", false, true},
		{lodiav1alpha1.RotationCredentialClusterCA, lodiav1alpha1.CABundleSecret, manager, "sa-keys", false, true},
	} {
		t.Run(fmt.Sprintf("%s beside %s, etcd gone %t", row.credential, row.lost, row.etcdGone), func(t *testing.T) {
			cp := ran(t)
			b := operatorAt(k8s, revisionA)
			clock := clocktesting.NewFakePassiveClock(time.Now())
			b.PKI.PolicyGrace, b.PKI.Clock = 0, clock
			buildertest.Decide(t, b, cp)
			mustPass(t, b, cp)
			buildertest.DeleteSecret(t, k8s, cp, cp.Name+"-"+row.lost)
			if row.etcdGone {
				kept := memberClaim(cp, 0)
				kept.Labels = map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID)}
				if err := errors.Join(k8s.Create(t.Context(), kept), k8s.Delete(t.Context(), etcdOf(t, cp))); err != nil {
					t.Fatal(err)
				}
			}
			edit(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
				args := []lodiav1alpha1.Arg{{Name: "v", Value: new(lodiav1alpha1.FlagValue("3"))}}
				cp.Spec.APIServer, cp.Spec.ControllerManager = &lodiav1alpha1.APIServer{ExtraArgs: args}, &lodiav1alpha1.Component{ExtraArgs: args}
			})
			before := deployment(t, cp, row.component)
			clock.SetTime(clock.Now().Add(time.Minute))
			asked := clock.Now().Truncate(time.Second)
			o := &lodiav1alpha1.CredentialRotation{
				ObjectMeta: metav1.ObjectMeta{Name: "leaked", Namespace: cp.Namespace},
				Spec:       lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}, Credential: row.credential, RequestedBy: "admin"},
			}
			if row.credential == lodiav1alpha1.RotationCredentialServiceAccountKey || row.credential == lodiav1alpha1.RotationCredentialKubeletSigner {
				o.Spec.GracePeriodSeconds = new(int64(0))
			}
			if err := k8s.Create(t.Context(), o); err != nil {
				t.Fatal(err)
			}
			for range 10 {
				buildertest.Decide(t, b, cp)
				mustPass(t, b, cp)
				buildertest.RollOut(t, k8s, cp)
				clock.SetTime(clock.Now().Add(20 * time.Minute))
			}
			wanted, after := contract.RestartTime(secretOf(t, cp, row.secret).Annotations), deployment(t, cp, row.component)
			if wanted.Before(asked) {
				t.Fatalf("three hours later Secret %s has lost nothing: it asks for the restart of %v", row.secret.Name(cp.Name), wanted)
			}
			if got := contract.RestartTime(after.Spec.Template.Annotations); got.Equal(wanted) != row.restarts {
				t.Errorf("the %s has the restart of %v, and %s asks for the one of %v, want it sent: %t", row.component, got, row.secret.Name(cp.Name), wanted, row.restarts)
			}
			for _, d := range []*appsv1.Deployment{before, after} {
				delete(d.Spec.Template.Annotations, lodiav1alpha1.RestartTimeAnnotation)
				delete(d.Spec.Template.Annotations, "lodia.io/secret-times")
			}
			if !equality.Semantic.DeepEqual(before.Spec, after.Spec) {
				t.Errorf("beside the lost Secret the %s went from\n%+v to\n%+v", row.component, before.Spec, after.Spec)
			}
		})
	}
}

func TestTheControllerManagerRestartsForNoClusterCAWhileItsSignerIsEmpty(t *testing.T) {
	enforceRotations(t)
	cp, b := ran(t), operatorAt(k8s, revisionA)
	b.PKI.PolicyGrace = 0
	buildertest.Decide(t, b, cp)
	mustPass(t, b, cp)
	before := deployment(t, cp, lodiav1alpha1.ControllerManagerComponent).Spec
	buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.KubeletSignerSecret.Name(cp.Name))
	rotate(t, cp, "cluster", lodiav1alpha1.RotationCredentialClusterCA)
	mustPass(t, b, cp)
	signer, asked := secretOf(t, cp, lodiav1alpha1.KubeletSignerSecret), contract.RestartTime(secretOf(t, cp, lodiav1alpha1.CABundleSecret).Annotations)
	if len(signer.Data[lodiav1alpha1.TLSCertKey]) > 0 || !asked.After(contract.RestartTime(before.Template.Annotations)) {
		t.Fatalf("the pass left a signer of %d bytes, and a bundle that asks for the restart of %v, want an empty one and a new time", len(signer.Data[lodiav1alpha1.TLSCertKey]), asked)
	}
	if after := deployment(t, cp, lodiav1alpha1.ControllerManagerComponent).Spec; !equality.Semantic.DeepEqual(after, before) {
		t.Errorf("the controller manager went from\n%+v to\n%+v", before, after)
	}
}

func operatorWithoutGrace(t *testing.T, requests *testenv.Requests, cp *lodiav1alpha1.ControlPlane) *controlplane.Reconciler {
	t.Helper()
	b := operatorAt(requests.Writes(k8s), revisionA)
	b.PKI.PolicyGrace = 0
	buildertest.Decide(t, b, cp)
	return b
}

func owesARestartBesideALostKey(t *testing.T) (*lodiav1alpha1.ControlPlane, *testenv.Requests, *controlplane.Reconciler) {
	t.Helper()
	enforceRotations(t)
	cp, requests := ran(t), &testenv.Requests{}
	b := operatorWithoutGrace(t, requests, cp)
	mustPass(t, b, cp)
	buildertest.DeleteSecret(t, k8s, cp, cp.Name+"-cakey-etcd")
	rotate(t, cp, "cluster", lodiav1alpha1.RotationCredentialClusterCA)
	return cp, requests, b
}

func mustBeRefused(t *testing.T, b *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if _, err := pass(t.Context(), b, cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose restart is refused returned %v", err)
	}
}

var controllerManagerDenied = apierrors.NewForbidden(appsv1.Resource("deployments"), "dev-kube-controller-manager", errors.New("denied by a policy"))

func TestARestartBesideALostKeyThatAPolicyRefusesIsToldUntilItGoesThrough(t *testing.T) {
	for _, leader := range []string{"the same operator", "a new one"} {
		t.Run(leader, func(t *testing.T) {
			cp, requests, b := owesARestartBesideALostKey(t)
			requests.Answer = func(request string) error {
				if request == "patch Deployment dev-kube-controller-manager" {
					return controllerManagerDenied
				}
				return nil
			}
			mustBeRefused(t, b, cp)
			c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady)
			if refused := `; the API server refuses the restart of Deployment dev-kube-controller-manager: deployments.apps "dev-kube-controller-manager" is forbidden: denied by a policy`; c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || !strings.HasSuffix(c.Message, refused) {
				t.Errorf("while a policy refuses the restart APIServerReady is %s %s: %s, want it True and Refused, ending with %q", c.Status, c.Reason, c.Message, refused)
			}
			requests.Answer = nil
			if leader == "a new one" {
				b = operatorWithoutGrace(t, requests, cp)
			}
			mustPass(t, b, cp)
			if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonReady {
				t.Errorf("after the restart APIServerReady is %s %s: %s, want it True and Ready", c.Status, c.Reason, c.Message)
			}
		})
	}
}

func TestARefusalBesideALostKeyThatIsOverGoesAlsoWhileNoAPIServerIsReady(t *testing.T) {
	cp, requests, b := owesARestartBesideALostKey(t)
	requests.Answer = func(request string) error {
		if strings.HasSuffix(request, " Deployment dev-kube-controller-manager") {
			return controllerManagerDenied
		}
		return nil
	}
	mustBeRefused(t, b, cp)
	d := deployment(t, cp, lodiav1alpha1.APIServerComponent)
	d.Status.ReadyReplicas, d.Status.AvailableReplicas = 0, 0
	if err := k8s.Status().Update(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	mustBeRefused(t, b, cp)
	const wouldBe = "; a dry run shows that the API server would refuse the next write of Deployment dev-kube-controller-manager: "
	if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Reason != lodiav1alpha1.ReasonUnavailable || !strings.Contains(c.Message, wouldBe) {
		t.Fatalf("with no API server ready APIServerReady is %s %s: %s, want it Unavailable with %q", c.Status, c.Reason, c.Message, wouldBe)
	}
	requests.Answer = nil
	mustPass(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Reason != lodiav1alpha1.ReasonUnavailable || strings.Contains(c.Message, "refuse") {
		t.Errorf("once the policy has gone APIServerReady is %s %s: %s, want it Unavailable without a refusal", c.Status, c.Reason, c.Message)
	}
}

func TestARestartBesideALostKeyIsNoReleaseThatAWebhookKeepsFromATrial(t *testing.T) {
	cp, requests, b := owesARestartBesideALostKey(t)
	refuses := true
	requests.Answer = func(request string) error {
		switch {
		case refuses && request == "patch Deployment dev-kube-controller-manager":
			return controllerManagerDenied
		case strings.HasPrefix(request, "apply Deployment "):
			return apierrors.NewBadRequest(`admission webhook "probe.lodia.io" does not support dry run`)
		}
		return nil
	}
	mustBeRefused(t, b, cp)
	refuses = false
	for range 2 {
		mustPass(t, b, cp)
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionAPIServerReady); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonReady {
		t.Errorf("after the restart APIServerReady is %s %s: %s, want it True and Ready", c.Status, c.Reason, c.Message)
	}
}

func secretOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, secret lodiav1alpha1.Secret) *corev1.Secret {
	t.Helper()
	s := &corev1.Secret{}
	switch err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: secret.Name(cp.Name)}, s); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		t.Fatal(err)
	}
	return s
}

func TestKeysLostTogetherWithTheEtcdAndItsVolumesAreAskedForWhereItsSnapshotsAreLeft(t *testing.T) {
	cp := ranOnStoreOf(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "builder-keys-lost", Namespace: metav1.NamespaceDefault}, Data: map[string][]byte{"accessKeyID": []byte("access")}})
	keys, copies := []lodiav1alpha1.Secret{lodiav1alpha1.EncryptionConfigSecret, lodiav1alpha1.ServiceAccountKeysSecret}, map[lodiav1alpha1.Secret]*corev1.Secret{}
	for _, key := range keys {
		copies[key] = secretOf(t, cp, key)
		buildertest.DeleteSecret(t, k8s, cp, key.Name(cp.Name))
	}
	if err := k8s.Delete(t.Context(), etcdOf(t, cp)); err != nil {
		t.Fatal(err)
	}
	b := operatorAt(k8s, revisionA)
	mustPass(t, b, cp)
	if etcdOf(t, cp) == nil {
		t.Fatal("the pass made no Etcd, which would start from the snapshots")
	}
	const want = "Secret dev-sa-keys is lost or cannot be read: put its newest copy back, or have a CredentialRotation of ServiceAccountKey with ifLost Replace, which refuses every token of the old one at once, see https://docs.lodia.io/runbooks/ca-key/" +
		"; Secret dev-encryption-config is lost or cannot be read: put its newest copy back"
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonKeyMissing || !strings.HasPrefix(c.Message, want) {
		t.Errorf("CertificatesReady is %+v, want False KeyMissing: %q", c, want)
	}
	for _, key := range keys {
		if secretOf(t, cp, key) != nil {
			t.Errorf("%s was made anew for the data of the snapshots", key.Name(cp.Name))
		}
	}
	if t.Failed() {
		return
	}
	for _, key := range keys {
		s := copies[key]
		s.ObjectMeta = metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace, Labels: s.Labels, OwnerReferences: s.OwnerReferences}
		if err := k8s.Create(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	mustPass(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue {
		t.Errorf("CertificatesReady is %+v once the copies are back, want True", c)
	}
}

func TestANewTenantWhoseKeyIsRefusedGetsItFromTheNextPass(t *testing.T) {
	cp, _ := onStoreOf(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "builder-key-refused", Namespace: metav1.NamespaceDefault}, Data: map[string][]byte{"accessKeyID": []byte("access")}})
	refused := "create Secret " + lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name)
	requests := testenv.Requests{Answer: func(request string) error {
		if request == refused {
			return apierrors.NewForbidden(corev1.Resource("secrets"), lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name), errors.New("exceeded quota"))
		}
		return nil
	}}
	b := operatorAt(requests.Writes(k8s), revisionA)
	buildertest.Decide(t, b, cp)
	if _, err := pass(t.Context(), b, cp); !apistatus.Refused(err) || !slices.Contains(requests.Take(), refused) {
		t.Fatalf("the pass returned %v, want the refusal of the key", err)
	}
	requests.Answer = nil
	mustPass(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue {
		t.Errorf("CertificatesReady is %+v after the next pass, want True", c)
	}
	if etcdOf(t, cp) == nil {
		t.Error("the next pass made no Etcd")
	}
}

func rotate(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, credential lodiav1alpha1.RotationCredential) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	rotation := &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec:       lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}, Credential: credential, RequestedBy: "admin"},
	}
	if err := k8s.Create(t.Context(), rotation); err != nil {
		t.Fatal(err)
	}
	return rotation
}

func expectTold(t *testing.T, rotation *lodiav1alpha1.CredentialRotation, reason string) {
	t.Helper()
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(rotation), rotation); err != nil {
		t.Fatal(err)
	}
	if c := meta.FindStatusCondition(rotation.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason {
		t.Errorf("Ready of CredentialRotation %s is %+v, want False %s", rotation.Name, c, reason)
	}
}
