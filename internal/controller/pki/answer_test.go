// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/testenv"
)

type remembered struct {
	r      *pki.Part
	clock  *clocktesting.FakePassiveClock
	cp     *lodiav1alpha1.ControlPlane
	memory pki.Memory
	noEtcd bool
	seen   pki.Issuers
}

func remembering(cp *lodiav1alpha1.ControlPlane) *remembered {
	k := &remembered{r: longLived(), clock: clocktesting.NewFakePassiveClock(time.Now()), cp: cp}
	k.r.Clock, k.r.SignerPropagation = k.clock, propagation
	return k
}

func (k *remembered) pass(t *testing.T) *pki.Answered {
	t.Helper()
	seen := seenOf(t, k.cp)
	seen.NoEtcdYet = seen.NoEtcdYet || k.noEtcd
	seen.Issuers = k.seen
	return answer(t, k.r, freshControlPlane(t, k.cp), seen, &k.memory)
}

func (k *remembered) settle(t *testing.T) int {
	t.Helper()
	for runs := range 10 {
		if now := time.Now(); now.After(k.clock.Now()) {
			k.clock.SetTime(now)
		}
		answered := k.pass(t)
		if answered.Err != nil {
			t.Fatal(answered.Err)
		}
		if !answered.Fresh {
			return runs
		}
	}
	t.Fatalf("a tenant that nobody touches still runs after ten passes: %+v", k.pass(t).Answer.Certificates)
	return 0
}

func updateSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, change func(*corev1.Secret)) {
	t.Helper()
	s := secretOf(t, cp, name)
	change(s)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func TestATenantRestsAfterThreeRunsAndSendsNothingThen(t *testing.T) {
	for _, c := range []struct {
		name     string
		endpoint lodiav1alpha1.Endpoint
		restore  bool
	}{
		{"nodeport", lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, false},
		{"loadbalancer", lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: endpointHost}}, false},
		{"gateway", gatewayEndpoint(), false},
		{"restored", lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: endpointHost}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var change []func(*lodiav1alpha1.ControlPlaneSpec)
			if c.restore {
				change = append(change, restoring)
			}
			cp := controlPlaneAt(t, "answer-rests-"+c.name, c.endpoint, change...)
			publish := publishEndpoint
			if c.endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
				publish = publishGatewayEndpoint
			}
			publish(t, cp)
			var b *lodiav1alpha1.Backup
			if c.restore {
				b = seal(t, cp.Namespace, encryptionConfiguration(t, secretboxKey()))
			}
			k := remembering(cp)
			if runs := k.settle(t); runs > 3 {
				t.Errorf("a new tenant took %d runs, want three at most", runs)
			}
			if c.restore {
				restored(t, cp, b)
				k.settle(t)
			}
			var requests testenv.Requests
			server := k8s.(client.WithWatch)
			k.r.Client, k.r.Reader = requests.Writes(server), requests.Server(server)
			templates := k.clock.Now().Add(time.Hour)
			answered := answer(t, k.r, freshControlPlane(t, cp), pki.Seen{Secrets: labelledSecrets(t, cp), TemplateTime: templates, RolledOut: templates}, &k.memory)
			if answered.Answer == nil || answered.Answer.Certificates.Status != metav1.ConditionTrue {
				t.Fatalf("a tenant at rest has the answer %+v, want CertificatesReady True", answered.Answer)
			}
			if sent := requests.Take(); answered.Fresh || len(sent) != 0 {
				t.Errorf("a pass over a tenant at rest, whose pod templates have a later time, ran: %t, and sent %v", answered.Fresh, sent)
			}
		})
	}
}

func TestAPassRunsForWhatTheLastRunWentByAndForNothingElse(t *testing.T) {
	plain := controlPlane(t, "answer-inputs")
	publishEndpoint(t, plain)
	restoredTenant := controlPlane(t, "answer-inputs-restored", restoring)
	publishEndpoint(t, restoredTenant)
	b := seal(t, restoredTenant.Namespace, encryptionConfiguration(t, secretboxKey()))
	hosts := func(api, konnectivity, inCluster, tunnel string, port int64) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			endpoint := map[string]any{"apiServer": hostPort(api, port), "konnectivity": hostPort(konnectivity, 8132), "inCluster": hostPort(inCluster, 443)}
			if tunnel != "" {
				endpoint["tunnel"] = hostPort(tunnel, 443)
			}
			applyStatus(t, cp, map[string]any{"endpoint": endpoint})
		}
	}
	status := func(status map[string]any) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			applyStatusAs(t, cp, "test/another", status)
		}
	}
	encryption := func(found map[string]any) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			applyStatusAs(t, cp, "test/encryption", map[string]any{"encryption": found})
		}
	}
	component := func(name string, fields map[string]any) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			reportComponents(t, cp, map[string]any{name: fields})
		}
	}
	condition := func(kind, reason, message string) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			applyStatusAs(t, cp, "test/"+kind, map[string]any{"conditions": []any{map[string]any{
				"type": kind, "status": "True", "reason": reason, "message": message, "lastTransitionTime": "2026-01-01T00:00:00Z",
			}}})
		}
	}
	labelled := func(name string) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}}}
			if err := k8s.Create(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}
	}
	newRotation(t, plain, "of-the-key", 90000, ofServiceAccountKey)
	members := func(members contract.EtcdMembers) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			t.Helper()
			etcdRuns(t, cp, members)
		}
	}
	var own *lodiav1alpha1.CredentialRotation
	ofPlain, ofRestored := remembering(plain), remembering(restoredTenant)
	published := func(namespace string, grace int64) (*remembered, *lodiav1alpha1.CredentialRotation) {
		t.Helper()
		cp := controlPlane(t, namespace)
		publishEndpoint(t, cp)
		k := remembering(cp)
		k.settle(t)
		k.seen.Public = &issuers("https://oidc.example/uid")[0]
		o := newRotation(t, cp, "of-the-key", grace, ofServiceAccountKey)
		k.settle(t)
		return k, o
	}
	ofNextKey, gone := published("answer-inputs-next-key", 3600)
	if err := k8s.Delete(t.Context(), gone); err != nil {
		t.Fatal(err)
	}
	ofLastKey, _ := published("answer-inputs-last-key", 0)
	documented := func(k *remembered) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(*testing.T, *lodiav1alpha1.ControlPlane) { k.seen.Documents = documentsWith(k.clock.Now(), "a") }
	}
	for _, c := range []struct {
		name   string
		of     *remembered
		change func(*testing.T, *lodiav1alpha1.ControlPlane)
		runs   bool
	}{
		{"the spec", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			fresh := freshControlPlane(t, cp)
			fresh.Spec.Version = "v1.38.2"
			if err := k8s.Update(t.Context(), fresh); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"the API server's host", ofPlain, hosts("203.0.113.20", endpointHost, endpointHost, "", 443), true},
		{"konnectivity's host", ofPlain, hosts("203.0.113.20", "203.0.113.21", endpointHost, "", 443), true},
		{"the in-cluster host", ofPlain, hosts("203.0.113.20", "203.0.113.21", "203.0.113.22", "", 443), true},
		{"the tunnel's host", ofPlain, hosts("203.0.113.20", "203.0.113.21", "203.0.113.22", tunnelHost, 443), true},
		{"a Secret that another writes", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			updateSecret(t, cp, "dev-etcd-ca-1", func(s *corev1.Secret) { s.Finalizers = append(s.Finalizers, "druid.gardener.cloud/test") })
		}, true},
		{"a Secret that goes", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { deleteSecrets(t, cp, "dev-ca-bundle") }, true},
		{"a Secret that loses the label", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			updateSecret(t, cp, "dev-front-proxy-client", func(s *corev1.Secret) { s.Labels = nil })
		}, true},
		{"the time that the tenant trusts the client CAs from", ofPlain, reportTrustLost, true},
		{"the time that the tenant has the cluster CAs from", ofPlain, reportClusterCATaken, true},
		{"the tunnel's client certificate that the nodes have", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			reportTunnelClient(t, cp, strings.Repeat("0", 64), time.Now())
		}, true},
		{"since when they have it", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			reportTunnelClient(t, cp, strings.Repeat("0", 64), time.Now().Add(time.Minute))
		}, true},
		{"the generation that the Etcd names", ofPlain, members(contract.EtcdMembers{Generation: 1}), true},
		{"whether every member runs it", ofPlain, members(contract.EtcdMembers{Generation: 1, Ready: true}), true},
		{"whether a member that stops would start again", ofPlain, members(contract.EtcdMembers{Generation: 1, Ready: true, Stranded: true}), true},
		{"whether there has been an Etcd", ofPlain, func(*testing.T, *lodiav1alpha1.ControlPlane) { ofPlain.noEtcd = true }, true},
		{"the ServiceAccount issuers", ofPlain, func(*testing.T, *lodiav1alpha1.ControlPlane) {
			ofPlain.seen.Served = issuers("https://id.example")
		}, true},
		{"the keys that the public documents hold", ofPlain, func(*testing.T, *lodiav1alpha1.ControlPlane) {
			ofPlain.seen.Documents = documentsWith(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "a")
		}, true},
		{"the time that the public documents were written", ofPlain, func(*testing.T, *lodiav1alpha1.ControlPlane) {
			ofPlain.seen.Documents = documentsWith(time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC), "a")
		}, true},
		{"the public documents while the next key has no object", ofNextKey, documented(ofNextKey), true},
		{"the public documents once the new key is alone", ofLastKey, documented(ofLastKey), true},
		{"the ServiceAccount issuers while no key is rotated", ofRestored, func(*testing.T, *lodiav1alpha1.ControlPlane) {
			ofRestored.seen.Served = issuers("https://id.example")
		}, false},
		{"the version that the API server runs", ofPlain, component("apiServer", map[string]any{"version": "v1.38.1"}), true},
		{"the time that the API server restarted for", ofPlain, component("apiServer", map[string]any{"version": "v1.38.1", "restartTime": "2026-01-01T00:00:00Z"}), true},
		{"the time that the controller manager restarted for", ofPlain, component("controllerManager", map[string]any{"restartTime": "2026-01-01T00:00:00Z"}), true},
		{"the scheduler", ofPlain, status(map[string]any{"components": map[string]any{"scheduler": map[string]any{"desiredReplicas": 1, "readyReplicas": 1, "restartTime": "2026-01-01T00:00:00Z"}}}), false},
		{"the hold of the controller manager", ofPlain, condition(lodiav1alpha1.ConditionControllerManagerHeld, lodiav1alpha1.ReasonHeld, "three nodes are silent"), true},
		{"what that hold says", ofPlain, condition(lodiav1alpha1.ConditionControllerManagerHeld, lodiav1alpha1.ReasonHeld, "four nodes are silent"), false},
		{"the addons", ofPlain, condition(lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ReasonApplied, ""), false},
		{"a refusal of the addons", ofPlain, condition(lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ReasonRefused, "one webhook refuses them"), true},
		{"what that refusal says", ofPlain, condition(lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ReasonRefused, "another webhook refuses them"), false},
		{"the file of encryption keys that the API servers have", ofPlain, encryption(map[string]any{"loaded": "1"}), true},
		{"the file of encryption keys that a Backup may copy", ofPlain, encryption(map[string]any{"loaded": "1", "complete": "1"}), false},
		{"a label of the ControlPlane", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			fresh := freshControlPlane(t, cp)
			fresh.Labels = map[string]string{"example.com/team": "a"}
			if err := k8s.Update(t.Context(), fresh); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"another's condition", ofPlain, status(map[string]any{"conditions": []any{map[string]any{
			"type": lodiav1alpha1.ConditionReachable, "status": "False", "reason": lodiav1alpha1.ReasonReconciling, "message": "not yet", "lastTransitionTime": "2026-01-01T00:00:00Z",
		}}}), false},
		{"a count", ofPlain, status(map[string]any{"nodes": map[string]any{"total": int64(3), "ready": int64(2)}}), false},
		{"a port", ofPlain, hosts("203.0.113.20", "203.0.113.21", "203.0.113.22", tunnelHost, 6443), false},
		{"a ComponentCredential's token", ofPlain, labelled(lodiav1alpha1.ComponentCredentialSecretName("flux")), false},
		{"the credentials of the backups", ofPlain, labelled(lodiav1alpha1.EtcdBackupSecret.Name("dev")), false},
		{"another ControlPlane's CredentialRotation", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			newRotation(t, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "prod", Namespace: cp.Namespace}}, "of-prod", 0)
		}, false},
		{"its own CredentialRotation", ofPlain, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { own = newRotation(t, cp, "rotate", 3600, revoking) }, true},
		{"its own CredentialRotation's grace", ofPlain, func(t *testing.T, _ *lodiav1alpha1.ControlPlane) { lowerGrace(t, own, 60) }, true},
		{"the end of its own CredentialRotation", ofPlain, func(t *testing.T, _ *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), own); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"the Backup", ofRestored, func(t *testing.T, _ *lodiav1alpha1.ControlPlane) {
			fresh := &lodiav1alpha1.Backup{}
			if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(b), fresh); err != nil {
				t.Fatal(err)
			}
			fresh.Labels = map[string]string{"example.com/team": "a"}
			if err := k8s.Update(t.Context(), fresh); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"the end of the restore", ofRestored, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { restored(t, cp, b) }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.of.settle(t)
			c.change(t, c.of.cp)
			answered := c.of.pass(t)
			if answered.Err != nil {
				t.Fatal(answered.Err)
			}
			if answered.Fresh != c.runs {
				t.Errorf("the pass after a change of %s ran: %t, want %t", c.name, answered.Fresh, c.runs)
			}
		})
	}
}

func TestEachDueTimeBringsARunAndAPassBeforeItNone(t *testing.T) {
	after := func(t *testing.T, k *remembered, wait time.Duration, names ...string) time.Time {
		t.Helper()
		k.settle(t)
		var last time.Time
		for _, name := range names {
			if at := appliedAt(t, secretOf(t, k.cp, name)); at.After(last) {
				last = at
			}
		}
		return last.Add(time.Second + wait)
	}
	bundleHeldFor := func(t *testing.T, k *remembered) time.Time {
		t.Helper()
		return after(t, k, propagation, "dev-client-ca")
	}
	clusterKeyLost := func(t *testing.T, k *remembered) time.Time {
		t.Helper()
		deleteSecrets(t, k.cp, "dev-cakey-cluster")
		k.pass(t)
		newRotation(t, k.cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
		k.settle(t)
		reportClusterCATaken(t, k.cp)
		k.settle(t)
		return sinceOn(t, secretOf(t, k.cp, "dev-cakey-cluster"))
	}
	kubeconfigs := []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"}
	for i, c := range []struct {
		name string
		due  func(*testing.T, *remembered) time.Time
	}{
		{"the renewal of a leaf", func(t *testing.T, k *remembered) time.Time {
			return certs.RenewalTime(parseTLS(t, secretOf(t, k.cp, "dev-apiserver-serving")).Cert)
		}},
		{"the renewal of a kubeconfig", func(t *testing.T, k *remembered) time.Time {
			k.r.LeafLifetime = time.Hour
			deleteSecrets(t, k.cp, "dev-lodia-kubeconfig")
			k.settle(t)
			return certs.RenewalTime(leafOf(t, secretOf(t, k.cp, "dev-lodia-kubeconfig")).Cert)
		}},
		{"the renewal of the request CA", func(t *testing.T, k *remembered) time.Time {
			ca, err := certs.NewCA("kubeconfig-requests-ca@2", k.clock.Now().Add(time.Minute), 9*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			updateSecret(t, k.cp, "dev-cakey-kubeconfig-requests", func(s *corev1.Secret) {
				s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, ca.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, ca.Key)}
			})
			return certs.RenewalTime(ca.Cert)
		}},
		{"the end of a request CA whose renewal waits for an object", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 0, ofRequestCA)
			k.settle(t)
			ca := parseTLS(t, secretOf(t, k.cp, "dev-cakey-kubeconfig-requests")).Cert
			k.clock.SetTime(certs.RenewalTime(ca))
			return ca.NotAfter
		}},
		{"the first use of a request CA that no link leads to", func(t *testing.T, k *remembered) time.Time {
			deleteSecrets(t, k.cp, "dev-cakey-kubeconfig-requests")
			return bundleHeldFor(t, k)
		}},
		{"the end of a request CA that no link leads from", func(t *testing.T, k *remembered) time.Time {
			deleteSecrets(t, k.cp, "dev-cakey-kubeconfig-requests")
			k.settle(t)
			newRotation(t, k.cp, "rotate", 0, ofRequestCA)
			return bundleHeldFor(t, k)
		}},
		{"the turn of a kubelet signer that waits", func(t *testing.T, k *remembered) time.Time {
			dueSigner(t, k.cp)
			return bundleHeldFor(t, k)
		}},
		{"the first use of a new client CA's signer", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 0)
			return bundleHeldFor(t, k)
		}},
		{"the last use of an old client CA's signer", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 0)
			k.clock.SetTime(bundleHeldFor(t, k))
			due := after(t, k, contract.KubeconfigDrain, "dev-kubelet-signer")
			for _, name := range kubeconfigs {
				backdateSecret(t, k.cp, name, time.Minute)
			}
			return due
		}},
		{"the last use of an old client CA's kubeconfig", func(t *testing.T, k *remembered) time.Time {
			loseKey(t, k.cp)
			newRotation(t, k.cp, "rotate", 0, replacing)
			k.clock.SetTime(bundleHeldFor(t, k))
			due := after(t, k, contract.KubeconfigDrain, kubeconfigs...)
			backdateSecret(t, k.cp, "dev-kubelet-signer", time.Minute)
			return due
		}},
		{"the first use of a client CA that no link leads to", func(t *testing.T, k *remembered) time.Time {
			loseKey(t, k.cp)
			newRotation(t, k.cp, "rotate", 0, replacing)
			held, writes := bundleHeldFor(t, k), k.r.Client
			k.clock.SetTime(held)
			k.r.Client = failingApply{Client: writes, secret: "dev-scheduler-kubeconfig"}
			if k.pass(t).Err == nil {
				t.Fatal("the run was not stopped before the scheduler's kubeconfig")
			}
			k.r.Client = writes
			updateSecret(t, k.cp, "dev-client-ca", func(s *corev1.Secret) { s.Labels["example.com/team"] = "a" })
			k.clock.SetTime(held.Add(-time.Minute))
			return bundleHeldFor(t, k)
		}},
		{"the end of a grace", func(t *testing.T, k *remembered) time.Time {
			o := newRotation(t, k.cp, "rotate", 3600, revoking)
			k.clock.SetTime(bundleHeldFor(t, k))
			k.clock.SetTime(after(t, k, contract.KubeconfigDrain, "dev-kubelet-signer"))
			k.settle(t)
			return expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared).Status.GraceEndTime.Time
		}},
		{"the end of an old kubelet signer", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 0)
			k.clock.SetTime(bundleHeldFor(t, k))
			k.clock.SetTime(after(t, k, contract.KubeconfigDrain, append(kubeconfigs, "dev-kubelet-signer")...))
			k.settle(t)
			old, err := certs.ParseCerts(secretOf(t, k.cp, "dev-kubelet-signer").Data["replaced.crt"])
			if err != nil || len(old) != 1 {
				t.Fatalf("dev-kubelet-signer holds the old signers %v (%v), want one", subjects(old), err)
			}
			return old[0].NotAfter
		}},
		{"the day of a replaced request CA", func(t *testing.T, k *remembered) time.Time {
			deleteSecrets(t, k.cp, "dev-cakey-kubeconfig-requests")
			k.settle(t)
			successor := parseTLS(t, secretOf(t, k.cp, "dev-cakey-kubeconfig-requests")).Cert
			return startOf(successor).Add(certs.KubeconfigRequestLifetime + time.Hour)
		}},
		{"the renewal of an etcd generation", func(t *testing.T, k *remembered) time.Time {
			k.clock.SetTime(k.clock.Now().Add(2 * day))
			deleteSecrets(t, k.cp, "dev-etcd-server-1")
			k.settle(t)
			return certs.RenewalTime(parseTLS(t, secretOf(t, k.cp, "dev-etcd-server-2")).Cert)
		}},
		{"the last use of an old cluster CA", func(t *testing.T, k *remembered) time.Time {
			reportComponents(t, k.cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1"}})
			newRotation(t, k.cp, "rotate", 0, ofClusterCA)
			return after(t, k, contract.KubeconfigDrain, "dev-apiserver-kubelet-client", "dev-apiserver-serving", "dev-konnectivity-server")
		}},
		{"the first use of a new ServiceAccount key", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 3600, ofServiceAccountKey)
			return after(t, k, propagation, "dev-sa-keys")
		}},
		{"the end of an old ServiceAccount key", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 3600, ofServiceAccountKey)
			k.clock.SetTime(after(t, k, propagation, "dev-sa-keys"))
			k.settle(t)
			return sinceOn(t, secretOf(t, k.cp, "dev-sa-keys")).Add(time.Hour)
		}},
		{"the first use of a new encryption key", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 3600, ofEncryptionKey)
			k.settle(t)
			return sinceOn(t, secretOf(t, k.cp, "dev-encryption-config")).Add(time.Hour)
		}},
		{"the first use of a new encryption key whose grace is lowered", func(t *testing.T, k *remembered) time.Time {
			o := newRotation(t, k.cp, "rotate", 7200, ofEncryptionKey)
			k.settle(t)
			lowerGrace(t, o, 3600)
			k.settle(t)
			return sinceOn(t, secretOf(t, k.cp, "dev-encryption-config")).Add(time.Hour)
		}},
		{"the first use of a new encryption key whose grace began anew", func(t *testing.T, k *remembered) time.Time {
			newRotation(t, k.cp, "rotate", 3600, ofEncryptionKey)
			k.settle(t)
			held := secretOf(t, k.cp, "dev-cakey-front-proxy")
			deleteSecrets(t, k.cp, "dev-cakey-front-proxy")
			for range 2 {
				k.clock.SetTime(k.clock.Now().Add(2 * time.Minute))
				k.pass(t)
			}
			putBack(t, k.cp, held)
			k.settle(t)
			return sinceOn(t, secretOf(t, k.cp, "dev-encryption-config")).Add(time.Hour)
		}},
		{"the beginning of a lost cluster CA's grace", clusterKeyLost},
		{"the end of a certificate of a lost internal CA", func(t *testing.T, k *remembered) time.Time {
			reissue(t, k.cp, secretOf(t, k.cp, "dev-cakey-front-proxy"), "dev-front-proxy-client", k.clock.Now(), 2*time.Hour, func(*certs.Profile) {})
			deleteSecrets(t, k.cp, "dev-cakey-front-proxy")
			newRotation(t, k.cp, "rotate", 0, ofInternalCAs, replacing)
			k.settle(t)
			return parseTLS(t, secretOf(t, k.cp, "dev-front-proxy-client")).Cert.NotAfter
		}},
		{"the end of a certificate of a lost cluster CA", func(t *testing.T, k *remembered) time.Time {
			lost := secretOf(t, k.cp, "dev-cakey-cluster")
			clusterKeyLost(t, k)
			reissue(t, k.cp, lost, "dev-konnectivity-server", k.clock.Now(), 2*time.Hour, func(*certs.Profile) {})
			return parseTLS(t, secretOf(t, k.cp, "dev-konnectivity-server")).Cert.NotAfter.Add(-contract.KubeconfigDrain)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, "answer-due-"+string(rune('a'+i)))
			publishEndpoint(t, cp)
			k := remembering(cp)
			k.settle(t)
			due := c.due(t, k)
			k.clock.SetTime(due.Add(-time.Second))
			k.settle(t)
			if before := k.pass(t); before.Fresh || before.Again != time.Second {
				t.Fatalf("a pass a second before %s ran: %t, and comes back in %s, want no run and the next in a second", c.name, before.Fresh, before.Again)
			}
			k.clock.SetTime(due)
			if at := k.pass(t); at.Err != nil || !at.Fresh {
				t.Errorf("the pass at %s ran: %t (%v), want a run", c.name, at.Fresh, at.Err)
			}
		})
	}
}

func TestASecretWithoutTheLabelUnderAFreeNameIsFoundByTheNextRunThatIsDue(t *testing.T) {
	cp := controlPlane(t, "answer-unlabelled")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	held := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-client-2", Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{
		{APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "other-uid", Controller: new(true)},
	}}}
	if err := k8s.Create(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	rests := func(when string) *pki.Answered {
		t.Helper()
		answered := k.pass(t)
		if answered.Err != nil || answered.Fresh || answered.Answer.Certificates.Status != metav1.ConditionTrue || answered.Again <= 0 {
			t.Fatalf("the pass %s ran: %t (%v), with the answer %+v and the next in %s, want none and the last answer", when, answered.Fresh, answered.Err, answered.Answer.Certificates, answered.Again)
		}
		return answered
	}
	due := k.clock.Now().Add(rests("after the Secret came").Again)
	k.clock.SetTime(due.Add(-time.Second))
	rests("a second before the next run is due")
	k.clock.SetTime(due)
	answered := k.pass(t)
	if c := answered.Answer.Certificates; answered.Err != nil || !answered.Fresh || c.Reason != lodiav1alpha1.ReasonSecretsControlledElsewhere || !strings.Contains(c.Message, held.Name+" is controlled by ConfigMap other") {
		t.Errorf("the pass at the time that is due ran: %t (%v), with the answer %+v, want a run that reports %s", answered.Fresh, answered.Err, c, held.Name)
	}
}

func TestAClockSetBackBehindTheLastRunBringsOne(t *testing.T) {
	cp := controlPlane(t, "answer-clock-back")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	ran := k.clock.Now()
	k.clock.SetTime(ran.Add(time.Hour))
	if k.pass(t).Fresh {
		t.Fatal("a pass an hour after the last run ran, with nothing due")
	}
	k.clock.SetTime(ran.Add(-time.Minute))
	if !k.pass(t).Fresh {
		t.Error("a pass before the last run took its answer")
	}
}

type changedAfterTheList struct {
	client.Reader
	change func()
}

func (r changedAfterTheList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if _, whole := list.(*corev1.SecretList); whole {
		r.change()
	}
	return nil
}

func TestASecretChangedWhileARunGoesOnBringsAnother(t *testing.T) {
	cp := controlPlane(t, "answer-changed-meanwhile")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	k.memory = pki.Memory{}
	k.r.Reader = changedAfterTheList{Reader: apiReader, change: func() {
		updateSecret(t, cp, "dev-front-proxy-client", func(s *corev1.Secret) { s.Labels["example.com/team"] = "a" })
	}}
	if answered := k.pass(t); answered.Err != nil || answered.Answer.Certificates.Status != metav1.ConditionTrue {
		t.Fatalf("the run ended with %+v, %v", answered.Answer, answered.Err)
	}
	k.r.Reader = apiReader
	if !k.pass(t).Fresh {
		t.Error("the pass after a run took its answer, although a Secret changed after the run had read it")
	}
	if k.pass(t).Fresh {
		t.Error("the run that read the change was followed by another")
	}
}

func TestARunThatReadsAChangeBeforeTheCacheShowsItIsFollowedByNone(t *testing.T) {
	cp := controlPlane(t, "answer-read-before")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	k.memory = pki.Memory{}
	cached := labelledSecrets(t, cp)
	updateSecret(t, cp, "dev-front-proxy-client", func(s *corev1.Secret) { s.Labels["example.com/team"] = "a" })
	if answered := answer(t, k.r, freshControlPlane(t, cp), pki.Seen{Secrets: cached}, &k.memory); answered.Err != nil || !answered.Fresh {
		t.Fatalf("the pass on a cache behind the change ran: %t (%v), want a run", answered.Fresh, answered.Err)
	}
	if k.pass(t).Fresh {
		t.Error("the run that had read the change was followed by another once the cache showed it")
	}
}

func TestARunThatLeavesCertificatesReadyFalseOrFailsIsFollowedByAnother(t *testing.T) {
	for i, c := range []struct {
		name, reason string
		change       func(*testing.T, *remembered)
		fails        bool
	}{
		{"a refused write", lodiav1alpha1.ReasonIssuing, func(t *testing.T, k *remembered) {
			deleteSecrets(t, k.cp, "dev-front-proxy-client")
			k.r.Client = failingApply{Client: controller, secret: "dev-front-proxy-client"}
		}, true},
		{"a refused write that CertificatesReady does not count", lodiav1alpha1.ReasonIssued, func(t *testing.T, k *remembered) {
			updateSecret(t, k.cp, "dev-front-proxy-client", func(s *corev1.Secret) { s.OwnerReferences = nil })
			k.r.Client = failingApply{Client: controller, secret: "dev-front-proxy-client"}
		}, true},
		{"another owner's Secret", lodiav1alpha1.ReasonSecretsControlledElsewhere, func(t *testing.T, k *remembered) { holdSecret(t, k.cp) }, false},
		{"a CA whose key is gone", lodiav1alpha1.ReasonCAMissing, func(t *testing.T, k *remembered) { deleteSecrets(t, k.cp, "dev-cakey-etcd") }, false},
		{"a key that cannot be read", lodiav1alpha1.ReasonSecretUnreadable, func(t *testing.T, k *remembered) {
			updateSecret(t, k.cp, "dev-sa-keys", func(s *corev1.Secret) { s.Data = map[string][]byte{lodiav1alpha1.SigningKeyKey: []byte("not a key")} })
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, "answer-unsettled-"+string(rune('a'+i)))
			publishEndpoint(t, cp)
			k := remembering(cp)
			k.settle(t)
			c.change(t, k)
			for pass := range 3 {
				answered := k.pass(t)
				if !answered.Fresh || answered.Answer.Certificates.Reason != c.reason || (answered.Err != nil) != c.fails {
					t.Fatalf("pass %d ran: %t, with %s and the error %v, want a run with %s", pass, answered.Fresh, answered.Answer.Certificates.Reason, answered.Err, c.reason)
				}
				if !c.fails && (answered.Again <= 0 || answered.Again > time.Minute) {
					t.Errorf("pass %d comes back in %s, want a minute at most", pass, answered.Again)
				}
			}
		})
	}
	t.Run("no endpoint", func(t *testing.T) {
		k := remembering(discoveredControlPlane(t, "answer-unsettled-endpoint"))
		for pass := range 4 {
			if answered := k.pass(t); answered.Err != nil || !answered.Fresh || answered.Answer.Certificates.Reason != lodiav1alpha1.ReasonWaitingForEndpoint {
				t.Fatalf("pass %d ran: %t, with %+v and the error %v", pass, answered.Fresh, answered.Answer, answered.Err)
			}
		}
	})
}

func TestARunThatCouldNotLookLeavesTheLastAnswer(t *testing.T) {
	cp := controlPlane(t, "answer-unlooked")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	last := k.pass(t).Answer
	deleteSecrets(t, cp, "dev-cakey-etcd")
	next := freshControlPlane(t, cp)
	meta.SetStatusCondition(&next.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonReconciling})
	k.r.Reader = failingRead{Reader: apiReader, read: "the labelled Secrets"}
	for range 2 {
		answered := k.pass(t)
		if answered.Err == nil || answered.Fresh || answered.Answer != last {
			t.Fatalf("a run that could not list the Secrets gave %+v, fresh %t, and the error %v, want the last answer and the error", answered.Answer, answered.Fresh, answered.Err)
		}
		answered.Lay(next)
		if c := meta.FindStatusCondition(next.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionUnknown {
			t.Fatalf("a run that could not look laid CertificatesReady %s over the record", c.Status)
		}
	}
	if answered := run(t, k.r, freshControlPlane(t, cp)); answered.Err == nil || answered.Answer != nil {
		t.Errorf("a first run that could not list the Secrets gave %+v, %v, want no answer and the error", answered.Answer, answered.Err)
	}
	k.r.Reader = apiReader
	if answered := k.pass(t); !answered.Fresh || answered.Answer.Certificates.Reason != lodiav1alpha1.ReasonCAMissing {
		t.Errorf("the pass that could look again ran: %t, with %+v", answered.Fresh, answered.Answer)
	}
}

func TestASignerThatWaitsGoesOnWithWhatTheRunBeforeWrote(t *testing.T) {
	cp := controlPlane(t, "answer-signer-steps")
	publishEndpoint(t, cp)
	k := remembering(cp)
	k.settle(t)
	old := dueSigner(t, cp)
	runs := func(what string) signerState {
		t.Helper()
		if answered := k.pass(t); answered.Err != nil || !answered.Fresh {
			t.Fatalf("the pass that %s ran: %t (%v)", what, answered.Fresh, answered.Err)
		}
		return readSigner(t, cp)
	}
	waits := runs("makes the next signer")
	if len(waits.next) != 1 || !containsCert(waits.bundle, waits.next[0]) || !waits.signer[0].Equal(old) {
		t.Fatalf("a run past the signer's renewal left %v to wait, with the bundle %v and the signer %v", subjects(waits.next), subjects(waits.bundle), subjects(waits.signer))
	}
	k.settle(t)
	k.clock.SetTime(appliedAt(t, secretOf(t, cp, "dev-client-ca")).Add(time.Second + propagation))
	if signs := runs("lets it sign"); !signs.signer[0].Equal(waits.next[0]) || len(signs.next) != 0 {
		t.Errorf("the run at the signer's turn left the signer %v, and %v to wait", subjects(signs.signer), subjects(signs.next))
	}
}

func TestTheAnswerNamesTheNewestWholeGenerationOfItsOwn(t *testing.T) {
	cp := controlPlane(t, "answer-generation")
	publishEndpoint(t, cp)
	r, clock := longLived(), clocktesting.NewFakePassiveClock(time.Now())
	r.Clock = clock
	expect := func(what string, want int, fails bool) {
		t.Helper()
		answered := run(t, r, freshControlPlane(t, cp))
		if (answered.Err != nil) != fails || answered.Answer.EtcdGeneration != want {
			t.Fatalf("%s: the answer names generation %d (%v), want %d", what, answered.Answer.EtcdGeneration, answered.Err, want)
		}
	}
	expect("one whole generation", 1, false)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	clock.SetTime(certs.RenewalTime(parseTLS(t, secretOf(t, cp, "dev-etcd-server-1")).Cert))
	r.Client = refusingNewPeers{controller}
	expect("a second one without its peers' certificate", 1, true)
	if secretsOf(t, cp)["dev-etcd-server-2"] == nil {
		t.Fatal("no part of the second generation was written")
	}
	r.Client = controller
	expect("a third one, whole", 3, false)

	third := func(change func(*corev1.Secret)) {
		t.Helper()
		for _, role := range []string{"ca", "server", "client", "peer", "backup-restore"} {
			updateSecret(t, cp, "dev-etcd-"+role+"-3", change)
		}
	}
	third(func(s *corev1.Secret) { s.OwnerReferences[0].UID = "11111111-2222-3333-4444-555555555555" })
	expect("the third one a predecessor's", 1, false)
	third(func(s *corev1.Secret) { s.OwnerReferences[0].UID = cp.UID })
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 3})
	expect("the third one its own again", 3, false)

	updateSecret(t, cp, "dev-etcd-client-3", func(s *corev1.Secret) { s.Finalizers = []string{"example.com/held"} })
	deleteSecrets(t, cp, "dev-etcd-client-3")
	expect("the third one with a Secret that is being deleted", 1, false)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 3, Ready: true})
	r.Client = refusingNewPeers{controller}
	expect("a fourth one without its peers' certificate", 1, true)
	r.Client = controller
	expect("a fifth one, whole", 5, false)
}

func TestTheAnswerIsOfTheSecretsThatTheRunLeaves(t *testing.T) {
	cp := controlPlane(t, "answer-content")
	publishEndpoint(t, cp)
	r := longLived()
	answers := func(change ...func(*lodiav1alpha1.ControlPlaneSpec)) *pki.Answer {
		t.Helper()
		fresh := freshControlPlane(t, cp)
		for _, c := range change {
			c(&fresh.Spec)
		}
		answered := run(t, r, fresh)
		if answered.Err != nil {
			t.Fatal(answered.Err)
		}
		return answered.Answer
	}
	first, _, third := answers(), answers(), answers()
	if third.Generation != cp.Generation || third.EtcdGeneration != first.EtcdGeneration {
		t.Errorf("the answer is of generation %d and names etcd's %d, want %d and %d", third.Generation, third.EtcdGeneration, cp.Generation, first.EtcdGeneration)
	}
	stamps := func(a *pki.Answer) map[string]string {
		out := map[string]string{}
		for s, at := range a.RestartTimes {
			if !at.IsZero() {
				out[s.Name(cp.Name)] = stampOf(at)
			}
		}
		return out
	}
	if stored := restartTimesOf(t, cp); len(stored) == 0 || !maps.Equal(stamps(first), stored) || !maps.Equal(stamps(third), stored) {
		t.Errorf("the run that wrote the Secrets answers with the stamps %v and one that read them back with %v, want %v", stamps(first), stamps(third), stored)
	}
	ca := parseTLS(t, secretOf(t, cp, "dev-cakey-cluster")).Cert
	if want := ca.NotBefore.Add(certs.Backdate); !third.ClusterCAIssued.Equal(want) {
		t.Errorf("the answer's cluster CA is of %s, want %s", third.ClusterCAIssued, want)
	}
	if len(third.ServiceAccountKeys) != 1 || third.KeysUnloaded != "" {
		t.Errorf("the answer has %d ServiceAccount keys (%s), want the one that signs", len(third.ServiceAccountKeys), third.KeysUnloaded)
	}

	updateSecret(t, cp, "dev-sa-keys", func(s *corev1.Secret) { s.Data = map[string][]byte{lodiav1alpha1.SigningKeyKey: []byte("not a key")} })
	if unread := answers(); len(unread.ServiceAccountKeys) != 0 || unread.KeysUnloaded == "" {
		t.Errorf("the answer over a key that does not load has %d keys and says %q", len(unread.ServiceAccountKeys), unread.KeysUnloaded)
	}
	holdSecret(t, cp)
	foreign := answers()
	updateSecret(t, cp, "dev-sa-keys", func(s *corev1.Secret) { s.OwnerReferences = nil })
	for whose, held := range map[string]*pki.Answer{"another owner's keys": foreign, "keys that a restore finds without an owner": answers(restoring)} {
		if want := "Secret dev-sa-keys is not this ControlPlane's, as CertificatesReady says"; len(held.ServiceAccountKeys) != 0 || held.KeysUnloaded != want {
			t.Errorf("the answer over %s has %d and says %q, want none and %q", whose, len(held.ServiceAccountKeys), held.KeysUnloaded, want)
		}
	}
}
