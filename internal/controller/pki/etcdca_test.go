// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
)

func etcdTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Part, *clocktesting.FakePassiveClock) {
	t.Helper()
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	return cp, r, clock
}

func TestANewGenerationOfEtcdsCertificatesWaitsForTheMembersButNotForever(t *testing.T) {
	const twoWeeks = 14 * day
	for i, c := range []struct {
		name    string
		members contract.EtcdMembers
		waits   bool
		ahead   time.Duration
	}{
		{"every member runs the last one", contract.EtcdMembers{Generation: 1, Ready: true, Ahead: twoWeeks}, false, 0},
		{"one of three is away", contract.EtcdMembers{Generation: 1, Ahead: twoWeeks}, true, twoWeeks},
		{"one alone would not start again", contract.EtcdMembers{Generation: 1, Ready: true, Stranded: true}, true, 0},
		{"there is no etcd", contract.EtcdMembers{}, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, clock := etcdTenant(t, fmt.Sprintf("etcd-generation-waits-%d", i))
			etcdRuns(t, cp, c.members)
			server := parseTLS(t, secretOf(t, cp, "dev-etcd-server-1")).Cert
			clock.SetTime(certs.RenewalTime(server))
			reconcileOnce(t, r, cp)
			if c.waits {
				expectGenerations(t, cp, 1)
				latest := server.NotAfter.Add(-c.ahead)
				clock.SetTime(latest.Add(-time.Second))
				if result := reconcileOnce(t, r, cp); result.RequeueAfter != time.Second {
					t.Errorf("a second before the latest time for a new generation the run comes back in %s", result.RequeueAfter)
				}
				expectGenerations(t, cp, 1)
				clock.SetTime(latest)
				reconcileOnce(t, r, cp)
			}
			if secretsOf(t, cp)["dev-etcd-server-2"] == nil {
				t.Error("no new generation came when it had to")
			}
		})
	}
}

func TestAGenerationOfEtcdsCertificatesStaysAsLongAsAMemberMayRunIt(t *testing.T) {
	cp, r, clock := etcdTenant(t, "etcd-generations-stay")
	clock.SetTime(certs.RenewalTime(parseTLS(t, secretOf(t, cp, "dev-etcd-server-1")).Cert))
	for _, c := range []struct {
		name string
		etcd contract.EtcdMembers
		want []int
	}{
		{"in the run that writes the second", contract.EtcdMembers{Generation: 1, Ready: true}, []int{1, 2}},
		{"before the etcd names it", contract.EtcdMembers{Generation: 1, Ready: true}, []int{1, 2}},
		{"while the members roll", contract.EtcdMembers{Generation: 2}, []int{1, 2}},
		{"once each runs it", contract.EtcdMembers{Generation: 2, Ready: true}, []int{2}},
	} {
		etcdRuns(t, cp, c.etcd)
		reconcileOnce(t, r, cp)
		t.Log(c.name)
		expectGenerations(t, cp, c.want...)
	}
}

func TestAGenerationThatNoMemberCanStartWithIsReplacedAtOnce(t *testing.T) {
	cp, r, _ := etcdTenant(t, "etcd-generation-lost")
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1})
	server := secretOf(t, cp, "dev-etcd-server-1")
	updateSecret(t, cp, "dev-etcd-server-1", func(s *corev1.Secret) { s.Finalizers = []string{"druid.gardener.cloud/etcd-druid"} })
	deleteSecrets(t, cp, "dev-etcd-server-1")
	held := secretOf(t, cp, "dev-etcd-server-1")
	reconcileOnce(t, r, cp)
	secrets := secretsOf(t, cp)
	for _, role := range []string{"ca", "server", "client", "peer", "backup-restore"} {
		if secrets["dev-etcd-"+role+"-1"] == nil || secrets["dev-etcd-"+role+"-2"] == nil {
			t.Errorf("%s of generation 1 has left before a member runs the second, or that lacks it", role)
		}
	}
	if secrets["dev-etcd-server-1"].ResourceVersion != held.ResourceVersion {
		t.Error("the Secret that is being deleted was written")
	}
	if !parseTLS(t, secrets["dev-etcd-server-2"]).Cert.Equal(parseTLS(t, server).Cert) {
		t.Error("the certificate of a Secret that is being deleted did not go on into the next generation")
	}

	etcdRuns(t, cp, contract.EtcdMembers{Generation: 2, Ready: true})
	updateSecret(t, cp, "dev-etcd-server-1", func(s *corev1.Secret) { s.Finalizers = nil })
	reconcileOnce(t, r, cp)
	expectGenerations(t, cp, 2)

	etcdRuns(t, cp, contract.EtcdMembers{Generation: 2})
	deleteSecrets(t, cp, "dev-etcd-client-2")
	reconcileOnce(t, r, cp)
	secrets = secretsOf(t, cp)
	if secrets["dev-etcd-client-2"] != nil || secrets["dev-etcd-client-3"] == nil {
		t.Error("a Secret of generation 2 that is gone was written again in its place, and not a third generation")
	}
}

func rotatedRecord(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca string, linked bool, at time.Time) *certs.Certificate {
	t.Helper()
	next, err := certs.NewCA(ca+"-ca@"+fmt.Sprint(at.UnixNano()), at, 30*365*day)
	if err != nil {
		t.Fatal(err)
	}
	updateSecret(t, cp, "dev-cakey-"+ca, func(s *corev1.Secret) {
		old := parseTLS(t, s)
		s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, next.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, next.Key), "replaced.crt": mustPEM(t, old.Cert), "rotation-uid": []byte("rotate")}
		if linked {
			link, err := old.Certify(next.Cert, next.Cert.NotAfter)
			if err != nil {
				t.Fatal(err)
			}
			s.Data["links.crt"] = mustPEM(t, link)
		}
	})
	return next
}

func TestAPairThatIsLostWaitsForTheMembersToTrustItsNewCA(t *testing.T) {
	cp, r, clock := etcdTenant(t, "etcd-pair-waits")
	next := rotatedRecord(t, cp, "etcd", false, clock.Now().Add(time.Second))
	deleteSecrets(t, cp, "dev-apiserver-etcd-client")
	clock.SetTime(clock.Now().Add(2 * time.Second))
	reconcileOnce(t, r, cp)
	if secretsOf(t, cp)["dev-apiserver-etcd-client"] != nil {
		t.Fatal("the new CA has signed the API servers' certificate, which every member refuses")
	}
	c := certificatesReady(t, cp)
	if want := "dev-apiserver-etcd-client is lost or has ended; the new etcd CA signs it once every member of etcd trusts that CA, see DatastoreReady"; c.Reason != lodiav1alpha1.ReasonIssuing || c.Message != want {
		t.Errorf("CertificatesReady is %s %q, want Issuing %q", c.Reason, c.Message, want)
	}
	expectGenerations(t, cp, 1, 2)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 2, Ready: true})
	reconcileOnce(t, r, cp)
	if pair := parseTLS(t, secretOf(t, cp, "dev-apiserver-etcd-client")).Cert; pair.CheckSignatureFrom(next.Cert) != nil {
		t.Errorf("once every member trusts the new CA, %s has signed the certificate", pair.Issuer.CommonName)
	}
}
