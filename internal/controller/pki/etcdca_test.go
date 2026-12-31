// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"crypto/x509"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func youngerGeneration(t *testing.T, cp *lodiav1alpha1.ControlPlane, r *pki.Part, clock *clocktesting.FakePassiveClock) *x509.Certificate {
	t.Helper()
	clock.SetTime(clock.Now().Add(time.Hour))
	deleteSecrets(t, cp, "dev-etcd-client-1")
	reconcileOnce(t, r, cp)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 2, Ready: true})
	reconcileOnce(t, r, cp)
	expectGenerations(t, cp, 2)
	return parseTLS(t, secretOf(t, cp, "dev-etcd-server-2")).Cert
}

func TestANewGenerationOfEtcdsCertificatesWaitsForTheMembersButNotForever(t *testing.T) {
	for i, c := range []struct {
		name    string
		members contract.EtcdMembers
		waits   bool
	}{
		{"every member runs the last one", contract.EtcdMembers{Generation: 2, Ready: true}, false},
		{"one of three is away", contract.EtcdMembers{Generation: 2}, true},
		{"one alone would not start again", contract.EtcdMembers{Generation: 2, Ready: true, Stranded: true}, true},
		{"there is no etcd", contract.EtcdMembers{}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, clock := etcdTenant(t, fmt.Sprintf("etcd-generation-waits-%d", i))
			last := youngerGeneration(t, cp, r, clock)
			etcdRuns(t, cp, c.members)
			clock.SetTime(certs.RenewalTime(last))
			reconcileOnce(t, r, cp)
			if c.waits {
				expectGenerations(t, cp, 2)
				clock.SetTime(last.NotAfter.Add(-time.Second))
				if result := reconcileOnce(t, r, cp); result.RequeueAfter != 2*time.Second {
					t.Errorf("a second before the end of the certificates the run comes back in %s, want 2s", result.RequeueAfter)
				}
				expectGenerations(t, cp, 2)
				clock.SetTime(last.NotAfter.Add(time.Second))
				reconcileOnce(t, r, cp)
			}
			if secretsOf(t, cp)["dev-etcd-server-3"] == nil {
				t.Error("no new generation came when it had to")
			}
		})
	}
}

func TestCertificatesReadySaysWhatARenewalOfEtcdsCertificatesWaitsFor(t *testing.T) {
	cp, r, clock := etcdTenant(t, "etcd-renewal-waits")
	last := youngerGeneration(t, cp, r, clock)
	clock.SetTime(certs.RenewalTime(last))
	const wait = "etcd's next certificates wait until "
	ends := "; the present ones end " + stampOf(last.NotAfter)
	for _, c := range []struct {
		name    string
		members contract.EtcdMembers
		says    string
	}{
		{"one of three is away", contract.EtcdMembers{Generation: 2}, wait + "every member is ready, see DatastoreReady" + ends},
		{"one alone would not start again", contract.EtcdMembers{Generation: 2, Ready: true, Stranded: true}, wait + "a snapshot reaches the bucket, see BackupReady" + ends},
		{"one alone is away, and would not start again", contract.EtcdMembers{Generation: 2, Stranded: true}, wait + "every member is ready, see DatastoreReady" + ends},
		{"every member runs the last ones", contract.EtcdMembers{Generation: 2, Ready: true}, "every certificate verifies and is valid beyond its renewal time"},
		{"they restart for the next ones", contract.EtcdMembers{Generation: 3}, "every certificate verifies and is valid beyond its renewal time"},
	} {
		etcdRuns(t, cp, c.members)
		reconcileOnce(t, r, cp)
		if got := certificatesReady(t, cp); got.Status != metav1.ConditionTrue || got.Message != c.says {
			t.Errorf("%s: CertificatesReady is %s: %q, want True: %q", c.name, got.Status, got.Message, c.says)
		}
	}
}

func TestTheEndOfTheCertificatesThatAMemberStillShowsBringsARun(t *testing.T) {
	cp, r, clock := etcdTenant(t, "etcd-older-ends")
	second := youngerGeneration(t, cp, r, clock)
	clock.SetTime(certs.RenewalTime(second))
	reconcileOnce(t, r, cp)
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 3})
	look := func(at time.Time) *pki.Answered {
		t.Helper()
		clock.SetTime(at)
		answered := run(t, r, freshControlPlane(t, cp))
		if answered.Err != nil {
			t.Fatal(answered.Err)
		}
		expectGenerations(t, cp, 2, 3)
		return answered
	}
	if before := look(second.NotAfter); before.Answer.EtcdApart || before.Again != time.Second {
		t.Errorf("in the last second of the second generation's certificates the members are apart: %t, and the run comes back in %s", before.Answer.EtcdApart, before.Again)
	}
	if !look(second.NotAfter.Add(time.Second)).Answer.EtcdApart {
		t.Error("nobody is told of a member that shows a certificate which has ended")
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

func TestAGenerationWithASecretThatIsBeingDeletedGoesOnUntilTheNextOneMayCome(t *testing.T) {
	cp, r, _ := etcdTenant(t, "etcd-generation-deleted")
	server := secretOf(t, cp, "dev-etcd-server-1")
	updateSecret(t, cp, "dev-etcd-server-1", func(s *corev1.Secret) { s.Finalizers = []string{"druid.gardener.cloud/etcd-druid"} })
	deleteSecrets(t, cp, "dev-etcd-server-1")
	held := secretOf(t, cp, "dev-etcd-server-1")
	for _, members := range []contract.EtcdMembers{{Generation: 1}, {Generation: 1, Ready: true, Stranded: true}} {
		etcdRuns(t, cp, members)
		reconcileOnce(t, r, cp)
		expectGenerations(t, cp, 1)
	}
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1, Ready: true})
	reconcileOnce(t, r, cp)
	expectGenerations(t, cp, 1, 2)
	secrets := secretsOf(t, cp)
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
}

func TestAGenerationThatNoMemberCanStartWithIsReplacedAtOnce(t *testing.T) {
	cp, r, _ := etcdTenant(t, "etcd-generation-lost")
	etcdRuns(t, cp, contract.EtcdMembers{Generation: 1})
	deleteSecrets(t, cp, "dev-etcd-client-1")
	reconcileOnce(t, r, cp)
	secrets := secretsOf(t, cp)
	if secrets["dev-etcd-client-1"] != nil || secrets["dev-etcd-client-2"] == nil {
		t.Error("a Secret of generation 1 that is gone was written again in its place, and not a second generation")
	}
	for _, role := range []string{"ca", "server", "peer", "backup-restore"} {
		if secrets["dev-etcd-"+role+"-1"] == nil {
			t.Errorf("%s of generation 1 has left before every member runs the second", role)
		}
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

func TestAGenerationThatTheEtcdNamesIsReplacedOnceItIsLostWhateverStandsBeforeIt(t *testing.T) {
	for i, lost := range []string{"dev-etcd-client-3", "dev-etcd-ca-3"} {
		t.Run(lost, func(t *testing.T) {
			cp, r, clock := etcdTenant(t, fmt.Sprintf("etcd-named-lost-%d", i))
			rotatedRecord(t, cp, "etcd", true, clock.Now())
			reconcileOnce(t, r, cp)
			etcdRuns(t, cp, contract.EtcdMembers{Generation: 2, Ready: true})
			reconcileOnce(t, r, cp)
			clock.SetTime(clock.Now().Add(propagation + 10*time.Second))
			reconcileOnce(t, r, cp)
			expectGenerations(t, cp, 2, 3)
			etcdRuns(t, cp, contract.EtcdMembers{Generation: 3})
			deleteSecrets(t, cp, lost)
			reconcileOnce(t, r, cp)
			if secretsOf(t, cp)["dev-etcd-client-4"] == nil {
				t.Errorf("the etcd names generation 3, which no member can start with without %s, and no other comes", lost)
			}
		})
	}
}

func TestANewCASignsNoGenerationWhileTheMembersHaveYetToTakeTheOneThatNamesIt(t *testing.T) {
	cp, r, clock := etcdTenant(t, "etcd-not-taken")
	rotatedRecord(t, cp, "etcd", false, clock.Now())
	reconcileOnce(t, r, cp)
	expectGenerations(t, cp, 1, 2)
	reportComponents(t, cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1", "restartTime": stampOf(clock.Now().Add(time.Minute))}})
	deleteSecrets(t, cp, "dev-etcd-client-1")
	reconcileOnce(t, r, cp)
	if third := secretsOf(t, cp)["dev-etcd-server-3"]; third != nil {
		t.Errorf("%s has signed a third generation, and every member runs the first", parseTLS(t, third).Cert.Issuer.CommonName)
	}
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
