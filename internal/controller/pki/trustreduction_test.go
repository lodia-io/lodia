// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

func reductionOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	return secretOf(t, cp, "dev-client-ca").Annotations[lodiav1alpha1.RestartTimeAnnotation]
}

func restartTimesOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]string {
	t.Helper()
	out := map[string]string{}
	for name, s := range secretsOf(t, cp) {
		if at, ok := s.Annotations[lodiav1alpha1.RestartTimeAnnotation]; ok {
			out[name] = at
		}
	}
	return out
}

func allRestartingAt(at time.Time) map[string]string {
	return map[string]string{"dev-client-ca": stampOf(at), "dev-etcd-ca": stampOf(at), "dev-ca-bundle": stampOf(at), "dev-konnectivity-server": stampOf(at)}
}

func stampOf(at time.Time) string {
	return at.UTC().Format(time.RFC3339)
}

func reportTrustLost(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatusAs(t, cp, "test/tenant", map[string]any{"addons": map[string]any{"trustTime": reductionOf(t, cp)}})
}

func applyStatusAs(t *testing.T, cp *lodiav1alpha1.ControlPlane, manager string, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(manager), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func stampedTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Part, *clocktesting.FakePassiveClock, time.Time) {
	t.Helper()
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := newReconciler(time.Hour)
	r.Clock = now
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	if got := reductionOf(t, cp); got != stampOf(start) {
		t.Fatalf("the tenant's first bundle carries %s %q, want the time of its run, %s", lodiav1alpha1.RestartTimeAnnotation, got, stampOf(start))
	}
	return cp, r, now, start
}

func storeBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, list ...*x509.Certificate) {
	t.Helper()
	s := secretOf(t, cp, "dev-client-ca")
	s.Data = map[string][]byte{lodiav1alpha1.CACertKey: mustBundle(t, list...)}
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func TestATenantsFirstSecretsAreStampedAndAPassThatChangesNothingKeepsTheirStamps(t *testing.T) {
	cp, r, now, start := stampedTenant(t, "trust-first")
	if got, want := restartTimesOf(t, cp), allRestartingAt(start); !maps.Equal(got, want) {
		t.Errorf("a new tenant has the stamps %v, want %v", got, want)
	}
	versions, _ := resourceVersions(t, cp)
	now.SetTime(start.Add(time.Minute))
	reconcileOnce(t, r, cp)
	if after, _ := resourceVersions(t, cp); !maps.Equal(after, versions) {
		t.Errorf("a run that changes nothing took the Secrets from %v to %v", versions, after)
	}
}

func TestAChangeOfWhatIsReadOnlyAtAStartMovesItsStampAlone(t *testing.T) {
	broken := func(names ...string) func(*testing.T, *lodiav1alpha1.ControlPlane) {
		return func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			for _, name := range names {
				updateSecret(t, cp, name, func(s *corev1.Secret) {
					for key := range s.Data {
						s.Data[key] = []byte("nothing that parses")
					}
				})
			}
		}
	}
	for i, c := range []struct {
		name   string
		change func(*testing.T, *lodiav1alpha1.ControlPlane)
		moved  []string
	}{
		{"the etcd CA bundle's content", broken("dev-etcd-ca"), []string{"dev-etcd-ca"}},
		{"the cluster CA bundle's content", broken("dev-ca-bundle"), []string{"dev-ca-bundle"}},
		{"konnectivity-server's certificate", broken("dev-konnectivity-server"), []string{"dev-konnectivity-server"}},
		{"all three in one run", broken("dev-etcd-ca", "dev-ca-bundle", "dev-konnectivity-server"), []string{"dev-etcd-ca", "dev-ca-bundle", "dev-konnectivity-server"}},
		{"what every component reloads", broken("dev-apiserver-serving", "dev-front-proxy-client", "dev-scheduler-kubeconfig"), nil},
		{"a key that another writes", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			updateSecret(t, cp, "dev-etcd-ca", func(s *corev1.Secret) { s.Data["another"] = []byte("key") })
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, now, start := stampedTenant(t, "trust-content-"+strconv.Itoa(i))
			c.change(t, cp)
			now.SetTime(start.Add(time.Minute))
			reconcileOnce(t, r, cp)
			want := allRestartingAt(start)
			for _, name := range c.moved {
				want[name] = stampOf(start.Add(time.Minute))
			}
			if got := restartTimesOf(t, cp); !maps.Equal(got, want) {
				t.Errorf("after a change of %s the stamps are %v, want %v", c.name, got, want)
			}
		})
	}
}

func TestOnlyACertificateLeavingTheBundleUnexpiredOrSelfIssuedMovesItsStamp(t *testing.T) {
	for _, c := range []struct {
		name    string
		extra   func(*testing.T, *certs.Certificate, *x509.Certificate, time.Time) []*x509.Certificate
		dropped int
		stamps  bool
	}{
		{"a root of another client CA", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{newCA(t, "client-ca@1", at, time.Hour)}
		}, 1, true},
		{"an expired root", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{newCA(t, "client-ca@1", at.Add(-2*time.Hour), time.Hour)}
		}, 1, true},
		{"a request CA inside its day past the newest ten", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			var list []*x509.Certificate
			for i := 2; i <= 12; i++ {
				list = append(list, newCA(t, "kubeconfig-requests-ca@"+strconv.Itoa(i), at, time.Hour))
			}
			return list
		}, 1, true},
		{"a request CA newer than the stored one", func(t *testing.T, _ *certs.Certificate, current *x509.Certificate, at time.Time) []*x509.Certificate {
			stamp, err := strconv.ParseInt(strings.TrimPrefix(current.Subject.CommonName, "kubeconfig-requests-ca@"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return []*x509.Certificate{newCA(t, "kubeconfig-requests-ca@"+strconv.FormatInt(stamp+1, 10), at, time.Hour)}
		}, 1, true},
		{"a request CA past its day", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{newCA(t, "kubeconfig-requests-ca@1", at.Add(-31*time.Hour), 100*time.Hour), newCA(t, "kubeconfig-requests-ca@2", at.Add(-30*time.Hour), 100*time.Hour)}
		}, 1, false},
		{"an expired kubelet signer", func(t *testing.T, clientCA *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{issue(t, clientCA, certs.Profile{CommonName: "kubelet-signer@1", CA: true}, at.Add(-2*time.Hour))}
		}, 1, false},
		{"a leaf of the client CA", func(t *testing.T, clientCA *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{issue(t, clientCA, certs.Profile{CommonName: "leaf", Usages: clientAuth}, at)}
		}, 1, true},
		{"a signer of another CA", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			root, err := certs.NewCA("someone-ca@1", at, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			return []*x509.Certificate{issue(t, root, certs.Profile{CommonName: "kubelet-signer@3", CA: true}, at)}
		}, 1, true},
		{"an expired signer of another CA", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			root, err := certs.NewCA("someone-ca@1", at.Add(-2*time.Hour), 3*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			return []*x509.Certificate{issue(t, root, certs.Profile{CommonName: "kubelet-signer@3", CA: true}, at.Add(-2*time.Hour))}
		}, 1, false},
		{"a root self-signed with SHA-1", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{signedByItsOwnKey(t, "owners-client-ca", "owners-client-ca", x509.ECDSAWithSHA1, at)}
		}, 1, true},
		{"a CA signed by its own key under another name", func(t *testing.T, _ *certs.Certificate, _ *x509.Certificate, at time.Time) []*x509.Certificate {
			return []*x509.Certificate{signedByItsOwnKey(t, "client-ca@2", "someone-ca@1", x509.ECDSAWithSHA256, at)}
		}, 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, now, start := stampedTenant(t, "trust-"+strings.ReplaceAll(strings.ToLower(c.name), " ", "-"))
			stored := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
			clientCA := parseTLS(t, secretOf(t, cp, "dev-cakey-client"))
			current := parseTLS(t, secretOf(t, cp, "dev-cakey-kubeconfig-requests")).Cert
			extra := c.extra(t, clientCA, current, start)
			storeBundle(t, cp, append(stored, extra...)...)
			later := start.Add(time.Minute)
			now.SetTime(later)
			reconcileOnce(t, r, cp)
			bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
			dropped := 0
			for _, e := range extra {
				if !containsCert(bundle, e) {
					dropped++
				}
			}
			if dropped != c.dropped {
				t.Fatalf("the run dropped %d of %v, want %d", dropped, subjects(extra), c.dropped)
			}
			want := stampOf(start)
			if c.stamps {
				want = stampOf(later)
			}
			if got := reductionOf(t, cp); got != want {
				t.Errorf("a bundle that dropped %s carries %q, want %q", c.name, got, want)
			}
		})
	}
}

func TestARenewalMovesTheStampOfKonnectivityServersCertificateAlone(t *testing.T) {
	cp, r, now, start := stampedTenant(t, "trust-joining")
	before := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	now.SetTime(start.Add(41 * time.Minute))
	for range 3 {
		reconcileOnce(t, r, cp)
	}
	after := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	if len(after) != len(before)+2 {
		t.Fatalf("the bundle holds %v after a renewal, want %v with the new signer and request CA", subjects(after), subjects(before))
	}
	want := allRestartingAt(start)
	want["dev-konnectivity-server"] = stampOf(start.Add(41 * time.Minute))
	if got := restartTimesOf(t, cp); !maps.Equal(got, want) {
		t.Errorf("after a renewal the stamps are %v, want %v", got, want)
	}
}

func TestABundleWrittenAgainOrWithoutItsStampIsStamped(t *testing.T) {
	for _, c := range []struct {
		name  string
		write func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"a bundle put back without the annotation", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			s := secretOf(t, cp, "dev-client-ca")
			delete(s.Annotations, lodiav1alpha1.RestartTimeAnnotation)
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{"a bundle whose annotation is no time", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			s := secretOf(t, cp, "dev-client-ca")
			s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = "yesterday"
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{"a bundle lost", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			deleteSecrets(t, cp, "dev-client-ca")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, now, start := stampedTenant(t, "trust-"+strings.ReplaceAll(strings.ToLower(c.name), " ", "-"))
			before := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
			c.write(t, cp)
			later := start.Add(time.Minute)
			now.SetTime(later)
			reconcileOnce(t, r, cp)
			expectBundle(t, cp, before...)
			if got := reductionOf(t, cp); got != stampOf(later) {
				t.Errorf("%s carries %q after a run, want %q", c.name, got, stampOf(later))
			}
		})
	}
}

func TestAStampSurvivesARestartAndAFailedWriteOfTheBundle(t *testing.T) {
	cp, r, now, start := stampedTenant(t, "trust-restart")
	stored := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	storeBundle(t, cp, append(stored, newCA(t, "client-ca@1", start, time.Hour))...)
	now.SetTime(start.Add(time.Minute))
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	if got := reductionOf(t, cp); got != stampOf(start) {
		t.Fatalf("a refused write of the bundle left %q, want %q", got, stampOf(start))
	}
	later := start.Add(2 * time.Minute)
	now.SetTime(later)
	r.Client = controller
	reconcileOnce(t, r, cp)
	expectBundle(t, cp, stored...)
	if got := reductionOf(t, cp); got != stampOf(later) {
		t.Fatalf("the run after a refused write left %q, want %q", got, stampOf(later))
	}
	version := secretOf(t, cp, "dev-client-ca").ResourceVersion
	restarted := newReconciler(time.Hour)
	restarted.Clock = clocktesting.NewFakePassiveClock(start.Add(3 * time.Minute))
	reconcileOnce(t, restarted, cp)
	if s := secretOf(t, cp, "dev-client-ca"); s.ResourceVersion != version || reductionOf(t, cp) != stampOf(later) {
		t.Errorf("a restarted reconciler left the bundle at resourceVersion %s with %q, want %s with %q", s.ResourceVersion, reductionOf(t, cp), version, stampOf(later))
	}
}

func TestAStampMovesPastEachThatAComponentMayHaveRestartedFor(t *testing.T) {
	none := func(time.Time) time.Time { return time.Time{} }
	ahead := func(start time.Time) time.Time { return start.Add(time.Hour) }
	for _, c := range []struct {
		name     string
		secret   string
		stored   func(time.Time) string
		template func(time.Time) time.Time
		want     time.Duration
	}{
		{"a stored stamp ahead of the clock", "dev-client-ca", func(start time.Time) string { return stampOf(ahead(start)) }, none, time.Hour + time.Second},
		{"a stored stamp that is no time", "dev-client-ca", func(time.Time) string { return "yesterday" }, none, time.Minute},
		{"another Secret's stamp ahead of the clock", "dev-ca-bundle", func(start time.Time) string { return stampOf(ahead(start)) }, none, time.Hour + time.Second},
		{"a template's stamp ahead of the clock", "dev-client-ca", stampOf, ahead, time.Hour + time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, now, start := stampedTenant(t, "trust-"+strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(c.name, "'", ""), " ", "-")))
			stored := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
			storeBundle(t, cp, append(stored, newCA(t, "client-ca@1", start, time.Hour))...)
			updateSecret(t, cp, c.secret, func(s *corev1.Secret) { s.Annotations[lodiav1alpha1.RestartTimeAnnotation] = c.stored(start) })
			now.SetTime(start.Add(time.Minute))
			if answered := answer(t, r, freshControlPlane(t, cp), labelledSecrets(t, cp), c.template(start), &pki.Memory{}); answered.Err != nil {
				t.Fatal(answered.Err)
			}
			expectBundle(t, cp, stored...)
			if got, want := reductionOf(t, cp), stampOf(start.Add(c.want)); got != want {
				t.Errorf("a root dropped over %s leaves %q, want %q", c.name, got, want)
			}
		})
	}
}

func TestTwoReductionsWithinASecondGiveTwoStamps(t *testing.T) {
	cp, r, now, start := stampedTenant(t, "trust-same-second")
	stored := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	var stamps []string
	for i, at := range []time.Duration{100 * time.Millisecond, 600 * time.Millisecond} {
		storeBundle(t, cp, append(stored, newCA(t, "client-ca@"+strconv.Itoa(i+1), start, time.Hour))...)
		now.SetTime(start.Add(at))
		reconcileOnce(t, r, cp)
		expectBundle(t, cp, stored...)
		stamps = append(stamps, reductionOf(t, cp))
	}
	if want := []string{stampOf(start.Add(time.Second)), stampOf(start.Add(2 * time.Second))}; !slices.Equal(stamps, want) {
		t.Errorf("two roots dropped within the second of the first stamp leave %v, want %v", stamps, want)
	}
}

func newCA(t *testing.T, name string, at time.Time, lifetime time.Duration) *x509.Certificate {
	t.Helper()
	c, err := certs.NewCA(name, at, lifetime)
	if err != nil {
		t.Fatal(err)
	}
	return c.Cert
}

func signedByItsOwnKey(t *testing.T, subject, issuer string, algorithm x509.SignatureAlgorithm, at time.Time) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: subject},
		NotBefore:             at.Add(-time.Minute),
		NotAfter:              at.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		SignatureAlgorithm:    algorithm,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, &x509.Certificate{Subject: pkix.Name{CommonName: issuer}}, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func issue(t *testing.T, ca *certs.Certificate, p certs.Profile, at time.Time) *x509.Certificate {
	t.Helper()
	c, err := ca.Issue(p, at, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return c.Cert
}
