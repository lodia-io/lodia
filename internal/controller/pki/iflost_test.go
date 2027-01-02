// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
)

const (
	certificatesSay = "CertificatesReady of ControlPlane dev says what is missing"
	interruptsEtcd  = "can interrupt etcd"
)

type loss struct {
	name, secret, second string
	change               []func(*lodiav1alpha1.CredentialRotationSpec)
	cost, then, grace    string
}

var losses = []loss{
	{"service-account-key", "dev-sa-keys", "", []func(*lodiav1alpha1.CredentialRotationSpec){ofServiceAccountKey}, "refuses every token of the old one at once", lodiav1alpha1.ReasonCompleting, "0"},
	{"cluster-ca", "dev-cakey-cluster", "dev-ca-bundle", []func(*lodiav1alpha1.CredentialRotationSpec){ofClusterCA}, "cuts off every node and kubeconfig not replaced within 30 days", lodiav1alpha1.ReasonPreparing, "90000"},
	{"etcd-ca", "dev-cakey-etcd", "dev-etcd-ca", []func(*lodiav1alpha1.CredentialRotationSpec){etcdPair.of}, interruptsEtcd, lodiav1alpha1.ReasonCompleting, ""},
	{"front-proxy-ca", "dev-cakey-front-proxy", "dev-front-proxy-ca", []func(*lodiav1alpha1.CredentialRotationSpec){frontProxyPair.of}, "can interrupt extension API servers", lodiav1alpha1.ReasonCompleting, ""},
	{"client-ca", "dev-cakey-client", "dev-client-ca", nil, noMoreThanThat, lodiav1alpha1.ReasonCompleting, ""},
}

type losing struct {
	loss
	cp    *lodiav1alpha1.ControlPlane
	r     *pki.Part
	clock *clocktesting.FakePassiveClock
}

func (l loss) tenant(t *testing.T, namespace string) *losing {
	t.Helper()
	w := &losing{loss: l}
	w.cp, w.r, w.clock = clusterTenant(t, namespace)
	return w
}

func (w *losing) object(t *testing.T, change ...func(*lodiav1alpha1.CredentialRotationSpec)) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	return newRotation(t, w.cp, "rotate", 90000, append(slices.Clone(w.change), change...)...)
}

func (w *losing) says(t *testing.T, o *lodiav1alpha1.CredentialRotation, want string) {
	t.Helper()
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
}

func (w *losing) expectReplaced(t *testing.T, o *lodiav1alpha1.CredentialRotation) {
	t.Helper()
	s := secretsOf(t, w.cp)[w.secret]
	if s == nil {
		t.Fatalf("%s is still lost: %+v", w.secret, freshRotation(t, o).Status.Conditions)
	}
	if grace := string(s.Data["rotation-grace-seconds"]); !slices.Equal(uidsOn(s), []types.UID{o.UID}) || grace != w.grace {
		t.Errorf("%s names %v with a grace of %q, want %s with %q", w.secret, uidsOn(s), grace, o.UID, w.grace)
	}
	expectRotation(t, o, metav1.ConditionFalse, w.then)
}

func (w *losing) expectRotated(t *testing.T, o *lodiav1alpha1.CredentialRotation) {
	t.Helper()
	s := secretOf(t, w.cp, w.secret)
	if !slices.Equal(uidsOn(s), []types.UID{o.UID}) || s.Data["links.crt"] == nil && s.Data["next.key"] == nil {
		t.Errorf("%s holds %v for %v, want a rotation that the old one carries, for %s", w.secret, slices.Sorted(maps.Keys(s.Data)), uidsOn(s), o.UID)
	}
}

func (w *losing) saysReplace(t *testing.T, o *lodiav1alpha1.CredentialRotation) {
	t.Helper()
	saysReplace(t, o, func(s *lodiav1alpha1.CredentialRotationSpec) {
		if s.Credential == lodiav1alpha1.RotationCredentialClusterCA {
			s.GracePeriodSeconds = new(int64(90000))
		}
	})
}

func TestWhatIsLostIsReplacedOnlyOnceTheObjectSaysReplace(t *testing.T) {
	t.Parallel()
	for name, order := range map[string]func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation{
		"paused": func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation {
			t.Helper()
			paused := freshControlPlane(t, w.cp)
			paused.Spec.Paused = new(true)
			o := w.object(t)
			if err := w.r.Wait(t.Context(), paused); err != nil {
				t.Fatal(err)
			}
			deleteSecrets(t, w.cp, w.secret)
			return o
		},
		"refused": func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation {
			t.Helper()
			o := w.object(t)
			w.r.Client = failingApply{Client: controller, secret: w.secret}
			reconcileFails(t, w.r, w.cp)
			w.r.Client = controller
			deleteSecrets(t, w.cp, w.secret)
			return o
		},
		"unanswered": func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation {
			t.Helper()
			o := w.object(t)
			deleteSecrets(t, w.cp, w.secret)
			return o
		},
		"unseen": func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation {
			t.Helper()
			deleteSecrets(t, w.cp, w.secret)
			return w.object(t)
		},
		"under-way": func(t *testing.T, w *losing) *lodiav1alpha1.CredentialRotation {
			t.Helper()
			o := w.object(t)
			pass(t, w.r, w.clock, w.cp)
			w.expectRotated(t, o)
			deleteSecrets(t, w.cp, w.secret)
			return o
		},
	} {
		for _, l := range losses {
			t.Run(name+"/"+l.name, func(t *testing.T) {
				t.Parallel()
				w := l.tenant(t, "lost-"+name+"-"+l.name)
				o := order(t, w)
				for range 2 {
					pass(t, w.r, w.clock, w.cp)
					if secretsOf(t, w.cp)[w.secret] != nil {
						t.Fatalf("%s is replaced for an object without ifLost", w.secret)
					}
				}
				w.says(t, o, "Secret "+w.secret+" is lost or cannot be read: put its newest copy back, or have a CredentialRotation of "+string(o.Spec.Credential)+" with ifLost Replace, which "+w.cost+seeRunbook)
				w.saysReplace(t, o)
				pass(t, w.r, w.clock, w.cp)
				w.expectReplaced(t, o)
			})
		}
	}
}

func TestTheWordForOneLossCountsForNoneAfterTheGraceHasBegun(t *testing.T) {
	t.Parallel()
	const spent = "; ifLost of this object counted until its grace began: create another object if no copy will come"
	for name, goesOn := range map[string]func(t *testing.T, w *losing, o *lodiav1alpha1.CredentialRotation, second *corev1.Secret){
		"copy": func(t *testing.T, w *losing, o *lodiav1alpha1.CredentialRotation, second *corev1.Secret) {
			t.Helper()
			putBack(t, w.cp, second)
			reconcileOnce(t, w.r, w.cp)
			if s := secretOf(t, w.cp, w.secret); !bytes.Equal(s.Data[lodiav1alpha1.TLSCertKey], second.Data[lodiav1alpha1.TLSCertKey]) {
				t.Error("another cluster CA stands in place of the one that was put back")
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		},
		"another": func(t *testing.T, w *losing, o *lodiav1alpha1.CredentialRotation, _ *corev1.Secret) {
			t.Helper()
			again := newRotation(t, w.cp, "again", 90000, ofClusterCA, replacing)
			reconcileOnce(t, w.r, w.cp)
			if uids := uidsOn(secretOf(t, w.cp, w.secret)); !slices.Equal(uids, []types.UID{again.UID, o.UID}) {
				t.Errorf("the third cluster CA is for %v, want both objects", uids)
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
			if end := freshRotation(t, o).Status.GraceEndTime; end != nil {
				t.Errorf("before the grace of the third cluster CA begins the object names the end of the one before it, %s", end)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := losses[1].tenant(t, "lost-twice-"+name)
			loseClusterKey(t, w.r, w.clock, w.cp, "not replaced within 30 days")
			o := newRotation(t, w.cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
			since := prepared(t, w.r, w.clock, w.cp, o)
			second := secretOf(t, w.cp, w.secret)
			w.clock.SetTime(since.Add(20 * day))
			reconcileOnce(t, w.r, w.cp)

			deleteSecrets(t, w.cp, w.secret)
			asks := func(when string) {
				t.Helper()
				reconcileOnce(t, w.r, w.cp)
				if secretsOf(t, w.cp)[w.secret] != nil {
					t.Fatalf("%s a third cluster CA is made by the word for the first loss", when)
				}
				expectKeyMissing(t, w.cp, clusterCALost)
				w.says(t, o, clusterCALost+"not replaced within 30 days"+seeRunbook+spent)
				if end := freshRotation(t, o).Status.GraceEndTime; end == nil || !end.Time.Equal(since.Add(month)) {
					t.Errorf("%s the object names the end %v of its grace, want %s", when, end, since.Add(month))
				}
			}
			asks("after the second loss")
			refused := newRotation(t, w.cp, "refused", 90000, ofClusterCA, replacing)
			w.r.Client = failingApply{Client: controller, secret: w.secret}
			reconcileFails(t, w.r, w.cp)
			w.r.Client = controller
			if err := k8s.Delete(t.Context(), refused); err != nil {
				t.Fatal(err)
			}
			asks("without the other object, whose write was refused,")
			goesOn(t, w, o, second)
		})
	}
}

func TestWhatIsLostIsReplacedOnceWhateverHappensMeanwhile(t *testing.T) {
	t.Parallel()
	for _, l := range losses {
		for name, happens := range map[string]func(t *testing.T, w *losing, copied *corev1.Secret){
			"refused": func(t *testing.T, w *losing, _ *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				w.r.Client = failingApply{Client: controller, secret: w.secret}
				reconcileFails(t, w.r, w.cp)
				w.says(t, o, certificatesSay)
				w.r.Client = controller
				pass(t, w.r, w.clock, w.cp)
				w.expectReplaced(t, o)
			},
			"stopped-after": func(t *testing.T, w *losing, _ *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				w.r.Client = failingApply{Client: controller, secret: w.second}
				reconcileFails(t, w.r, w.cp)
				first := secretOf(t, w.cp, w.secret)
				w.r.Client = controller
				pass(t, w.r, w.clock, w.cp)
				if again := secretOf(t, w.cp, w.secret); !bytes.Equal(again.Data[lodiav1alpha1.TLSPrivateKeyKey], first.Data[lodiav1alpha1.TLSPrivateKeyKey]) {
					t.Errorf("the run after one that stopped behind %s made another", w.secret)
				}
				w.expectReplaced(t, o)
			},
			"stale-cache": func(t *testing.T, w *losing, _ *corev1.Secret) {
				t.Helper()
				o := w.object(t)
				w.r.Client = cacheOf{controller, *freshRotation(t, o)}
				w.saysReplace(t, o)
				pass(t, w.r, w.clock, w.cp)
				w.expectReplaced(t, o)
			},
			"deleted": func(t *testing.T, w *losing, _ *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				w.r.Client = failingApply{Client: controller, secret: w.secret}
				reconcileFails(t, w.r, w.cp)
				w.r.Client = controller
				if err := k8s.Delete(t.Context(), o); err != nil {
					t.Fatal(err)
				}
				pass(t, w.r, w.clock, w.cp)
				if secretsOf(t, w.cp)[w.secret] != nil {
					t.Errorf("%s is replaced for an object that is gone", w.secret)
				}
			},
			"copy-before": func(t *testing.T, w *losing, copied *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				putBack(t, w.cp, copied)
				pass(t, w.r, w.clock, w.cp)
				w.expectRotated(t, o)
			},
			"copy-during": func(t *testing.T, w *losing, copied *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				w.r.Client = beforeApply{controller, func(s *corev1.Secret) error {
					if s.Name == w.secret {
						putBack(t, w.cp, copied)
					}
					return nil
				}}
				reconcileOvertaken(t, w.r, w.cp)
				w.r.Client = controller
				pass(t, w.r, w.clock, w.cp)
				w.expectRotated(t, o)
			},
		} {
			if name == "stopped-after" && l.second == "" {
				continue
			}
			t.Run(l.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				w := l.tenant(t, "meanwhile-"+l.name+"-"+name)
				copied := secretOf(t, w.cp, w.secret)
				deleteSecrets(t, w.cp, w.secret)
				happens(t, w, copied)
			})
		}
	}
}

type cacheOf struct {
	client.Client
	rotation lodiav1alpha1.CredentialRotation
}

func (c cacheOf) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if rotations, ok := list.(*lodiav1alpha1.CredentialRotationList); ok {
		rotations.Items = []lodiav1alpha1.CredentialRotation{c.rotation}
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}
