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
	noMoreThanThat  = ", which costs no more than the rotation itself"
	interrupts      = ", which can interrupt etcd and extension API servers"
)

type loss struct {
	name, secret, second string
	change               []func(*lodiav1alpha1.CredentialRotationSpec)
	cost, then, grace    string
}

var losses = []loss{
	{"service-account-key", "dev-sa-keys", "", []func(*lodiav1alpha1.CredentialRotationSpec){ofServiceAccountKey}, ", which refuses every token of the old ServiceAccount key at once", lodiav1alpha1.ReasonCompleting, "0"},
	{"cluster-ca", "dev-cakey-cluster", "dev-ca-bundle", []func(*lodiav1alpha1.CredentialRotationSpec){ofClusterCA}, ", which cuts off every node and kubeconfig not replaced within 30 days", lodiav1alpha1.ReasonPreparing, "90000"},
	{"internal-cas", "dev-cakey-etcd", "dev-etcd-ca", []func(*lodiav1alpha1.CredentialRotationSpec){ofInternalCAs}, interrupts, lodiav1alpha1.ReasonCompleting, ""},
	{"client-ca", "dev-cakey-client", "dev-client-ca", nil, noMoreThanThat, lodiav1alpha1.ReasonCompleting, ""},
	{"client-ca-revoke", "dev-cakey-client", "dev-client-ca", []func(*lodiav1alpha1.CredentialRotationSpec){revoking}, noMoreThanThat, lodiav1alpha1.ReasonPreparing, "90000"},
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
				w.says(t, o, "Secret "+w.secret+" is lost: put its newest copy back, or set ifLost to Replace"+w.cost+seeRunbook)
				w.saysReplace(t, o)
				pass(t, w.r, w.clock, w.cp)
				w.expectReplaced(t, o)
			})
		}
	}
}

func TestWhatIsLostIsReplacedOnceWhateverHappensMeanwhile(t *testing.T) {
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
			"restored": func(t *testing.T, w *losing, _ *corev1.Secret) {
				t.Helper()
				o := w.object(t, replacing)
				restored := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: o.Name, Namespace: o.Namespace, Annotations: map[string]string{lodiav1alpha1.DecidedUIDAnnotation: string(o.UID)}}, Spec: o.Spec}
				if err := k8s.Delete(t.Context(), o); err != nil {
					t.Fatal(err)
				}
				if err := k8s.Create(t.Context(), restored); err != nil {
					t.Fatal(err)
				}
				pass(t, w.r, w.clock, w.cp)
				expectRotation(t, restored, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
				if secretsOf(t, w.cp)[w.secret] != nil {
					t.Errorf("%s is replaced for the copy of an object that Lodia has acted on", w.secret)
				}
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

func TestAnInternalCALostInTheMiddleWaitsForTheWordOfAnObject(t *testing.T) {
	lost := "Secret dev-cakey-etcd is lost: put its newest copy back, or set ifLost to Replace" + interrupts + seeRunbook
	for name, goesOn := range map[string]func(t *testing.T, w *internalWorld, o *lodiav1alpha1.CredentialRotation, copied *corev1.Secret){
		"under-way": func(t *testing.T, _ *internalWorld, o *lodiav1alpha1.CredentialRotation, _ *corev1.Secret) {
			t.Helper()
			saysReplace(t, o)
		},
		"refused": func(t *testing.T, w *internalWorld, o *lodiav1alpha1.CredentialRotation, _ *corev1.Secret) {
			t.Helper()
			saysReplace(t, o)
			w.r.Client = failingApply{Client: controller, secret: "dev-cakey-etcd"}
			reconcileFails(t, w.r, w.cp)
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != certificatesSay {
				t.Errorf("while the write is refused the object under way says %q, want %q", message, certificatesSay)
			}
			w.r.Client = controller
		},
		"waiting": func(t *testing.T, w *internalWorld, _ *lodiav1alpha1.CredentialRotation, _ *corev1.Secret) {
			t.Helper()
			newRotation(t, w.cp, "next", 0, ofInternalCAs, replacing)
		},
		"copy": func(t *testing.T, w *internalWorld, _ *lodiav1alpha1.CredentialRotation, copied *corev1.Secret) {
			t.Helper()
			putBack(t, w.cp, copied)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, "internal-middle-"+name, 3)
			before := secretsOf(t, w.cp)
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
			w.pass(1)
			w.pass(2)
			copied := secretOf(t, w.cp, "dev-cakey-etcd")
			deleteSecrets(t, w.cp, "dev-cakey-etcd")
			for p := 3; p < 6; p++ {
				w.pass(p)
				if secretsOf(t, w.cp)["dev-cakey-etcd"] != nil {
					t.Fatal("the lost etcd CA is replaced for an object without ifLost")
				}
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != lost {
				t.Errorf("the object under way says %q, want %q", message, lost)
			}
			goesOn(t, w, o, copied)
			w.completes(o, nil)
			if name != "waiting" {
				w.ends(o, before)
			}
			w.expectRefused()
		})
	}
}

func TestOnlyAnObjectThatWaitsOrIsUnderWayGivesTheWordForAnInternalCALostInTheMiddle(t *testing.T) {
	lost := "Secret dev-cakey-etcd is lost: put its newest copy back, or set ifLost to Replace" + interrupts + seeRunbook
	for name, c := range map[string]struct {
		before, after func(t *testing.T, w *internalWorld)
	}{
		"over": {
			before: func(t *testing.T, w *internalWorld) {
				t.Helper()
				earlier := newRotation(t, w.cp, "earlier", 0, ofInternalCAs, replacing)
				w.completes(earlier, nil)
				expectRotation(t, earlier, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			},
			after: func(*testing.T, *internalWorld) {},
		},
		"unchecked": {
			before: func(*testing.T, *internalWorld) {},
			after: func(t *testing.T, w *internalWorld) {
				t.Helper()
				unchecked := newRotation(t, w.cp, "unchecked", 0, ofInternalCAs, replacing)
				w.r.Reader = withoutPolicy{Reader: apiReader}
				w.pass(3)
				expectRotation(t, unchecked, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, "internal-word-"+name, 3)
			c.before(t, w)
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
			w.pass(1)
			w.pass(2)
			deleteSecrets(t, w.cp, "dev-cakey-etcd")
			c.after(t, w)
			for p := 4; p < 7; p++ {
				w.pass(p)
				if secretsOf(t, w.cp)["dev-cakey-etcd"] != nil {
					t.Fatal("the lost etcd CA is replaced at the word of an object that neither waits nor is under way")
				}
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != lost {
				t.Errorf("the object under way says %q, want %q", message, lost)
			}
		})
	}
}

func TestALostInternalCAIsReplacedAtTheWordWhileTheOtherIsInARotationThatNoObjectDrives(t *testing.T) {
	w := newInternalWorld(t, "internal-lost-busy", 3)
	w.held = membersHeld
	first := newRotation(t, w.cp, "first", 0, ofInternalCAs)
	w.pass(1)
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	deleteSecrets(t, w.cp, "dev-cakey-front-proxy")
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs, replacing)
	w.pass(2)
	if len(secretOf(t, w.cp, "dev-cakey-etcd").Data["replaced.crt"]) == 0 {
		t.Fatal("the rotation of the etcd CA is over, so nothing holds the lost one up")
	}
	if secretsOf(t, w.cp)["dev-cakey-front-proxy"] == nil {
		t.Errorf("the lost front-proxy CA waits for the rotation of the etcd CA though an object says Replace: %+v", freshRotation(t, o).Status.Conditions)
	}
}
