// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestARotationEndsOnlyByTheReportOfTheBundleWithoutTheOldCA(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	now := stamp.Add(time.Hour)
	newCA := func(name string) *certs.Certificate {
		t.Helper()
		ca, err := certs.NewCA(name, stamp, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return ca
	}
	client, requests := newCA("client-ca@2"), newCA("kubeconfig-requests-ca@2")
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "rotate", UID: "rotate-uid"}}
	content := map[string]map[string][]byte{}
	for name, ca := range map[string]*certs.Certificate{"dev-cakey-client": client, "dev-cakey-kubeconfig-requests": requests} {
		recorded, err := record{authority: authority{own: ca}, uids: []types.UID{o.UID}, grace: new(int64), since: stamp}.content()
		if err != nil {
			t.Fatal(err)
		}
		content[name] = recorded
	}
	for _, rot := range []struct {
		credential lodiav1alpha1.RotationCredential
		old        *certs.Certificate
		waits      func(*tenant) rotationStatus
	}{
		{lodiav1alpha1.RotationCredentialClientCA, newCA("client-ca@1"), func(tn *tenant) rotationStatus { return (&Part{}).clientStands(tn).waits() }},
		{lodiav1alpha1.RotationCredentialKubeconfigRequestCA, newCA("kubeconfig-requests-ca@1"), func(tn *tenant) rotationStatus { return (&Part{}).requestStands(tn).waits() }},
	} {
		for _, c := range []struct {
			name     string
			addons   *lodiav1alpha1.AddonsStatus
			keepsOld bool
			reason   string
		}{
			{"without a report", nil, false, lodiav1alpha1.ReasonCompleting},
			{"without a stamp in the report", &lodiav1alpha1.AddonsStatus{Rendered: lodiav1alpha1.Rendered{Version: "v1.38.0"}}, false, lodiav1alpha1.ReasonCompleting},
			{"with the report of an earlier stamp", trustLostAt(stamp.Add(-time.Second)), false, lodiav1alpha1.ReasonCompleting},
			{"with the report of a later stamp, which is another bundle's", trustLostAt(stamp.Add(time.Second)), false, lodiav1alpha1.ReasonCompleted},
			{"with the report and the old CA in the bundle", trustLostAt(stamp), true, lodiav1alpha1.ReasonCompleting},
			{"with the report", trustLostAt(stamp), false, lodiav1alpha1.ReasonCompleted},
		} {
			t.Run(string(rot.credential)+" "+c.name, func(t *testing.T) {
				trusted := []*x509.Certificate{client.Cert, requests.Cert}
				if c.keepsOld {
					trusted = append(trusted, rot.old.Cert)
				}
				pem, err := certs.Bundle(trusted...)
				if err != nil {
					t.Fatal(err)
				}
				cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev"}}
				cp.Status.Addons = c.addons
				tn := newTenant(cp, now)
				tn.existing["dev-client-ca"] = &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca", Annotations: map[string]string{lodiav1alpha1.RestartTimeAnnotation: stamp.Format(time.RFC3339)}},
					Data:       map[string][]byte{lodiav1alpha1.CACertKey: pem},
				}
				for name, data := range content {
					tn.existing[name] = &corev1.Secret{Data: data}
				}
				status := rot.waits(tn)
				if status.ready.Reason != c.reason {
					t.Errorf("the rotation reads %s: %s, want %s", status.ready.Reason, status.ready.Message, c.reason)
				}
				if done := c.reason == lodiav1alpha1.ReasonCompleted; (status.completion != nil) != done || done && !status.completion.Time.Equal(now) {
					t.Errorf("completionTime is %v at %s", status.completion, now)
				}
				if waits := c.reason == lodiav1alpha1.ReasonCompleting && !c.keepsOld; strings.HasSuffix(status.ready.Message, "; the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more; if that takes long, the conditions of ControlPlane dev say why") != waits {
					t.Errorf("the rotation says %q, want what it waits for: %t", status.ready.Message, waits)
				}
			})
		}
	}
}

func TestAnObjectThatHasWaitedSaysThatItsOwnRotationCannotBeWritten(t *testing.T) {
	turn := waiting(lodiav1alpha1.ReasonRotationInProgress, "")
	turn.Type = lodiav1alpha1.ConditionReady
	o := &lodiav1alpha1.CredentialRotation{Status: lodiav1alpha1.CredentialRotationStatus{Conditions: []metav1.Condition{turn}}}
	r, tn := &Part{}, newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev"}}, time.Now())
	tn.seen.NoEtcdYet, tn.writeErr = true, errors.New("exceeded quota")
	for name, s := range map[string]standing{
		"client CA":          r.clientStands(tn),
		"cluster CA":         r.clusterStands(tn),
		"internal CAs":       r.internalStands(tn, r.internalStates(tn)),
		"ServiceAccount key": r.keyStands(tn),
	} {
		if reason, message := s.stalled(o); reason != lodiav1alpha1.ReasonWaitingForCertificates {
			t.Errorf("%s: with its write refused the object says %q: %s, want %s", name, reason, message, lodiav1alpha1.ReasonWaitingForCertificates)
		}
	}
}

func trustLostAt(stamp time.Time) *lodiav1alpha1.AddonsStatus {
	return &lodiav1alpha1.AddonsStatus{TrustTime: &metav1.Time{Time: stamp}}
}

func partOver(t *testing.T, objects ...client.Object) *Part {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&lodiav1alpha1.CredentialRotation{}).Build()
	return &Part{Client: c, Clock: clock.RealClock{}, Events: events.NewFakeRecorder(len(objects))}
}

func TestEachObjectOfAControlPlaneThatIsGoneIsToldOnceUnlessItIsCompleted(t *testing.T) {
	key := client.ObjectKey{Namespace: "team-b", Name: "dev"}
	var objects []client.Object
	for _, reason := range []string{"", lodiav1alpha1.ReasonRotationInProgress, lodiav1alpha1.ReasonPrepared, lodiav1alpha1.ReasonControlPlaneNotFound, lodiav1alpha1.ReasonCompleted} {
		o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: "says-" + strings.ToLower(reason), UID: types.UID("gone-" + reason)}}
		o.Spec.ControlPlaneRef.Name = key.Name
		if reason != "" {
			c := waiting(reason, "")
			if c.Type = lodiav1alpha1.ConditionReady; reason == lodiav1alpha1.ReasonCompleted {
				c.Status = metav1.ConditionTrue
			}
			o.Status.Conditions = []metav1.Condition{c}
		}
		objects = append(objects, o)
	}
	r := partOver(t, objects...)
	untold := func() []lodiav1alpha1.CredentialRotation {
		t.Helper()
		left, err := r.Untold(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		return left
	}
	left := untold()
	if len(left) != 3 {
		t.Errorf("%d objects have not been told, want 3: %+v", len(left), left)
	}
	if err := r.Tell(t.Context(), key, left); err != nil {
		t.Fatal(err)
	}
	if left := untold(); len(left) != 0 {
		t.Errorf("%d objects have still not been told: %+v", len(left), left)
	}
}

func TestTheLineOfARotationsConditionNamesTheRotation(t *testing.T) {
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "rotate", UID: "rotation-uid"}}
	r := partOver(t, o)
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(o), o); err != nil {
		t.Fatal(err)
	}
	var lines []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	if err := r.applyRotation(ctx, o, rotationStatus{ready: waiting(lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane dev in this namespace")}); err != nil {
		t.Fatal(err)
	}
	if want := []string{`"level"=0 "msg"="condition changed" "credentialRotation"={"name"="rotate" "namespace"="team-a"} "type"="Ready" "status"="False" "reason"="ControlPlaneNotFound" "message"="no ControlPlane dev in this namespace"`}; !slices.Equal(lines, want) {
		t.Errorf("the write logged %q, want %q", lines, want)
	}
}
