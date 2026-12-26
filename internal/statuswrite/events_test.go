// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/statuswrite"
)

type recorded struct {
	regarding                       runtime.Object
	eventType, reason, action, note string
}

type recorder struct {
	events []recorded
}

func (r *recorder) Eventf(regarding, _ runtime.Object, eventType, reason, action, note string, args ...any) {
	r.events = append(r.events, recorded{regarding, eventType, reason, action, fmt.Sprintf(note, args...)})
}

func recording() (statuswrite.Writer, *recorder) {
	r := &recorder{}
	w := writer()
	w.Events = r
	return w, r
}

func broadcasting(t *testing.T) statuswrite.Writer {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	broadcaster := events.NewBroadcaster(&events.EventSinkImpl{Interface: clientset.EventsV1()})
	if err := broadcaster.StartRecordingToSinkWithContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broadcaster.Shutdown)
	w := writer()
	w.Events = broadcaster.NewRecorder(k8s.Scheme(), "lodia.io/test")
	return w
}

func reported(conditionType string, status metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: status, Reason: reason, Message: reason + " as the writer saw it", ObservedGeneration: 1, LastTransitionTime: earlier}
}

func regarding(kind string, obj metav1.Object) *corev1.ObjectReference {
	return &corev1.ObjectReference{APIVersion: "lodia.io/v1alpha1", Kind: kind, Namespace: obj.GetNamespace(), Name: obj.GetName(), UID: obj.GetUID()}
}

func TestOneTransitionIsOneEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	for range 2 {
		write(t, w, stored(t, cp), unavailable)
	}
	want := []recorded{{regarding("ControlPlane", cp), corev1.EventTypeNormal, lodiav1alpha1.ReasonUnavailable, lodiav1alpha1.ConditionReady, unavailable.Message}}
	if !reflect.DeepEqual(r.events, want) {
		t.Errorf("recorded %+v, want %+v", r.events, want)
	}
}

func TestAnEventHasItsLineInTheLogAndAWriteWithoutOneHasNone(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	var lines []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	another := unavailable
	another.Message = "another replica is not ready"
	for _, c := range []metav1.Condition{statuswrite.FirstPass(cp, lodiav1alpha1.ConditionDatastoreReady), unavailable, another, another} {
		if _, err := statuswrite.Write(ctx, w, stored(t, cp), set(c)); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{fmt.Sprintf(`"level"=0 "msg"="condition changed" "type"="Ready" "status"="False" "reason"="Unavailable" "message"=%q`, unavailable.Message)}
	if len(r.events) != 1 || !slices.Equal(lines, want) {
		t.Errorf("four writes with one transition recorded %+v and logged %q, want one event and %q", r.events, lines, want)
	}
}

func TestAReasonChangeAtOneStatusIsOneEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	for _, reason := range []string{lodiav1alpha1.ReasonUnavailable, lodiav1alpha1.ReasonControllerManagerNotLeading} {
		write(t, w, stored(t, cp), reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, reason))
	}
	if len(r.events) != 2 || r.events[1].reason != lodiav1alpha1.ReasonControllerManagerNotLeading {
		t.Errorf("recorded %+v, want Unavailable, then ControllerManagerNotLeading", r.events)
	}
}

func TestAStatusChangeAtOneReasonIsOneEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	write(t, writer(), cp, reported(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused))
	w, r := recording()
	write(t, w, stored(t, cp), reported(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused))
	if len(r.events) != 1 || r.events[0].eventType != corev1.EventTypeWarning || r.events[0].reason != lodiav1alpha1.ReasonRefused {
		t.Errorf("recorded %+v, want one Warning Refused", r.events)
	}
}

func TestAMessageChangeIsNoEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	write(t, w, cp, unavailable)
	unavailable.Message = "another replica is not ready"
	write(t, w, stored(t, cp), unavailable)
	if c := meta.FindStatusCondition(stored(t, cp).Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Message != unavailable.Message {
		t.Fatalf("Ready is %+v, want the new message written", c)
	}
	if len(r.events) != 1 {
		t.Errorf("recorded %+v, want the first transition alone", r.events)
	}
}

func TestAWriteTheServerRefusesIsNoEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	_, err := statuswrite.Write(t.Context(), w, cp, set(reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, "Not A Reason")))
	if !apierrors.IsInvalid(err) {
		t.Fatalf("error %v, want the API server's refusal", err)
	}
	if len(r.events) != 0 {
		t.Errorf("recorded %+v", r.events)
	}
}

func TestTheFirstPassIsNoEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	write(t, w, cp, statuswrite.FirstPass(cp, lodiav1alpha1.ConditionReady))
	if c := meta.FindStatusCondition(stored(t, cp).Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Reason != lodiav1alpha1.ReasonReconciling {
		t.Fatalf("Ready is %+v, want the first pass written", c)
	}
	if len(r.events) != 0 {
		t.Errorf("recorded %+v", r.events)
	}
}

func TestReadysReconcilingOverAnotherReasonIsAnEvent(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	write(t, writer(), cp, reported(lodiav1alpha1.ConditionReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonLatestGenerationNotObserved))
	w, r := recording()
	reconciling := reported(lodiav1alpha1.ConditionReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling)
	reconciling.Message = "RoutesReady: the first pass has not finished"
	write(t, w, stored(t, cp), reconciling)
	if len(r.events) != 1 || r.events[0].eventType != corev1.EventTypeNormal || r.events[0].reason != lodiav1alpha1.ReasonReconciling {
		t.Errorf("recorded %+v, want one Normal Reconciling", r.events)
	}
}

func TestTheNoteIsTheMessageCutBeforeTheRuneAcrossItsLimit(t *testing.T) {
	ns := namespace(t)
	cp := controlPlane(t, ns)
	prefix := "100% of %s replicas: "
	message := prefix + strings.Repeat("a", 1020-len(prefix)) + "€" + strings.Repeat("b", 32768-1023)
	if len(message) != 32768 || strings.Index(message, "€") != 1020 {
		t.Fatalf("the message is %d bytes with € at %d", len(message), strings.Index(message, "€"))
	}
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	unavailable.Message = message
	write(t, broadcasting(t), cp, unavailable)
	if c := meta.FindStatusCondition(stored(t, cp).Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Message != message {
		t.Fatal("Ready does not hold the whole message")
	}
	got := eventually(t, ns, func(list []eventsv1.Event) error {
		if len(list) != 1 {
			return fmt.Errorf("%d events", len(list))
		}
		return nil
	})
	if want := message[:1020] + "…"; got[0].Note != want {
		t.Errorf("the note is %d bytes ending %q, want %d ending %q", len(got[0].Note), got[0].Note[max(0, len(got[0].Note)-8):], len(want), want[len(want)-8:])
	}
}

func TestAnASCIINoteIsCutAtItsLimit(t *testing.T) {
	ns := namespace(t)
	cp := controlPlane(t, ns)
	message := strings.Repeat("a", 1025)
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	unavailable.Message = message
	write(t, broadcasting(t), cp, unavailable)
	got := eventually(t, ns, func(list []eventsv1.Event) error {
		if len(list) != 1 {
			return fmt.Errorf("%d events", len(list))
		}
		return nil
	})
	if want := message[:1021] + "…"; got[0].Note != want {
		t.Errorf("the note is %d bytes ending %q, want %d ending %q", len(got[0].Note), got[0].Note[max(0, len(got[0].Note)-8):], len(want), want[len(want)-8:])
	}
}

func TestAConditionThatFlapsTwiceIsOneEventWithASeries(t *testing.T) {
	ns := namespace(t)
	cp := controlPlane(t, ns)
	w := broadcasting(t)
	ready := reported(lodiav1alpha1.ConditionReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	for _, c := range []metav1.Condition{ready, unavailable, ready, unavailable} {
		write(t, w, stored(t, cp), c)
	}
	eventually(t, ns, func(list []eventsv1.Event) error {
		var flaps []eventsv1.Event
		for _, e := range list {
			if e.Reason == lodiav1alpha1.ReasonUnavailable {
				flaps = append(flaps, e)
			}
		}
		if len(flaps) != 1 || flaps[0].Series == nil || flaps[0].Series.Count != 2 || flaps[0].Type != corev1.EventTypeWarning {
			return fmt.Errorf("the Unavailable events are %+v, want one Warning with a series of 2", flaps)
		}
		if ref := flaps[0].Regarding; ref.ResourceVersion != "" || ref.UID != cp.UID || ref.Kind != "ControlPlane" {
			return fmt.Errorf("the event regards %+v", ref)
		}
		return nil
	})
}

func TestAWriteThatConflictsIsNoEvent(t *testing.T) {
	backup := newBackup(t, namespace(t))
	w, r := recording()
	report := func(c metav1.Condition) error {
		_, err := statuswrite.Write(t.Context(), w, backup, func(next *lodiav1alpha1.Backup) { meta.SetStatusCondition(&next.Status.Conditions, c) })
		return err
	}
	sealLost := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost)
	if err := report(sealLost); err != nil {
		t.Fatal(err)
	}
	if err := report(reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)); !apierrors.IsConflict(err) {
		t.Fatalf("error %v, want a conflict", err)
	}
	want := []recorded{{regarding("Backup", backup), corev1.EventTypeWarning, lodiav1alpha1.ReasonSealLost, lodiav1alpha1.ConditionReady, sealLost.Message}}
	if !reflect.DeepEqual(r.events, want) {
		t.Errorf("recorded %+v, want %+v", r.events, want)
	}
}

func TestAKubeconfigRequestsFailureIsAWarning(t *testing.T) {
	kr := &lodiav1alpha1.KubeconfigRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "alice", Namespace: namespace(t)},
		Spec: lodiav1alpha1.KubeconfigRequestSpec{
			ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"},
			Username:        "alice",
			Request:         []byte("-----BEGIN CERTIFICATE REQUEST-----\nA\n-----END CERTIFICATE REQUEST-----\n"),
		},
	}
	if err := k8s.Create(t.Context(), kr); err != nil {
		t.Fatal(err)
	}
	w, r := recording()
	invalid := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRequestInvalid)
	if _, err := statuswrite.Write(t.Context(), w, kr, func(next *lodiav1alpha1.KubeconfigRequest) {
		meta.SetStatusCondition(&next.Status.Conditions, invalid)
	}); err != nil {
		t.Fatal(err)
	}
	want := []recorded{{regarding("KubeconfigRequest", kr), corev1.EventTypeWarning, lodiav1alpha1.ReasonRequestInvalid, lodiav1alpha1.ConditionReady, invalid.Message}}
	if !reflect.DeepEqual(r.events, want) {
		t.Errorf("recorded %+v, want %+v", r.events, want)
	}
}

func TestAPassPastItsDeadlineRecordsAndACancelledOneDoesNot(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := statuswrite.Write(expired, w, cp, set(reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable))); err != nil {
		t.Fatal(err)
	}
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := statuswrite.Write(cancelled, w, stored(t, cp), set(reported(lodiav1alpha1.ConditionReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady))); !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want the cancellation", err)
	}
	if len(r.events) != 1 || r.events[0].reason != lodiav1alpha1.ReasonUnavailable {
		t.Errorf("recorded %+v, want the expired pass's Unavailable alone", r.events)
	}
}

func TestTheTypeFollowsTheReasonAndWhatItReplaces(t *testing.T) {
	c := reported
	for _, tc := range []struct {
		name     string
		replaced *metav1.Condition
		written  metav1.Condition
		want     string
	}{
		{"APIServerReady Unavailable over none", nil, c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"APIServerReady Unavailable over Reconciling", new(c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling)), c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"APIServerReady Unavailable over WaitingForDatastore", new(c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore)), c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"Ready Unavailable over Restoring on a restore", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"Ready ControllerManagerNotLeading over Unavailable", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading), corev1.EventTypeNormal},
		{"Ready Unavailable over LatestGenerationNotObserved", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonLatestGenerationNotObserved)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"RoutesReady HostnameConflict on a held restore's first pass", new(c(lodiav1alpha1.ConditionRoutesReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling)), c(lodiav1alpha1.ConditionRoutesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict), corev1.EventTypeNormal},
		{"ControllersLeading ControllerManagerNotLeading over AwaitingRelease at a release", new(c(lodiav1alpha1.ConditionControllersLeading, metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease)), c(lodiav1alpha1.ConditionControllersLeading, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading), corev1.EventTypeNormal},
		{"ControllersLeading ControllerManagerNotLeading over SourceExists at a release", new(c(lodiav1alpha1.ConditionControllersLeading, metav1.ConditionFalse, lodiav1alpha1.ReasonSourceExists)), c(lodiav1alpha1.ConditionControllersLeading, metav1.ConditionFalse, lodiav1alpha1.ReasonControllerManagerNotLeading), corev1.EventTypeNormal},
		{"Ready Unavailable over RolloutPending", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"Ready Unavailable over Deleting", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"Ready ExternalProbeFailed over a first apply's Applying", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonApplying)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed), corev1.EventTypeNormal},
		{"Ready ExternalProbeFailed over a first bind's Binding", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed), corev1.EventTypeNormal},
		{"Ready Unavailable over Issuing", new(c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonIssuing)), c(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeNormal},
		{"DatastoreReady QuorumLost over Provisioning", new(c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning)), c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost), corev1.EventTypeNormal},
		{"Progressing Idle over RollingOut", new(c(lodiav1alpha1.ConditionProgressing, metav1.ConditionTrue, lodiav1alpha1.ReasonRollingOut)), c(lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonIdle), corev1.EventTypeNormal},
		{"BackupReady NoBackupStore over BackupSucceeded", new(c(lodiav1alpha1.ConditionBackupReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded)), c(lodiav1alpha1.ConditionBackupReady, metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore), corev1.EventTypeNormal},
		{"APIServerReady Unavailable over Ready, as at a restore's release", new(c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)), c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeWarning},
		{"APIServerReady Unavailable over True ProgressDeadlineExceeded", new(c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonProgressDeadlineExceeded)), c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable), corev1.EventTypeWarning},
		{"APIServerReady True ProgressDeadlineExceeded over Ready", new(c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)), c(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionTrue, lodiav1alpha1.ReasonProgressDeadlineExceeded), corev1.EventTypeWarning},
		{"ControllerManagerHeld HoldBlocked over NotHeld", new(c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld)), c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionFalse, lodiav1alpha1.ReasonHoldBlocked), corev1.EventTypeWarning},
		{"ControllerManagerHeld HoldBlocked over NodesSilent", new(c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionTrue, lodiav1alpha1.ReasonNodesSilent)), c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionFalse, lodiav1alpha1.ReasonHoldBlocked), corev1.EventTypeWarning},
		{"ControllerManagerHeld NodesSilent over NotHeld", new(c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld)), c(lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionTrue, lodiav1alpha1.ReasonNodesSilent), corev1.EventTypeWarning},
		{"DatastoreReady QuorumLost over True with a refusal reason", new(c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound)), c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost), corev1.EventTypeWarning},
		{"DatastoreReady RestoreFailed over Restoring", new(c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring)), c(lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed), corev1.EventTypeWarning},
		{"Progressing MaintenanceFailed over none", nil, c(lodiav1alpha1.ConditionProgressing, metav1.ConditionFalse, lodiav1alpha1.ReasonMaintenanceFailed), corev1.EventTypeWarning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := controlPlane(t, namespace(t))
			if tc.replaced != nil {
				write(t, writer(), cp, *tc.replaced)
			}
			w, r := recording()
			write(t, w, stored(t, cp), tc.written)
			if len(r.events) != 1 || r.events[0].eventType != tc.want || r.events[0].reason != tc.written.Reason || r.events[0].action != tc.written.Type {
				t.Errorf("recorded %+v, want one %s %s of %s", r.events, tc.want, tc.written.Reason, tc.written.Type)
			}
		})
	}
}

func eventually(t *testing.T, ns string, check func([]eventsv1.Event) error) []eventsv1.Event {
	t.Helper()
	var list eventsv1.EventList
	var last error
	if err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := k8s.List(ctx, &list, client.InNamespace(ns)); err != nil {
			return false, err
		}
		last = check(list.Items)
		return last == nil, nil
	}); err != nil {
		t.Fatalf("%v: %v", err, last)
	}
	return list.Items
}

func TestANoteOfExactlyItsLimitIsTheWholeMessage(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	w, r := recording()
	unavailable := reported(lodiav1alpha1.ConditionReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	unavailable.Message = strings.Repeat("a", 1024)
	write(t, w, cp, unavailable)
	if len(r.events) != 1 || r.events[0].note != unavailable.Message {
		t.Errorf("recorded %d events, want one whose note is the whole 1024-byte message", len(r.events))
	}
}
