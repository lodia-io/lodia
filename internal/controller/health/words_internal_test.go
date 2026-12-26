// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/tenantclient"
)

type wordField struct {
	name  string
	words []string
	read  func(token string) (string, error)
}

var wordFields = []wordField{
	{"a condition's type", []string{string(corev1.NodeReady)}, func(token string) (string, error) {
		c, err := nodeConditionOf([]byte(`{"type":` + token + `,"status":"True"}`))
		return string(c.Type) + string(c.Status), err
	}},
	{"a Ready condition's status", []string{string(corev1.ConditionTrue), string(corev1.ConditionFalse), string(corev1.ConditionUnknown)}, func(token string) (string, error) {
		c, err := nodeConditionOf([]byte(`{"type":"Ready","status":` + token + `}`))
		return string(c.Status), err
	}},
	{"a Status's status", []string{metav1.StatusFailure}, func(token string) (string, error) {
		s, err := tenantclient.StatusFrom([]byte(`{"status":` + token + `}`))
		return s.Status, err
	}},
	{"a Service's type", []string{string(corev1.ServiceTypeLoadBalancer)}, func(token string) (string, error) {
		s, err := serviceOf([]byte(`{"metadata":{"name":"s"},"spec":{"type":` + token + `}}`))
		return string(s.Spec.Type), err
	}},
	{"a PersistentVolume's reclaim policy", []string{string(corev1.PersistentVolumeReclaimDelete)}, func(token string) (string, error) {
		v, err := persistentVolumeOf([]byte(`{"metadata":{"name":"v"},"spec":{"persistentVolumeReclaimPolicy":` + token + `}}`))
		return string(v.Spec.PersistentVolumeReclaimPolicy), err
	}},
	{"a PersistentVolumeClaim's phase", []string{string(corev1.ClaimPending)}, func(token string) (string, error) {
		c, err := persistentVolumeClaimOf([]byte(`{"metadata":{"name":"c"},"status":{"phase":` + token + `}}`))
		return string(c.Status.Phase), err
	}},
	{"a webhook's failure policy", []string{string(admissionregistrationv1.Fail)}, func(token string) (string, error) {
		w, err := webhookOf([]byte(`{"failurePolicy":` + token + `}`))
		if w.FailurePolicy == nil {
			return "<nil>", err
		}
		return string(*w.FailurePolicy), err
	}},
}

func escapedFully(word string) string {
	var out strings.Builder
	for _, r := range word {
		out.WriteString(`\u` + fmt.Sprintf("%04x", r))
	}
	return out.String()
}

func TestEveryWordAWordFieldIsComparedWithIsReadAsItselfWithEveryCharacterEscapedAndMaxWordRawIsTheLongest(t *testing.T) {
	longest := 0
	for _, c := range wordFields {
		for _, word := range c.words {
			raw := escapedFully(word)
			longest = max(longest, len(raw))
			t.Run(c.name+", "+word, func(t *testing.T) {
				want := word
				if c.name == "a condition's type" {
					want += "True"
				}
				if got, err := c.read(`"` + raw + `"`); err != nil || got != want {
					t.Errorf("read %d raw bytes of %q as %q, error %v, want %q", len(raw), word, got, err, want)
				}
				if got, err := c.read(`"` + raw + `a"`); err != nil || got == want {
					t.Errorf("read %q followed by a letter as %q, error %v, want none of the words", word, got, err)
				}
			})
		}
	}
	if longest != tenantclient.MaxWordRaw {
		t.Errorf("the longest word a field read with jsonscan.Word is compared with is %d bytes with every character escaped, and tenantclient.MaxWordRaw is %d", longest, tenantclient.MaxWordRaw)
	}
	for _, c := range wordFields {
		t.Run(c.name+", one byte past the bound", func(t *testing.T) {
			if got, err := c.read(quotedOf(tenantclient.MaxWordRaw + 1)); err != nil || (got != "" && got != "<nil>") {
				t.Errorf("read %d bytes as %q, error %v, want none of the words", tenantclient.MaxWordRaw+1, got, err)
			}
		})
	}
}

func TestALeaseThatNobodyRenewsSaysWhoHoldsItAndSinceWhen(t *testing.T) {
	seen := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name    string
		holder  *string
		renewed *metav1.MicroTime
		want    string
	}{
		{"held", new("scheduler-0"), new(metav1.NewMicroTime(seen)), " of scheduler-0 was last renewed 2026-12-26T12:00:00Z"},
		{"held and never renewed", new("scheduler-0"), nil, " of scheduler-0 was never renewed"},
		{"released", new(""), new(metav1.NewMicroTime(seen)), " has no holder and was last renewed 2026-12-26T12:00:00Z"},
		{"neither held nor renewed", nil, nil, " has no holder and was never renewed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, lease := &Reconciler{}, &leaderLease{}
			lease.Metadata.ResourceVersion, lease.Spec.HolderIdentity, lease.Spec.RenewTime = "1", c.holder, c.renewed
			key := types.NamespacedName{Namespace: "team-a", Name: "dev"}
			if got := r.stale(key, contract.SchedulerLease, lease, seen); got != "" {
				t.Fatalf("a Lease first seen now is told as %q", got)
			}
			if got, want := r.stale(key, contract.SchedulerLease, lease, seen.Add(time.Hour)), "Lease kube-system/kube-scheduler"+c.want; got != want {
				t.Errorf("an hour later the Lease is told as %q, want %q", got, want)
			}
		})
	}
}

func TestAStopInsideAPageKeepsTheItemsBeforeItAtMostMaxNodes(t *testing.T) {
	long := strings.Repeat("a", tenantclient.MaxNameRaw+1)
	for _, c := range []struct {
		name     string
		maxNodes int
		body     string
		list     func(*NodesReconciler, *tenant) (int, string, error)
		kept     int
		stop     string
	}{
		{"Leases, two before the stop", 5000, `{"metadata":{},"items":[{"metadata":{"name":"a"}},{"metadata":{"name":"b"}},{"metadata":{"name":"` + long + `"}},{"metadata":{"name":"d"}}]}`,
			func(r *NodesReconciler, t *tenant) (int, string, error) {
				kept, stop, err := r.listLeases(context.Background(), t)
				return len(kept), stop, err
			}, 2, "metadata.name in the Leases of kube-node-lease is longer than 2048 bytes"},
		{"Nodes, one before the stop", 5000, `{"metadata":{},"items":[{"metadata":{"name":"a"}},{"metadata":{"name":"` + long + `"}}]}`,
			func(r *NodesReconciler, t *tenant) (int, string, error) {
				kept, stop, err := r.listNodes(context.Background(), t)
				return len(kept), stop, err
			}, 1, "metadata.name in the Nodes is longer than 2048 bytes"},
		{"Nodes, none before the stop", 5000, `{"metadata":{},"items":[{"metadata":{"name":"` + long + `"}}]}`,
			func(r *NodesReconciler, t *tenant) (int, string, error) {
				kept, stop, err := r.listNodes(context.Background(), t)
				return len(kept), stop, err
			}, 0, "metadata.name in the Nodes is longer than 2048 bytes"},
		{"Nodes, three before the stop and maxNodes 2", 2, `{"metadata":{},"items":[{"metadata":{"name":"a"}},{"metadata":{"name":"b"}},{"metadata":{"name":"c"}},{"metadata":{"name":"` + long + `"}}]}`,
			func(r *NodesReconciler, t *tenant) (int, string, error) {
				kept, stop, err := r.listNodes(context.Background(), t)
				return len(kept), stop, err
			}, 2, "metadata.name in the Nodes is longer than 2048 bytes"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, tenant := servingEveryPath(t, amplifier{status: http.StatusOK, body: []byte(c.body)})
			r.MaxNodes = c.maxNodes
			if kept, stop, err := c.list(r, tenant); kept != c.kept || stop != c.stop || err != nil {
				t.Errorf("kept %d, stopped %q, error %v, want %d and %q", kept, stop, err, c.kept, c.stop)
			}
		})
	}
}

var comparedReasons = []metav1.StatusReason{
	metav1.StatusReasonUnauthorized,
	metav1.StatusReasonForbidden,
	metav1.StatusReasonNotFound,
	metav1.StatusReasonAlreadyExists,
	metav1.StatusReasonConflict,
	metav1.StatusReasonGone,
	metav1.StatusReasonInvalid,
	metav1.StatusReasonServerTimeout,
	metav1.StatusReasonStoreReadError,
	metav1.StatusReasonTimeout,
	metav1.StatusReasonTooManyRequests,
	metav1.StatusReasonBadRequest,
	metav1.StatusReasonMethodNotAllowed,
	metav1.StatusReasonNotAcceptable,
	metav1.StatusReasonRequestEntityTooLarge,
	metav1.StatusReasonUnsupportedMediaType,
	metav1.StatusReasonInternalError,
	metav1.StatusReasonExpired,
	metav1.StatusReasonServiceUnavailable,
}

func statusWith(reason, cause string, code int) []byte {
	causes := ""
	if cause != "" {
		causes = `,"details":{"causes":[{"reason":"` + cause + `"}]}`
	}
	return []byte(`{"kind":"Status","status":"Failure","reason":"` + reason + `","message":"m","code":` + strconv.Itoa(code) + causes + `}`)
}

func asTheTypedClientReadsIt(t *testing.T, body []byte) error {
	t.Helper()
	var status metav1.Status
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatal(err)
	}
	return &apierrors.StatusError{ErrStatus: status}
}

func TestEveryReasonAnErrorIsComparedWithIsReadAsItselfWithEveryCharacterEscapedAndMaxReasonRawIsTheLongest(t *testing.T) {
	longest := 0
	for _, reason := range comparedReasons {
		raw := escapedFully(string(reason))
		longest = max(longest, len(raw))
		t.Run(string(reason), func(t *testing.T) {
			if reason != metav1.StatusReasonNotFound && apierrors.IsNotFound(&apierrors.StatusError{ErrStatus: metav1.Status{Reason: reason, Code: http.StatusNotFound}}) {
				t.Fatalf("apierrors reads %s with a code of 404 as NotFound, so it is not one of the reasons it compares", reason)
			}
			for _, code := range []int{http.StatusNotFound, http.StatusConflict, http.StatusForbidden} {
				body := statusWith(raw, "", code)
				failure, ok := tenantclient.FailureOf(body)
				if !ok || failure.Reason != reason || failure.Code != int32(code) {
					t.Fatalf("read %d raw bytes of %q with the code %d as %q, %t, want it as itself", len(raw), reason, code, failure.Reason, ok)
				}
				ours, typed := &apierrors.StatusError{ErrStatus: failure}, asTheTypedClientReadsIt(t, body)
				for name, is := range map[string]func(error) bool{"IsNotFound": apierrors.IsNotFound, "IsConflict": apierrors.IsConflict, "Refused": apistatus.Refused} {
					if got, want := is(ours), is(typed); got != want {
						t.Errorf("%s is %t of the reason %q with the code %d, and %t of the typed client's", name, got, reason, code, want)
					}
				}
			}
			if len(raw) < tenantclient.MaxReasonRaw {
				if failure, ok := tenantclient.FailureOf(statusWith(raw+"a", "", http.StatusForbidden)); !ok || failure.Reason == reason {
					t.Errorf("read %q followed by a letter as %q, %t, want another reason", reason, failure.Reason, ok)
				}
			}
		})
	}
	if longest != tenantclient.MaxReasonRaw {
		t.Errorf("the longest reason apierrors compares is %d bytes with every character escaped, and tenantclient.MaxReasonRaw is %d", longest, tenantclient.MaxReasonRaw)
	}
	if _, ok := tenantclient.FailureOf(statusWith(strings.Repeat("a", tenantclient.MaxReasonRaw), "", http.StatusForbidden)); !ok {
		t.Errorf("a reason of %d bytes, the bound, is no Status", tenantclient.MaxReasonRaw)
	}
	if _, ok := tenantclient.FailureOf(statusWith(strings.Repeat("a", tenantclient.MaxReasonRaw+1), "", http.StatusForbidden)); ok {
		t.Errorf("a reason of %d bytes, one past the bound, is a Status", tenantclient.MaxReasonRaw+1)
	}
}

func TestANamespaceBeingDeletedIsTheCauseRefusedLooksForWhateverTheEscapes(t *testing.T) {
	cause := string(corev1.NamespaceTerminatingCause)
	raw := escapedFully(cause)
	if len(raw) > tenantclient.MaxReasonRaw || len(raw) != 6*len(cause) {
		t.Fatalf("NamespaceTerminating is %d bytes with every character escaped, want %d, within tenantclient.MaxReasonRaw, %d", len(raw), 6*len(cause), tenantclient.MaxReasonRaw)
	}
	for _, c := range []struct {
		name, cause string
		refused     bool
		read        bool
	}{
		{"as written", cause, false, true},
		{"fully escaped", raw, false, true},
		{"fully escaped and followed by a letter", raw + "a", true, true},
		{"another cause", string(metav1.CauseTypeFieldValueInvalid), true, true},
		{"a cause one byte past the bound", strings.Repeat("a", tenantclient.MaxReasonRaw+1), true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := statusWith("Forbidden", c.cause, http.StatusForbidden)
			if got := apistatus.Refused(asTheTypedClientReadsIt(t, body)); got != c.refused {
				t.Fatalf("the typed client's Refused is %t, want %t", got, c.refused)
			}
			failure, ok := tenantclient.FailureOf(body)
			if ok != c.read {
				t.Fatalf("a Status with the cause %q is read as a Status: %t, want %t", c.cause, ok, c.read)
			}
			if ok {
				if got := apistatus.Refused(&apierrors.StatusError{ErrStatus: failure}); got != c.refused {
					t.Errorf("Refused is %t of the cause %q read as %v, want %t", got, c.cause, failure.Details, c.refused)
				}
			}
			_, tenant := servingEveryPath(t, amplifier{status: http.StatusForbidden, body: body})
			_, err := tenant.createLease(t.Context(), []byte(`{}`))
			if got := apistatus.Refused(err); got != c.refused {
				t.Errorf("Refused is %t of the answer to a create with the cause %q, want %t", got, c.cause, c.refused)
			}
		})
	}
}
