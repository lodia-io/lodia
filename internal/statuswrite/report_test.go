// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/statuswrite"
)

func conditionAt(status metav1.ConditionStatus, reason, message string, generation int64) *metav1.Condition {
	return &metav1.Condition{Status: status, Reason: reason, Message: message, ObservedGeneration: generation}
}

func found(reason, message string) metav1.Condition {
	return metav1.Condition{Reason: reason, Message: message}
}

func TestAConditionIsMadeOfWhatAPassFoundByOneTable(t *testing.T) {
	const had, now = int64(2), int64(3)
	const (
		serving = metav1.ConditionTrue
		down    = metav1.ConditionFalse
	)
	recorded := conditionAt(serving, "Earlier", "an earlier pass", had)
	serves := conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", 0)
	fails := conditionAt(down, lodiav1alpha1.ReasonUnavailable, "none serves", 0)
	stalls := conditionAt(serving, lodiav1alpha1.ReasonProgressDeadlineExceeded, "a rollout stands still", 0)
	waits := new(found(lodiav1alpha1.ReasonWaitingForCertificates, "the certificates are not issued"))
	refusal := []metav1.Condition{found(lodiav1alpha1.ReasonRefused, "the API server refuses a")}
	both := append([]metav1.Condition{found(lodiav1alpha1.ReasonObjectsControlledElsewhere, "another keeps b")}, refusal...)
	untried, missing := []metav1.Condition{found(lodiav1alpha1.ReasonRefusedBeforeHold, "c cannot be tried")}, []metav1.Condition{found(lodiav1alpha1.ReasonSecretNotFound, "a class is held")}
	noted := []metav1.Condition{found("", "a note alone"), found(lodiav1alpha1.ReasonTooManyIssuers, "too many"), found(lodiav1alpha1.ReasonDiscoveryUnsupported, "no documents")}
	for _, row := range []struct {
		name     string
		recorded *metav1.Condition
		found    statuswrite.Found
		want     *metav1.Condition
	}{
		{"not there, and it waits", recorded, statuswrite.Found{Awaited: waits}, conditionAt(down, lodiav1alpha1.ReasonWaitingForCertificates, "the certificates are not issued", now)},
		{"not there, and it waits while a held pass does", recorded, statuswrite.Found{Awaited: waits, Behind: true}, conditionAt(down, lodiav1alpha1.ReasonWaitingForCertificates, "the certificates are not issued", now)},
		{"not there, and it was refused", recorded, statuswrite.Found{Awaited: waits, Refused: refusal}, conditionAt(down, lodiav1alpha1.ReasonRefused, "the API server refuses a", now)},
		{"not there, and it was refused twice", recorded, statuswrite.Found{Refused: both}, conditionAt(down, lodiav1alpha1.ReasonObjectsControlledElsewhere, "another keeps b; the API server refuses a", now)},
		{"not there, and it failed", recorded, statuswrite.Found{Behind: true}, nil},
		{"not there, failed, and no condition yet", nil, statuswrite.Found{Behind: true}, nil},

		{"it serves, and nothing stops it", recorded, statuswrite.Found{Counted: serves}, conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", now)},
		{"it serves, and it waits", recorded, statuswrite.Found{Counted: serves, Awaited: waits}, conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", had)},
		{"it serves, and it is held or failed", recorded, statuswrite.Found{Counted: serves, Behind: true}, conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", had)},
		{"it serves, held, and no condition yet", nil, statuswrite.Found{Counted: serves, Behind: true}, conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", now)},
		{"it serves, and it was refused", recorded, statuswrite.Found{Counted: serves, Refused: refusal}, conditionAt(serving, lodiav1alpha1.ReasonRefused, "all serve; the API server refuses a", had)},
		{"it serves, and it was refused twice", recorded, statuswrite.Found{Counted: serves, Refused: both}, conditionAt(serving, lodiav1alpha1.ReasonObjectsControlledElsewhere, "all serve; another keeps b; the API server refuses a", had)},
		{"it serves, and it was refused while it waits", recorded, statuswrite.Found{Counted: serves, Awaited: waits, Refused: refusal}, conditionAt(serving, lodiav1alpha1.ReasonRefused, "all serve; the API server refuses a", had)},
		{"it serves by a reason of its own", recorded, statuswrite.Found{Counted: stalls, Notes: noted}, conditionAt(serving, lodiav1alpha1.ReasonProgressDeadlineExceeded, "a rollout stands still; a note alone; too many; no documents", now)},

		{"it does not serve, and nothing stops it", recorded, statuswrite.Found{Counted: fails}, conditionAt(down, lodiav1alpha1.ReasonUnavailable, "none serves", now)},
		{"it does not serve, and it waits", recorded, statuswrite.Found{Counted: fails, Awaited: waits}, conditionAt(down, lodiav1alpha1.ReasonUnavailable, "none serves", had)},
		{"it does not serve, and it was refused", recorded, statuswrite.Found{Counted: fails, Refused: refusal}, conditionAt(down, lodiav1alpha1.ReasonUnavailable, "none serves; the API server refuses a", had)},

		{"what stops nothing gives the reason of what serves", recorded, statuswrite.Found{Counted: serves, Notes: noted}, conditionAt(serving, lodiav1alpha1.ReasonTooManyIssuers, "all serve; a note alone; too many; no documents", now)},
		{"what stops nothing takes no reason from a refusal", recorded, statuswrite.Found{Counted: serves, Refused: refusal, Notes: noted}, conditionAt(serving, lodiav1alpha1.ReasonRefused, "all serve; the API server refuses a; a note alone; too many; no documents", had)},
		{"a refusal that stops nothing leaves the generation taken up", recorded, statuswrite.Found{Counted: serves, Notes: missing}, conditionAt(serving, lodiav1alpha1.ReasonSecretNotFound, "all serve; a class is held", now)},
		{"a refusal that stops nothing goes before one of a lower rank", recorded, statuswrite.Found{Counted: serves, Refused: untried, Notes: missing}, conditionAt(serving, lodiav1alpha1.ReasonSecretNotFound, "all serve; c cannot be tried; a class is held", had)},
		{"a refusal that stops nothing goes after one of a higher rank", recorded, statuswrite.Found{Counted: serves, Refused: refusal, Notes: missing}, conditionAt(serving, lodiav1alpha1.ReasonRefused, "all serve; the API server refuses a; a class is held", had)},
		{"what stops nothing takes no reason from what is down", recorded, statuswrite.Found{Counted: fails, Notes: noted[1:2]}, conditionAt(down, lodiav1alpha1.ReasonUnavailable, "none serves; too many", now)},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := statuswrite.Report(row.recorded, now, row.found)
			if got == nil || row.want == nil {
				if got != row.want {
					t.Errorf("Report = %+v, want %+v", got, row.want)
				}
				return
			}
			if *got != *row.want {
				t.Errorf("Report = %+v, want %+v", *got, *row.want)
			}
		})
	}
	if *serves != *conditionAt(serving, lodiav1alpha1.ReasonReady, "all serve", 0) || refusal[0] != found(lodiav1alpha1.ReasonRefused, "the API server refuses a") {
		t.Errorf("Report changed what it was handed: %+v, %+v", *serves, refusal)
	}
}

func TestARefusalOnRecordStandsUntilItsObjectWasTried(t *testing.T) {
	serves, fails := conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "all serve", 0), conditionAt(metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "none serves", 0)
	foreign, refused := []metav1.Condition{found(lodiav1alpha1.ReasonObjectsControlledElsewhere, "another keeps b")}, []metav1.Condition{found(lodiav1alpha1.ReasonRefused, "the API server refuses c")}
	untried, missing := []metav1.Condition{found(lodiav1alpha1.ReasonRefusedBeforeHold, "d cannot be tried")}, []metav1.Condition{found(lodiav1alpha1.ReasonSecretNotFound, "a class is held")}
	ofObjects, ofSecret := []string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonRefusedBeforeHold}, []string{lodiav1alpha1.ReasonSecretNotFound}
	for _, row := range []struct {
		name     string
		recorded *metav1.Condition
		found    statuswrite.Found
		stands   bool
	}{
		{"Refused over what serves", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, true},
		{"ObjectsControlledElsewhere", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, true},
		{"RefusedBeforeHold", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefusedBeforeHold, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, true},
		{"Refused over what is not there", conditionAt(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Awaited: conditionAt(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "", 0)}, true},
		{"a refusal of a higher rank than the one found", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves, Refused: foreign}, true},
		{"a refusal of the rank of the one found", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves, Refused: refused}, false},
		{"a refusal of a lower rank than the one found", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves, Refused: refused}, false},
		{"SecretNotFound", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, "", 1), statuswrite.Found{Untold: ofSecret, Counted: serves}, true},
		{"SecretNotFound over a refusal of a lower rank", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, "", 1), statuswrite.Found{Untold: ofSecret, Counted: serves, Refused: untried}, true},
		{"SecretNotFound once the Secret was looked for", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, false},
		{"a refusal of a higher rank than the one noted", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves, Notes: missing}, true},
		{"a refusal of a lower rank than the one noted", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefusedBeforeHold, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves, Notes: missing}, false},
		{"every object was tried", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Counted: serves}, false},
		{"the count no longer agrees", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: fails}, false},
		{"it serves again", conditionAt(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, false},
		{"what each pass decides by itself", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, false},
		{"no refusal", conditionAt(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "", 1), statuswrite.Found{Untold: ofObjects, Counted: serves}, false},
		{"no condition", nil, statuswrite.Found{Untold: ofObjects, Counted: serves}, false},
	} {
		if got := statuswrite.Report(row.recorded, 2, row.found); (got == nil) != row.stands {
			t.Errorf("%s: Report = %+v, want the condition on record kept: %t", row.name, got, row.stands)
		}
	}
}
