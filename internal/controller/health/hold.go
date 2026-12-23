// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	// A Lodia that stops renewing the Lease gives it back after that long.
	heldLeaseSeconds int32 = 60

	// What client-go leaves on a Lease that its holder releases
	// (https://github.com/kubernetes/client-go/blob/v0.37.1/tools/leaderelection/leaderelection.go#L341-L347).
	releasedLeaseSeconds int32 = 1

	// maxQuoted bounds what a message quotes of the tenant's text, so that the rest of the message has room.
	maxQuoted = 1024
)

type leaseWrite int

const (
	noWrite leaseWrite = iota
	takeLease
	renewLease
	releaseLease
)

// row is one of the rows that selectRow numbers, by which the tests are named.
type row struct {
	write leaseWrite
	// condition is nil where the pass reports nothing.
	condition *metav1.Condition
	// share is what a message says of the counts.
	share string
	// counts says that silent and counted are set, as status.health reports them.
	silent, counted int
	counts          bool
}

func (r *NodesReconciler) holdOrRelease(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, t *tenant, s *sampling, now time.Time) error {
	lease, readErr := r.readLease(ctx, t, s)
	listed := false
	if readErr == nil && access(cp) {
		items, err := r.list(ctx, t, s, now)
		if err != nil {
			logf.FromContext(ctx).Error(err, "list the node Leases")
		} else {
			s.observe(items, now)
			listed = true
		}
	}
	var chosen row
	var unanswered error
	first := true
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		// A conflict chooses a row again from the Lease as it is now, so that no retry writes over a holder that row 14 does not allow.
		if !first {
			lease, readErr = r.readLease(ctx, t, s)
		}
		first = false
		var err error
		if chosen, err = r.selectRow(ctx, cp, s, lease, readErr, listed, now); err != nil {
			return err
		}
		// A machine can be cordoned and gone since the last list of the Nodes, so a hold begins on a new one, or on the last where that fails.
		if chosen.write == takeLease && !s.listedAt.Equal(now) && r.listNodesAgain(ctx, t, s, now) {
			if chosen, err = r.selectRow(ctx, cp, s, lease, readErr, listed, now); err != nil {
				return err
			}
		}
		written, err := r.writeLease(ctx, t, s, lease, chosen.write, now)
		switch {
		case err == nil:
			lease = written
			return nil
		case apistatus.Refused(err):
			logf.FromContext(ctx).Error(err, "the API server refused a write of the controller manager's Lease")
			chosen = refusedRow(cp, chosen, err)
			return nil
		case chosen.write == takeLease && !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err):
			unanswered = fmt.Errorf("hold the controller manager: %w", err)
			chosen = unansweredRow(cp, chosen)
			return nil
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("hold the controller manager: %w", err)
	}
	if chosen.condition == nil {
		return r.report(ctx, stored, nil, nil, nil)
	}
	return errors.Join(unanswered, r.report(ctx, stored, s.status(cp), holdStatus(chosen, lease), chosen.condition))
}

func (r *NodesReconciler) readLease(ctx context.Context, t *tenant, s *sampling) (*leaderLease, error) {
	reading, cancel := r.within(ctx, s)
	defer cancel()
	lease, err := t.getLease(reading, contract.ControllerManagerLease)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		logf.FromContext(ctx).Error(err, "read the controller manager's Lease")
		return nil, err
	}
	return lease, nil
}

func (r *NodesReconciler) selectRow(ctx context.Context, cp *lodiav1alpha1.ControlPlane, s *sampling, lease *leaderLease, readErr error, listed bool, now time.Time) (row, error) {
	stop := s.stopped()
	if readErr != nil || !listed || stop != "" {
		s.restart()
	}
	if readErr != nil {
		if !access(cp) {
			return row{condition: held(cp, lodiav1alpha1.ReasonWaitingForAccess, accessNotTrue)}, nil // row 1
		}
		return row{}, nil // row 2
	}
	if lease != nil {
		if version := versionOf(lease.Metadata.ResourceVersion); s.leader.version != version {
			s.leader = renewal{version: version, at: now}
		}
	}
	holder := leaseHolder(lease)
	ours := holder == contract.HoldHolderIdentity
	switch {
	case cp.Spec.Health != nil && !ptr.Deref(cp.Spec.Health.HoldControllerManager, true):
		disabled := held(cp, lodiav1alpha1.ReasonDisabled, "spec.health.holdControllerManager is false")
		if ours {
			return row{write: releaseLease, condition: disabled}, nil // row 3
		}
		return row{condition: disabled}, nil // row 4
	case stop != "":
		beyond := held(cp, lodiav1alpha1.ReasonTooManyNodes, stop+": Lodia does not count this tenant's nodes")
		if ours {
			return row{write: releaseLease, condition: beyond}, nil // row 5
		}
		return row{condition: beyond}, nil // row 6
	case !access(cp):
		if ours {
			return row{write: renewLease, condition: nodesSilent(cp, accessNotTrue+keepsHolding)}, nil // row 7
		}
		return row{condition: held(cp, lodiav1alpha1.ReasonWaitingForAccess, accessNotTrue)}, nil // row 8
	case !listed:
		const failed = "the Leases of " + corev1.NamespaceNodeLease + " could not be listed"
		if ours {
			return row{write: renewLease, condition: nodesSilent(cp, failed+keepsHolding)}, nil // row 9
		}
		return row{condition: held(cp, lodiav1alpha1.ReasonNotHeld, failed)}, nil // row 10
	case s.listedAt.IsZero():
		const notListed = "the nodes are not listed yet"
		if ours {
			return row{write: renewLease, condition: nodesSilent(cp, notListed+keepsHolding)}, nil // row 11
		}
		return row{condition: held(cp, lodiav1alpha1.ReasonNotHeld, notListed)}, nil // row 12
	}
	began := now
	if ours && lease.Spec.AcquireTime != nil {
		began = lease.Spec.AcquireTime.Time
	}
	silent, counted := r.silence(s, now, began)
	trusted := now.Sub(s.restarted) >= r.SilentAfter
	if trusted {
		s.count = &nodeCount{uid: s.uid, silent: silent, counted: counted}
	}
	share := strconv.Itoa(silent) + " of " + strconv.Itoa(counted) + " counted nodes are silent"
	decide := func(write leaseWrite, condition *metav1.Condition) (row, error) {
		return row{write: write, condition: condition, share: share, silent: silent, counted: counted, counts: true}, nil
	}
	percent := strconv.FormatFloat(float64(r.NodeLeaseFailureFraction)/10, 'f', -1, 64) + "%"
	if counted >= 2 && silent*1000 >= r.NodeLeaseFailureFraction*counted {
		s.below = time.Time{}
		share += ", at or above " + percent
		if ours {
			return decide(renewLease, nodesSilent(cp, share+holds)) // row 13
		}
		if holder != "" && !s.expired(lease, now) {
			pod, err := r.podOfControlPlane(ctx, cp, holder)
			if err != nil {
				return row{}, fmt.Errorf("list the pods of the ControlPlane: %w", err)
			}
			if !pod {
				return row{condition: held(cp, lodiav1alpha1.ReasonHoldBlocked, share+", but "+quoted(holder)+" holds Lease "+contract.LeaderElectionNamespace+"/"+contract.ControllerManagerLease)}, nil // row 15
			}
		}
		return decide(takeLease, nodesSilent(cp, share+holds)) // row 14
	}
	if counted < 2 {
		share += "; fewer than 2 are counted"
	}
	if !ours {
		return row{condition: held(cp, lodiav1alpha1.ReasonNotHeld, share)}, nil // row 18
	}
	if s.below.IsZero() && trusted {
		s.below = now
	}
	if !s.below.IsZero() && now.Sub(s.below) >= r.ReleaseAfter {
		return decide(releaseLease, held(cp, lodiav1alpha1.ReasonNotHeld, share)) // row 17
	}
	return decide(renewLease, nodesSilent(cp, share+", below "+percent+holds+" until they have been back for "+r.ReleaseAfter.String())) // row 16
}

const (
	holds        = "; Lodia holds the controller manager's leader Lease"
	keepsHolding = "; Lodia keeps holding the controller manager's leader Lease"
)

func nodesSilent(cp *lodiav1alpha1.ControlPlane, message string) *metav1.Condition {
	return newCondition(cp, lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionTrue, lodiav1alpha1.ReasonNodesSilent, message)
}

func refusedRow(cp *lodiav1alpha1.ControlPlane, chosen row, err error) row {
	write := map[leaseWrite]string{takeLease: "take", renewLease: "renewal", releaseLease: "release"}[chosen.write] + " of Lease " + contract.LeaderElectionNamespace + "/" + contract.ControllerManagerLease
	message := "the API server refused the " + write + ": " + quoted(err.Error())
	if name, _ := apistatus.Webhook(err); name != "" {
		message = "the " + write + " " + tenantclient.Refused(err) + ": " + quoted(err.Error())
	}
	if chosen.write == takeLease {
		return row{condition: held(cp, lodiav1alpha1.ReasonHoldBlocked, message)}
	}
	// After a refused renewal or release the Lease is still Lodia's.
	chosen.condition = nodesSilent(cp, message)
	return chosen
}

// unansweredRow is for a take. It may have landed all the same: then the next pass finds the Lease Lodia's own.
func unansweredRow(cp *lodiav1alpha1.ControlPlane, chosen row) row {
	return row{condition: held(cp, lodiav1alpha1.ReasonHoldBlocked, chosen.share+", but the take of Lease "+contract.LeaderElectionNamespace+"/"+contract.ControllerManagerLease+" got no answer; the error is in Lodia's log")}
}

func quoted(text string) string {
	if utf8.RuneCountInString(text) <= maxQuoted {
		return text
	}
	return string([]rune(text)[:maxQuoted])
}

func holdStatus(chosen row, lease *leaderLease) *lodiav1alpha1.HealthStatus {
	if chosen.condition.Reason != lodiav1alpha1.ReasonNodesSilent {
		return nil
	}
	hold := &lodiav1alpha1.ControllerManagerHold{}
	if chosen.counts {
		hold.SilentNodes, hold.CountedNodes = new(int32(chosen.silent)), new(int32(chosen.counted))
	}
	if lease.Spec.AcquireTime != nil {
		hold.AcquireTime = new(metav1.NewTime(lease.Spec.AcquireTime.Time).Rfc3339Copy())
	}
	return &lodiav1alpha1.HealthStatus{ControllerManagerHold: hold}
}

func leaseHolder(lease *leaderLease) string {
	if lease == nil {
		return ""
	}
	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

func (s *sampling) expired(lease *leaderLease, now time.Time) bool {
	return now.Sub(s.leader.at) >= time.Duration(ptr.Deref(lease.Spec.LeaseDurationSeconds, 0))*time.Second
}

func (r *NodesReconciler) podOfControlPlane(ctx context.Context, cp *lodiav1alpha1.ControlPlane, holder string) (bool, error) {
	pods := &corev1.PodList{}
	// Of Pods the cache holds the copies of rehearsals alone.
	if err := r.Reader.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
		return false, err
	}
	for _, pod := range pods.Items {
		// A leader's identity is <pod name>_<uuid>.
		if strings.HasPrefix(holder, pod.Name+"_") {
			return true, nil
		}
	}
	return false, nil
}

func (r *NodesReconciler) writeLease(ctx context.Context, t *tenant, s *sampling, read *leaderLease, write leaseWrite, now time.Time) (*leaderLease, error) {
	at := new(metav1.NewMicroTime(now))
	var spec coordinationv1.LeaseSpec
	switch write {
	case noWrite:
		return read, nil
	case takeLease:
		spec.HolderIdentity, spec.LeaseDurationSeconds = ptr.To(contract.HoldHolderIdentity), new(heldLeaseSeconds)
		spec.AcquireTime, spec.RenewTime = at, at
		var transitions int32
		if read != nil {
			transitions = ptr.Deref(read.Spec.LeaseTransitions, 0)
		}
		spec.LeaseTransitions = new(transitions + 1)
	case renewLease:
		spec.LeaseDurationSeconds, spec.RenewTime = new(heldLeaseSeconds), at
	case releaseLease:
		spec.HolderIdentity, spec.LeaseDurationSeconds = new(""), new(releasedLeaseSeconds)
		spec.AcquireTime, spec.RenewTime = at, at
	}
	writing, cancel := r.within(ctx, s)
	defer cancel()
	if read == nil {
		body, err := json.Marshal(&coordinationv1.Lease{
			TypeMeta:   metav1.TypeMeta{APIVersion: coordinationv1.SchemeGroupVersion.String(), Kind: "Lease"},
			ObjectMeta: metav1.ObjectMeta{Namespace: contract.LeaderElectionNamespace, Name: contract.ControllerManagerLease},
			Spec:       spec,
		})
		if err != nil {
			return nil, err
		}
		return t.createLease(writing, body)
	}
	// With the resourceVersion the API server answers with a conflict once the Lease has moved.
	patch, err := json.Marshal(map[string]any{"metadata": map[string]string{"resourceVersion": read.Metadata.ResourceVersion}, "spec": spec})
	if err != nil {
		return nil, err
	}
	return t.patchLease(writing, patch)
}
