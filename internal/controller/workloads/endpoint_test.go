// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/testenv"
)

type movedTo struct {
	client.Reader
	from, to string
}

func (r movedTo) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if nodes, ok := list.(*corev1.NodeList); ok {
		nodes.Items = slices.DeleteFunc(nodes.Items, func(n corev1.Node) bool {
			return slices.ContainsFunc(n.Status.Addresses, func(a corev1.NodeAddress) bool { return a.Address == r.from })
		})
		nodes.Items = append(nodes.Items, corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "zz-moved-to"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: r.to}},
			},
		})
	}
	return nil
}

func endpointFlags(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var out []string
	for _, arg := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command {
		for _, flag := range []string{"--advertise-address=", "--service-account-issuer=", "--service-account-jwks-uri="} {
			if strings.HasPrefix(arg, flag) {
				out = append(out, arg)
			}
		}
	}
	return strings.Join(out, " ")
}

func flagsFor(e lodiav1alpha1.EndpointStatus) string {
	return "--advertise-address=" + e.InCluster.Host + " --service-account-issuer=" + defaultIssuer + " --service-account-jwks-uri=" + defaultIssuer + "/openid/v1/jwks"
}

const (
	defaultIssuer = "https://kubernetes.default.svc.cluster.local"
	movedHost     = "192.0.2.77"
)

func movedFrom(before lodiav1alpha1.EndpointStatus, reader client.Reader) movedTo {
	return movedTo{Reader: reader, from: before.APIServer.Host, to: movedHost}
}

func expectUnrenderedMove(t *testing.T, cp *lodiav1alpha1.ControlPlane, before lodiav1alpha1.EndpointStatus) lodiav1alpha1.EndpointStatus {
	t.Helper()
	moved := get(t, cp).Status.Endpoint
	if moved.APIServer.Host != movedHost {
		t.Fatalf("status.endpoint is %+v before the move's render, want the API server at %s", moved, movedHost)
	}
	if got := endpointFlags(t, cp); got != flagsFor(before) {
		t.Fatalf("the passes before the move's render left kube-apiserver with %s, want %s", got, flagsFor(before))
	}
	return moved
}

func expectGrantedAndRendered(t *testing.T, cp *lodiav1alpha1.ControlPlane, b *controlplane.Reconciler, moved lodiav1alpha1.EndpointStatus) {
	t.Helper()
	if target := buildertest.Decide(t, b, cp).Status.Target; target.OperatorRevision != b.Parts.Revision || target.ScheduleTime != nil {
		t.Fatalf("status.target is %+v outside the window, want %s at once", target, b.Parts.Revision)
	}
	passOf(t, b, cp)
	if got := endpointFlags(t, cp); got != flagsFor(moved) {
		t.Fatalf("the granted pass rendered kube-apiserver with %s, want %s", got, flagsFor(moved))
	}
}

func expectWaitsForWindow(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if target := get(t, cp).Status.Target; target.OperatorRevision != revision || target.ScheduleTime == nil {
		t.Fatalf("status.target is %+v in a closed window, want %s and the time of the window", target, revision)
	}
}

func TestAHeldNodePortEndpointThatMovesIsGrantedAtOnceAndRendered(t *testing.T) {
	cp := runningOnNodePort(t)
	before := get(t, cp).Status.Endpoint
	pause(t, cp)
	held := operatorReading(movedFrom(before, apiReader), next)
	passOf(t, held, cp)
	moved := expectUnrenderedMove(t, cp, before)
	if a := condition(t, cp); a == nil || a.Status != metav1.ConditionTrue {
		t.Errorf("APIServerReady is %+v while the move waits for its render, want True", a)
	}
	expectGrantedAndRendered(t, cp, held, moved)
}

func TestOutsideNodePortModeAMoveKeepsTheAPIServersFlagsAndBringsNoReleaseOutsideTheWindow(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: "203.0.113.20"})
	held := operatorAt(unpaused(), next)
	passOf(t, held, cp)
	passOf(t, held, cp)
	if endpoint := get(t, cp).Status.Endpoint; endpoint.APIServer.Host != "203.0.113.20" {
		t.Fatalf("a held pass published %+v, want the load balancer's new address", endpoint)
	}
	expectWaitsForWindow(t, cp)
	passOf(t, operatorAt(unpaused(), revision), cp)
	if got := endpointFlags(t, cp); got != "--advertise-address=240.0.0.1 --service-account-issuer="+defaultIssuer+" --service-account-jwks-uri="+defaultIssuer+"/openid/v1/jwks" {
		t.Errorf("the API server's template follows the load balancer: %s", got)
	}
}

func TestAnAPIServerDeploymentMadeAgainAtAMovedEndpointBringsNoReleaseOutsideTheWindow(t *testing.T) {
	for name, rolled := range map[string]bool{"as it is made": false, "once it has rolled out": true} {
		t.Run(name, func(t *testing.T) {
			cp := runningOnNodePort(t)
			before := get(t, cp).Status.Endpoint
			pause(t, cp)
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
				t.Fatal(err)
			}
			held := operatorReading(movedFrom(before, apiReader), next)
			passOf(t, held, cp)
			moved := get(t, cp).Status.Endpoint
			if got := endpointFlags(t, cp); moved.APIServer.Host != movedHost || got != flagsFor(moved) {
				t.Fatalf("the held pass published %+v and made kube-apiserver with %s, want both at %s", moved, got, movedHost)
			}
			if rolled {
				markAvailable(t, deployment(t, cp, "kube-apiserver"))
				passOf(t, held, cp)
			}
			expectWaitsForWindow(t, cp)
		})
	}
}

func TestAReleaseOverAMoveWhoseRenderIsRefusedIsGrantedAtOnceOnceTheRefusalEnds(t *testing.T) {
	cp := runningOnNodePort(t)
	before := get(t, cp).Status.Endpoint
	pause(t, cp)
	configuration := testenv.RefusingWebhook(testenv.Uncallable(), admissionregistrationv1.RuleWithOperations{
		Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
		Rule:       admissionregistrationv1.Rule{APIGroups: []string{appsv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"deployments"}},
	}, &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: cp.Namespace}},
		admissionregistrationv1.MatchCondition{Name: "kube-apiserver", Expression: "object.metadata.name == 'dev-kube-apiserver'"})
	if err := k8s.Create(t.Context(), configuration); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), configuration) })
	testenv.Eventually(t, func() error {
		probe := deployment(t, cp, "kube-apiserver")
		probe.Annotations["probe"] = "refused"
		if err := k8s.Update(t.Context(), probe, client.DryRunAll); err == nil || !strings.Contains(err.Error(), testenv.Webhook) {
			return fmt.Errorf("the webhook does not refuse the API server's Deployment yet: %w", err)
		}
		return nil
	})
	moves := movedFrom(before, apiReader)
	if err := heldPass(t, operatorReading(moves, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a granted pass whose API server Deployment the webhook refuses returned %v, want the refusal", err)
	}
	moved := expectUnrenderedMove(t, cp, before)
	held := operatorReading(moves, next)
	if target := buildertest.Decide(t, held, cp).Status.Target; target.OperatorRevision != revision {
		t.Fatalf("%s was granted at once over a move whose render the API server refuses", target.OperatorRevision)
	}
	if err := k8s.Delete(t.Context(), configuration); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := heldPass(t, held, cp); err != nil {
			return err
		}
		if a := condition(t, cp); a == nil || slices.Contains(contract.Refusals(), a.Reason) {
			return fmt.Errorf("APIServerReady is %+v after a held pass, want no refusal", a)
		}
		return nil
	})
	expectUnrenderedMove(t, cp, before)
	expectGrantedAndRendered(t, cp, held, moved)
}

const later = "v0.0.2-test+later"

func TestEveryReleaseDuringAWaitAcrossAMoveWaitsForItsWindowUntilTheWaitEnds(t *testing.T) {
	for _, input := range []struct {
		name       string
		wait, ends func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{lodiav1alpha1.ConditionDatastoreReady,
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setFalse(t, cp, lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ReasonQuorumLost)
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setTrue(t, cp, lodiav1alpha1.ConditionDatastoreReady, "Ready")
			}},
		{lodiav1alpha1.ConditionCertificatesReady,
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setFalse(t, cp, lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonCAExpired)
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setTrue(t, cp, lodiav1alpha1.ConditionCertificatesReady, "Issued")
			}},
		{"datastore.etcdServers",
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				applyStatus(t, cp, "test/datastore", map[string]any{})
			},
			func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
				setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "dev-etcd-client", Port: 2379})
			}},
	} {
		t.Run(input.name, func(t *testing.T) {
			cp := runningOnNodePort(t)
			before := get(t, cp).Status.Endpoint
			pause(t, cp)
			input.wait(t, cp)
			moves := movedFrom(before, apiReader)
			passOf(t, operatorReading(moves, revision), cp)
			moved := expectUnrenderedMove(t, cp, before)
			for _, release := range []string{next, later} {
				buildertest.Decide(t, operatorReading(moves, release), cp)
				expectWaitsForWindow(t, cp)
			}
			input.ends(t, cp)
			expectGrantedAndRendered(t, cp, operatorReading(moves, later), moved)
		})
	}
}
