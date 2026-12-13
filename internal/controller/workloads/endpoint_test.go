// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/workloads"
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

func renderedEndpoint(cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.EndpointStatus {
	if c := cp.Status.Components; c != nil {
		return c.APIServer.Endpoint
	}
	return lodiav1alpha1.EndpointStatus{}
}

func reportsItsEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.EndpointStatus {
	t.Helper()
	var published lodiav1alpha1.EndpointStatus
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		if published = fresh.Status.Endpoint; published == (lodiav1alpha1.EndpointStatus{}) || renderedEndpoint(fresh) != published {
			return fmt.Errorf("status.components.apiServer.endpoint is %+v, want status.endpoint %+v", renderedEndpoint(fresh), published)
		}
		return nil
	})
	return published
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

func operatorMoved(before lodiav1alpha1.EndpointStatus, rev string) *workloads.Reconciler {
	r := operatorAt(unpaused(), rev)
	r.Reader = movedFrom(before, apiReader)
	return r
}

func expectUnrenderedMove(t *testing.T, cp *lodiav1alpha1.ControlPlane, before lodiav1alpha1.EndpointStatus) lodiav1alpha1.EndpointStatus {
	t.Helper()
	fresh := get(t, cp)
	moved := fresh.Status.Endpoint
	if moved.APIServer.Host != movedHost {
		t.Fatalf("status.endpoint is %+v before the move's render, want the API server at %s", moved, movedHost)
	}
	if got := endpointFlags(t, cp); got != flagsFor(before) {
		t.Fatalf("the passes before the move's render left kube-apiserver with %s, want %s", got, flagsFor(before))
	}
	if got := renderedEndpoint(fresh); got != before {
		t.Fatalf("status.components.apiServer.endpoint is %+v before the move's render, want %+v", got, before)
	}
	return moved
}

func expectGrantedAndRendered(t *testing.T, cp *lodiav1alpha1.ControlPlane, granted *workloads.Reconciler, moved lodiav1alpha1.EndpointStatus) {
	t.Helper()
	if after := lifecyclePassThrough(t, unpaused(), cp, granted.Revision); after.Status.Target.OperatorRevision != granted.Revision || after.Status.Target.ScheduleTime != nil {
		t.Fatalf("Lifecycle left status.target at %+v outside the window, want %s at once", after.Status.Target, granted.Revision)
	}
	passOf(t, granted, cp)
	if got := endpointFlags(t, cp); got != flagsFor(moved) {
		t.Fatalf("the granted pass rendered kube-apiserver with %s, want %s", got, flagsFor(moved))
	}
	if got := renderedEndpoint(get(t, cp)); got != moved {
		t.Errorf("status.components.apiServer.endpoint is %+v after the granted pass, want %+v", got, moved)
	}
}

func TestAHeldNodePortEndpointThatMovesIsGrantedAtOnceAndRendered(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
	pause(t, cp)
	held := operatorAt(unpaused(), next)
	held.Reader = movedTo{Reader: apiReader, from: before.APIServer.Host, to: "192.0.2.77"}
	passOf(t, held, cp)
	passOf(t, held, cp)
	moved := expectUnrenderedMove(t, cp, before)
	if a := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); a == nil || a.Status != metav1.ConditionTrue {
		t.Errorf("APIServerReady is %+v while the move waits for its grant, want True", a)
	}
	granted := operatorAt(unpaused(), next)
	granted.Reader = held.Reader
	expectGrantedAndRendered(t, cp, granted, moved)
}

func TestAHeldNodePortEndpointLostForAPassThenMovedIsGrantedAtOnce(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
	pause(t, cp)
	lost := operatorAt(unpaused(), next)
	lost.Reader = nodeless{apiReader}
	passOf(t, lost, cp)
	if e := get(t, cp).Status.Endpoint; e != before {
		t.Fatalf("a held pass without a Ready node published %+v, want %+v", e, before)
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision {
		t.Fatalf("Lifecycle granted %s over a pass without a Ready node, whose endpoint stayed", after.Status.Target.OperatorRevision)
	}
	held := operatorAt(unpaused(), next)
	held.Reader = movedTo{Reader: apiReader, from: before.APIServer.Host, to: "192.0.2.77"}
	passOf(t, held, cp)
	moved := expectUnrenderedMove(t, cp, before)
	granted := operatorAt(unpaused(), next)
	granted.Reader = held.Reader
	expectGrantedAndRendered(t, cp, granted, moved)
}

func TestOutsideNodePortModeWorkloadsReportsNoEndpointAndAMoveWaitsForTheWindow(t *testing.T) {
	cp := running(t, closedWindow)
	pause(t, cp)
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: "203.0.113.20"})
	held := operatorAt(unpaused(), next)
	passOf(t, held, cp)
	passOf(t, held, cp)
	fresh := get(t, cp)
	if fresh.Status.Endpoint.APIServer.Host != "203.0.113.20" || renderedEndpoint(fresh) != (lodiav1alpha1.EndpointStatus{}) {
		t.Fatalf("a held loadBalancer pass published %+v and reported %+v, want the move published and no report", fresh.Status.Endpoint, renderedEndpoint(fresh))
	}
	if got := endpointFlags(t, cp); got != "--advertise-address=240.0.0.1 --service-account-issuer="+defaultIssuer+" --service-account-jwks-uri="+defaultIssuer+"/openid/v1/jwks" {
		t.Errorf("the API server's template follows the load balancer: %s", got)
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision || after.Status.Target.ScheduleTime == nil {
		t.Errorf("Lifecycle left status.target at %+v in a closed window on a loadBalancer move Workloads does not report, want %s scheduled for the window", after.Status.Target, revision)
	}
}

func movedByTheGrantedRevision(t *testing.T, cp *lodiav1alpha1.ControlPlane, before lodiav1alpha1.EndpointStatus, status func(*appsv1.DeploymentStatus, int32)) {
	t.Helper()
	pause(t, cp)
	granted := operatorMoved(before, revision)
	passOf(t, granted, cp)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) {
		d := deployment(t, cp, "kube-apiserver")
		s.ObservedGeneration = d.Generation
		status(s, *d.Spec.Replicas)
	})
	passOf(t, granted, cp)
	fresh := get(t, cp)
	moved := fresh.Status.Endpoint
	if moved.APIServer.Host != movedHost {
		t.Fatalf("status.endpoint is %+v, want the API server at %s", moved, movedHost)
	}
	if got := endpointFlags(t, cp); got != flagsFor(moved) {
		t.Fatalf("the granted pass rendered kube-apiserver with %s, want %s", got, flagsFor(moved))
	}
	if got := renderedEndpoint(fresh); got != moved {
		t.Errorf("status.components.apiServer.endpoint is %+v after the granted passes, want %+v", got, moved)
	}
}

func TestAReleaseDuringTheRollOfAMoveTheGrantedRevisionRenderedWaitsForItsWindow(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	movedByTheGrantedRevision(t, cp, reportsItsEndpoint(t, cp), func(s *appsv1.DeploymentStatus, total int32) {
		s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = 2*total, total, total, total
	})
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision || after.Status.Target.ScheduleTime == nil {
		t.Errorf("Lifecycle at %s left status.target at %+v in a closed window, while the roll of a move the granted revision rendered is under way; want %s, scheduled for the window", next, after.Status.Target, revision)
	}
}

func TestAReleaseOverAMovesRollPastItsDeadlineIsNotGranted(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	movedByTheGrantedRevision(t, cp, reportsItsEndpoint(t, cp), func(s *appsv1.DeploymentStatus, total int32) {
		s.Replicas, s.UpdatedReplicas, s.ReadyReplicas, s.AvailableReplicas = total+1, 1, total, total
		s.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
	})
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision {
		t.Errorf("Lifecycle at %s granted %s at once over a rollout past its deadline, whose move the granted revision rendered", next, after.Status.Target.OperatorRevision)
	}
}

func TestAHeldAPIServerDeploymentCreatedAgainAtAMovedEndpointIsStillGrantedAtOnce(t *testing.T) {
	for _, c := range []struct {
		name   string
		rolled bool
	}{{"Lifecycle right after the move", false}, {"Lifecycle once the created Deployment rolled", true}} {
		t.Run(c.name, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
				t.Fatal(err)
			}
			held := operatorMoved(before, next)
			passOf(t, held, cp)
			moved := get(t, cp).Status.Endpoint
			if got := endpointFlags(t, cp); moved.APIServer.Host != movedHost || got != flagsFor(moved) {
				t.Fatalf("the held pass published %+v and created kube-apiserver with %s, want it created at the API server at %s", moved, got, movedHost)
			}
			if c.rolled {
				markAvailable(t, deployment(t, cp, "kube-apiserver"))
				passOf(t, held, cp)
			}
			if got := renderedEndpoint(get(t, cp)); got != before {
				t.Fatalf("status.components.apiServer.endpoint is %+v after the held passes, want %+v", got, before)
			}
			if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != next || after.Status.Target.ScheduleTime != nil {
				t.Errorf("Lifecycle left status.target at %+v outside the window, while the granted revision renders the endpoint before the move; want %s at once", after.Status.Target, next)
			}
		})
	}
}

func TestAReleaseOverAMoveWhoseRenderIsRefusedIsGrantedAtOnceOnceTheRefusalEnds(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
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
	granted := operatorMoved(before, revision)
	if _, err := granted.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
		t.Fatalf("a granted pass whose API server Deployment the webhook refuses returned %v, want the refusal", err)
	}
	fresh := get(t, cp)
	if fresh.Status.Endpoint.APIServer.Host != movedHost {
		t.Fatalf("status.endpoint is %+v, want the API server at %s", fresh.Status.Endpoint, movedHost)
	}
	if got := endpointFlags(t, cp); got != flagsFor(before) {
		t.Fatalf("the refused pass left kube-apiserver with %s, want %s", got, flagsFor(before))
	}
	if got := renderedEndpoint(fresh); got != before {
		t.Fatalf("status.components.apiServer.endpoint is %+v after the refused pass, want %+v", got, before)
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision {
		t.Fatalf("Lifecycle at %s granted %s at once over a move whose render the API server refuses", next, after.Status.Target.OperatorRevision)
	}
	if err := k8s.Delete(t.Context(), configuration); err != nil {
		t.Fatal(err)
	}
	refusalEnds(t, cp, operatorMoved(before, next))
	expectGrantedAndRendered(t, cp, operatorMoved(before, next), fresh.Status.Endpoint)
}

func refusalEnds(t *testing.T, cp *lodiav1alpha1.ControlPlane, held *workloads.Reconciler) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if err := heldPass(t, held, cp); err != nil {
			return err
		}
		if a := condition(t, cp); a == nil || slices.Contains(contract.Refusals(), a.Reason) {
			return fmt.Errorf("APIServerReady is %+v after a held pass, want no refusal", a)
		}
		return nil
	})
}

func TestAGrantedPassThatStopsAtItsServiceKeepsTheReportUntilTheReleaseRendersTheMove(t *testing.T) {
	for _, c := range []struct {
		name  string
		funcs func(*lodiav1alpha1.ControlPlane) interceptor.Funcs
	}{
		{"refused", func(cp *lodiav1alpha1.ControlPlane) interceptor.Funcs {
			return interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if kindOf(t, obj) == "Service" && keyOf(t, obj).Name == lodiav1alpha1.APIServerServiceName(cp.Name) {
					return apierrors.NewForbidden(corev1.Resource("services"), lodiav1alpha1.APIServerServiceName(cp.Name), errors.New("denied by a policy"))
				}
				return c.Apply(ctx, obj, opts...)
			}}
		}},
		{"another owner's", func(*lodiav1alpha1.ControlPlane) interceptor.Funcs {
			return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if svc, ok := obj.(*corev1.Service); ok {
					svc.OwnerReferences = []metav1.OwnerReference{foreignController()}
				}
				return nil
			}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			passOf(t, operatorMoved(before, next), cp)
			moved := expectUnrenderedMove(t, cp, before)
			grant(t, cp, next)
			stops := interceptor.NewClient(unpaused(), c.funcs(cp))
			r := &workloads.Reconciler{Client: stops, Reader: movedFrom(before, stops), SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: next}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil && !apistatus.Refused(err) {
				t.Fatal(err)
			}
			fresh := get(t, cp)
			if a := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); a == nil || !slices.Contains(contract.Refusals(), a.Reason) {
				t.Fatalf("APIServerReady is %+v, want a refusal", a)
			}
			if fresh.Status.Endpoint != moved || renderedEndpoint(fresh) != before {
				t.Fatalf("the pass applied the endpoint %+v and status.components.apiServer.endpoint %+v, want %+v and %+v", fresh.Status.Endpoint, renderedEndpoint(fresh), moved, before)
			}
			if after := lifecyclePassThrough(t, unpaused(), cp, later); after.Status.Target.OperatorRevision != next {
				t.Fatalf("Lifecycle at %s granted %s at once over the refusal", later, after.Status.Target.OperatorRevision)
			}
			refusalEnds(t, cp, operatorMoved(before, later))
			expectGrantedAndRendered(t, cp, operatorMoved(before, later), moved)
		})
	}
}

const later = "v0.0.2-test+later"

func TestAMoveTheGrantedRevisionWaitedOnIsRenderedOnceAReleaseHoldsIt(t *testing.T) {
	for _, input := range []struct{ condition, reason string }{
		{lodiav1alpha1.ConditionDatastoreReady, "Unavailable"},
		{lodiav1alpha1.ConditionCertificatesReady, "Issuing"},
	} {
		t.Run(input.condition, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			setFalse(t, cp, input.condition, input.reason)
			passOf(t, operatorMoved(before, revision), cp)
			moved := expectUnrenderedMove(t, cp, before)
			setTrue(t, cp, input.condition, "Fine")
			held := operatorMoved(before, next)
			passOf(t, held, cp)
			passOf(t, held, cp)
			expectUnrenderedMove(t, cp, before)
			expectGrantedAndRendered(t, cp, operatorMoved(before, next), moved)
		})
	}
}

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
				setDatastore(t, cp, lodiav1alpha1.HostPort{Host: "dev-etcd-client." + cp.Namespace + ".svc", Port: 2379})
			}},
	} {
		t.Run(input.name, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			input.wait(t, cp)
			passOf(t, operatorMoved(before, revision), cp)
			moved := expectUnrenderedMove(t, cp, before)
			for _, release := range []string{next, later} {
				if after := lifecyclePassThrough(t, unpaused(), cp, release); after.Status.Target.OperatorRevision != revision || after.Status.Target.ScheduleTime == nil {
					t.Fatalf("Lifecycle at %s left status.target at %+v while the granted revision waits for %s, want %s scheduled for the window", release, after.Status.Target, input.name, revision)
				}
			}
			input.ends(t, cp)
			passOf(t, operatorMoved(before, later), cp)
			expectUnrenderedMove(t, cp, before)
			expectGrantedAndRendered(t, cp, operatorMoved(before, later), moved)
		})
	}
}

func TestAGrantedPassRefusedPastTheAPIServersDeploymentTakesUpTheMove(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
	pause(t, cp)
	binding := refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorMoved(before, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose scheduler Deployment is refused returned %v", err)
	}
	fresh := get(t, cp)
	moved := fresh.Status.Endpoint
	if got := endpointFlags(t, cp); moved.APIServer.Host != movedHost || got != flagsFor(moved) {
		t.Fatalf("the refused pass published %+v and rendered kube-apiserver with %s, want both at %s", moved, got, movedHost)
	}
	if got := renderedEndpoint(fresh); got != moved {
		t.Fatalf("status.components.apiServer.endpoint is %+v after a pass refused past the API server's Deployment, want %+v", got, moved)
	}
	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	refusalEnds(t, cp, operatorMoved(before, next))
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision || after.Status.Target.ScheduleTime == nil {
		t.Errorf("Lifecycle at %s left status.target at %+v in a closed window, over a move the granted revision rendered; want %s, scheduled for the window", next, after.Status.Target, revision)
	}
}

func TestAHeldPassWhoseCreationIsRefusedKeepsTheReport(t *testing.T) {
	cp := runningOnNodePort(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
	pause(t, cp)
	creates := refusePolicyCreates(t, cp.Namespace)
	if err := k8s.Delete(t.Context(), &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-kube-scheduler"}}); err != nil {
		t.Fatal(err)
	}
	held := operatorMoved(before, next)
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose creation is refused returned %v", err)
	}
	moved := expectUnrenderedMove(t, cp, before)
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != revision {
		t.Fatalf("Lifecycle at %s granted %s at once over a refused creation", next, after.Status.Target.OperatorRevision)
	}
	admitted(t, creates, cp.Namespace)
	refusalEnds(t, cp, held)
	expectGrantedAndRendered(t, cp, operatorMoved(before, next), moved)
}

func TestAGrantedPassStoppedBeforeTheAPIServersDeploymentKeepsTheReport(t *testing.T) {
	for _, c := range []struct {
		name   string
		funcs  func(*lodiav1alpha1.ControlPlane) interceptor.Funcs
		reason string
	}{
		{"another owner's Deployment", func(*lodiav1alpha1.ControlPlane) interceptor.Funcs {
			return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if d, ok := obj.(*appsv1.Deployment); ok && d.Name == "dev-kube-scheduler" {
					d.OwnerReferences = []metav1.OwnerReference{foreignController()}
				}
				return nil
			}}
		}, lodiav1alpha1.ReasonObjectsControlledElsewhere},
		{"a ConfigMap the API server mounts refused", func(cp *lodiav1alpha1.ControlPlane) interceptor.Funcs {
			return interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if kindOf(t, obj) == "ConfigMap" && keyOf(t, obj).Name == cp.Name+"-egress-selector" {
					return apierrors.NewForbidden(corev1.Resource("configmaps"), cp.Name+"-egress-selector", errors.New("denied by a policy"))
				}
				return c.Apply(ctx, obj, opts...)
			}}
		}, lodiav1alpha1.ReasonRefused},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			stops := interceptor.NewClient(unpaused(), c.funcs(cp))
			r := &workloads.Reconciler{Client: stops, Reader: movedFrom(before, stops), SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Network: network, Resources: resources, Revision: revision}
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil && !apistatus.Refused(err) {
				t.Fatal(err)
			}
			if a := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); a == nil || a.Reason != c.reason {
				t.Fatalf("APIServerReady is %+v, want %s", a, c.reason)
			}
			expectUnrenderedMove(t, cp, before)
		})
	}
}

func TestAGrantedPassThatWritesTheAPIServersDeploymentForAMoveTakesItUpWhateverItReports(t *testing.T) {
	for _, c := range []struct {
		name   string
		before func(*testing.T, *lodiav1alpha1.ControlPlane)
		reader func(*testing.T, *lodiav1alpha1.ControlPlane) client.Reader
		reason string
	}{
		{"AuthenticationInvalid, a JWT authenticator kube-apiserver refuses", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			update(t, cp, withJWT(oidc("user.nope == 'x'")))
		}, func(*testing.T, *lodiav1alpha1.ControlPlane) client.Reader {
			return apiReader
		}, lodiav1alpha1.ReasonAuthenticationInvalid},
		{"WaitingForTarget, the API server's report outside the table", func(*testing.T, *lodiav1alpha1.ControlPlane) {}, func(t *testing.T, cp *lodiav1alpha1.ControlPlane) client.Reader {
			d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-kube-apiserver"}}
			byHand(t, d, func() { d.Spec.Template.Spec.Containers[0].Image = "registry.k8s.io/kube-apiserver:v1.33.2" })
			return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := cl.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if live, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
					live.Status.Components.APIServer.Version = "v1.33.2"
				}
				return nil
			}})
		}, lodiav1alpha1.ReasonWaitingForTarget},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := runningOnNodePort(t, closedWindow)
			before := reportsItsEndpoint(t, cp)
			pause(t, cp)
			c.before(t, cp)
			r := operatorAt(unpaused(), revision)
			r.Reader = movedFrom(before, c.reader(t, cp))
			if err := heldPass(t, r, cp); err != nil && !apistatus.Refused(err) {
				t.Fatal(err)
			}
			fresh := get(t, cp)
			if a := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); a == nil || a.Reason != c.reason {
				t.Fatalf("APIServerReady is %+v, want %s", a, c.reason)
			}
			if got := endpointFlags(t, cp); fresh.Status.Endpoint.APIServer.Host != movedHost || got != flagsFor(fresh.Status.Endpoint) {
				t.Fatalf("the pass published %+v and rendered kube-apiserver with %s, want both at %s", fresh.Status.Endpoint, got, movedHost)
			}
			if got := renderedEndpoint(fresh); got != fresh.Status.Endpoint {
				t.Errorf("status.components.apiServer.endpoint is %+v under %s, whose pass wrote the API server's Deployment for %+v", got, c.reason, fresh.Status.Endpoint)
			}
		})
	}
}
