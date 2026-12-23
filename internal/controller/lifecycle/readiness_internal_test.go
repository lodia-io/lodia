// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestReadinessTakesTheConditionOfTheWayOutWhereItStandsInTheChainOfCauses(t *testing.T) {
	const build, reach = "CertificatesReady DatastoreReady APIServerReady AccessReady AddonsApplied", "Reachable ControllersLeading"
	balancer := func(host, konnectivity lodiav1alpha1.EndpointHost) lodiav1alpha1.Endpoint {
		lb := &lodiav1alpha1.LoadBalancerEndpoint{Host: host}
		if konnectivity != "" {
			lb.Konnectivity = &lodiav1alpha1.KonnectivityLoadBalancer{Host: konnectivity}
		}
		return lodiav1alpha1.Endpoint{LoadBalancer: lb}
	}
	published := lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.11", Port: 8132}}
	for _, c := range []struct {
		name      string
		endpoint  lodiav1alpha1.Endpoint
		published lodiav1alpha1.EndpointStatus
		want      string
	}{
		{"gateway", lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{ParentRef: lodiav1alpha1.ParentReference{Name: "tenants", Namespace: "gateway", SectionName: "tls"}}}, lodiav1alpha1.EndpointStatus{}, "RoutesReady " + build + " " + reach},
		{"a load balancer without a host", balancer("", ""), lodiav1alpha1.EndpointStatus{}, "LoadBalancerReady " + build + " " + reach},
		{"a load balancer without a host, published", balancer("", ""), published, "LoadBalancerReady " + build + " " + reach},
		{"a load balancer without a host, unpublished, konnectivity at an IP address", balancer("", "203.0.113.11"), lodiav1alpha1.EndpointStatus{}, "LoadBalancerReady " + build + " " + reach},
		{"a load balancer without a host, published, konnectivity at an IP address", balancer("", "203.0.113.11"), published, "LoadBalancerReady " + build + " " + reach},
		{"a load balancer at an IP address, unpublished, konnectivity at its own", balancer("203.0.113.10", "203.0.113.10"), lodiav1alpha1.EndpointStatus{}, build + " LoadBalancerReady " + reach},
		{"a load balancer at a name, unpublished, konnectivity at its own", balancer("api.dev.example.com", "api.dev.example.com"), lodiav1alpha1.EndpointStatus{}, build + " LoadBalancerReady " + reach},
		{"a load balancer at an IP address, published", balancer("203.0.113.10", ""), published, build + " LoadBalancerReady " + reach},
		{"a load balancer at a name, published", balancer("api.dev.example.com", ""), published, build + " LoadBalancerReady " + reach},
		{"a load balancer at an IP address, unpublished, without konnectivity's host", balancer("203.0.113.10", ""), lodiav1alpha1.EndpointStatus{}, "LoadBalancerReady " + build + " " + reach},
		{"a load balancer at a name, unpublished, without konnectivity's host", balancer("api.dev.example.com", ""), lodiav1alpha1.EndpointStatus{}, "LoadBalancerReady " + build + " " + reach},
		{"a node port", lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, lodiav1alpha1.EndpointStatus{}, build + " " + reach},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: c.endpoint}, Status: lodiav1alpha1.ControlPlaneStatus{Endpoint: c.published}}
			if got := strings.Join(readiness(cp), " "); got != c.want {
				t.Errorf("Ready is made of %s, want %s", got, c.want)
			}
		})
	}
}

// With host and no konnectivity.host, LoadBalancerReady comes first while konnectivity's load balancer holds up the endpoint, and just before Reachable once it is published, when the API server's load balancer at AddressMismatch then holds up nothing but reachability.
func TestKonnectivitysLoadBalancerHoldsUpTheBuildUntilTheEndpointIsPublished(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Generation: 1},
		Spec:       lodiav1alpha1.ControlPlaneSpec{Endpoint: lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: "203.0.113.10"}}},
	}
	for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionControllersLeading} {
		meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 1})
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForEndpoint, Message: "waiting for an address of the load balancer of Service dev-konnectivity, which LoadBalancerReady says", ObservedGeneration: 1})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForLoadBalancer, Message: "the load balancer of Service dev-konnectivity reports no address yet", ObservedGeneration: 1})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForEndpoint, ObservedGeneration: 1})
	if got := ready(cp); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonWaitingForLoadBalancer {
		t.Errorf("unpublished, Ready is %+v, want LoadBalancerReady's WaitingForLoadBalancer", got)
	}
	cp.Status.Endpoint = lodiav1alpha1.EndpointStatus{APIServer: lodiav1alpha1.HostPort{Host: "203.0.113.10", Port: 443}, Konnectivity: lodiav1alpha1.HostPort{Host: "198.51.100.7", Port: 8132}}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonUnavailable, Message: "kube-apiserver has 0 of 1 replicas ready", ObservedGeneration: 1})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonAddressMismatch, Message: "the load balancer of Service dev-kube-apiserver reports 198.51.100.7, not endpoint.loadBalancer.host 203.0.113.10", ObservedGeneration: 1})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, ObservedGeneration: 1})
	if got := ready(cp); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonUnavailable {
		t.Errorf("published, Ready is %+v, want APIServerReady's Unavailable before LoadBalancerReady's AddressMismatch", got)
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 1})
	if got := ready(cp); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonAddressMismatch {
		t.Errorf("published and built, Ready is %+v, want LoadBalancerReady's AddressMismatch before Reachable", got)
	}
}

// Ready True takes the first refusal's reason among its inputs, one that blocks before RefusedBeforeHold, which keeps no revision from its grant, and the oldest generation, and a False input still comes first.
func TestReadyTrueTakesTheFirstRefusalAmongItsInputs(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 3}}
	for _, conditionType := range readiness(cp) {
		cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3})
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "ClusterRoleBinding lodia:operator is refused", ObservedGeneration: 3})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonAuthenticationInvalid, Message: "every replica is ready; not written", ObservedGeneration: 2})
	got := ready(cp)
	if got.Status != metav1.ConditionTrue || got.Reason != lodiav1alpha1.ReasonAuthenticationInvalid || got.Message != "APIServerReady: every replica is ready; not written; also AccessReady (Refused)" || got.ObservedGeneration != 2 {
		t.Errorf("Ready is %+v, want True AuthenticationInvalid naming APIServerReady at generation 2", got)
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefusedBeforeHold, Message: "every replica is ready; cannot be tried", ObservedGeneration: 2})
	if got := ready(cp); got.Status != metav1.ConditionTrue || got.Reason != lodiav1alpha1.ReasonRefused || got.Message != "AccessReady: ClusterRoleBinding lodia:operator is refused; also APIServerReady (RefusedBeforeHold)" {
		t.Errorf("Ready is %+v, want True Refused naming AccessReady, then APIServerReady", got)
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3})
	if got := ready(cp); got.Status != metav1.ConditionTrue || got.Reason != lodiav1alpha1.ReasonRefusedBeforeHold || got.Message != "APIServerReady: every replica is ready; cannot be tried" {
		t.Errorf("Ready is %+v, want True RefusedBeforeHold naming APIServerReady", got)
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused", ObservedGeneration: 3})
	if got := ready(cp); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonExternalProbeFailed {
		t.Errorf("Ready is %+v, want False ExternalProbeFailed", got)
	}
}

// Ready keeps the first input's status and reason and ends its message with every other input in trouble, so a restore whose Backup was replaced names DatastoreReady's RestoreFailed beside CertificatesReady's wait.
func TestReadyNamesEveryOtherInputInTrouble(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 3}}
	for _, conditionType := range readiness(cp) {
		cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3})
	}
	const wait = "dev-encryption-config holds the keys of Backup a-1 with UID 1, and the Backup of that name now has UID 2; Lodia checks the Backup's UID and not its keys, and waits while the Backup of that name exists, until status.restore names UID 1; DatastoreReady says how the restore goes"
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForBackup, Message: wait, ObservedGeneration: 3})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRestoreFailed, Message: "the restored etcd lacks the seal of Backup a-1", ObservedGeneration: 3})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "ClusterRoleBinding lodia:operator is refused", ObservedGeneration: 3})
	if got := ready(cp); got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonWaitingForBackup || got.Message != "CertificatesReady: "+wait+"; also DatastoreReady (RestoreFailed), AccessReady (Refused)" {
		t.Errorf("Ready is %+v, want CertificatesReady's wait naming DatastoreReady and AccessReady after it", got)
	}
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonIssued, ObservedGeneration: 3})
	meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonSecretNotFound, Message: "DatastoreClass shared is held", ObservedGeneration: 3})
	if got := ready(cp); got.Status != metav1.ConditionTrue || got.Reason != lodiav1alpha1.ReasonSecretNotFound || got.Message != "DatastoreReady: DatastoreClass shared is held; also AccessReady (Refused)" {
		t.Errorf("Ready is %+v, want DatastoreReady's refusal naming AccessReady after it", got)
	}
}
