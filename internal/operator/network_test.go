// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

func TestTheStartTriesTheNetworkSectionByDryRun(t *testing.T) {
	env := startEnv(t)
	c, err := client.New(env.Config, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	const namespace = "lodia-system"
	if err := c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
		t.Fatal(err)
	}
	with := func(change func(*egress.Network)) egress.Network {
		n := operator.DefaultConfig().Network
		change(&n)
		return n
	}
	to := func(cidr string) []networkingv1.NetworkPolicyEgressRule {
		return []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: cidr}}}}}
	}
	for _, row := range []struct {
		name    string
		network egress.Network
		refused string
	}{
		{"a DNS port of 0", with(func(n *egress.Network) { n.DNSPorts = []int32{0} }), "egress[0].ports[0].port"},
		{"a management API port above 65535", with(func(n *egress.Network) { n.ManagementAPIPorts = []int32{65536} }), "egress[1].ports[0].port"},
		{"a malformed store rule", with(func(n *egress.Network) {
			n.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"not a key": "x"}}}}}}
		}), "podSelector.matchLabels"},
		{"bits beyond the prefix in apiServerEgress", with(func(n *egress.Network) { n.APIServerEgress = to("10.0.0.1/8") }), `ipBlock.cidr: Invalid value: "10.0.0.1/8": must not have bits set beyond the prefix length`},
		{"bits beyond the prefix in storeEgress", with(func(n *egress.Network) { n.StoreEgress = to("2001:db8::1/32") }), `ipBlock.cidr: Invalid value: "2001:db8::1/32": must not have bits set beyond the prefix length`},
		{"an IPv4-mapped address in apiServerEgress", with(func(n *egress.Network) { n.APIServerEgress = to("::ffff:10.0.0.0/104") }), `ipBlock.cidr: Invalid value: "::ffff:10.0.0.0/104": must not have an IPv4-mapped IPv6 address`},
		{"an IPv4-mapped address in storeEgress", with(func(n *egress.Network) { n.StoreEgress = to("::ffff:10.0.0.0/104") }), `ipBlock.cidr: Invalid value: "::ffff:10.0.0.0/104": must not have an IPv4-mapped IPv6 address`},
	} {
		t.Run(row.name, func(t *testing.T) {
			webhook, err := operator.TryNetwork(t.Context(), env.Config, namespace, row.network)
			if err == nil || !strings.Contains(err.Error(), "refuses") || !strings.Contains(err.Error(), row.refused) || webhook != "" {
				t.Errorf("TryNetwork returned %q, %v, want the refusal naming %s", webhook, err, row.refused)
			}
		})
	}
	for _, row := range []struct {
		name    string
		network egress.Network
	}{
		{"the defaults", operator.DefaultConfig().Network},
		{"both families blocked", with(func(n *egress.Network) {
			n.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0"), netip.MustParsePrefix("::/0")}
		})},
		{"a store in the cluster", with(func(n *egress.Network) {
			n.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{
				To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: "store"}}}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(7070))}},
			}}
		})},
	} {
		t.Run(row.name, func(t *testing.T) {
			if webhook, err := operator.TryNetwork(t.Context(), env.Config, namespace, row.network); err != nil || webhook != "" {
				t.Errorf("TryNetwork returned %q, %v, want the start to go on", webhook, err)
			}
		})
	}
	blocked := with(func(n *egress.Network) {
		n.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0"), netip.MustParsePrefix("::/0")}
	})
	if rules := blocked.Public(); rules != nil {
		t.Errorf("with both families blocked public networks are %+v, want no rule", rules)
	}
	if _, err := operator.TryNetwork(t.Context(), env.Config, "nowhere", operator.DefaultConfig().Network); err == nil || strings.Contains(err.Error(), "refuses") {
		t.Errorf("TryNetwork into a namespace that does not exist returned %v, want the error that is no verdict", err)
	}

	configuration := testenv.RefusingWebhook(testenv.Denying(t, http.StatusForbidden), admissionregistrationv1.RuleWithOperations{
		Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
		Rule:       admissionregistrationv1.Rule{APIGroups: []string{networkingv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"networkpolicies"}},
	}, nil)
	if err := c.Create(t.Context(), configuration); err != nil {
		t.Fatal(err)
	}
	testenv.StoreWithSideEffects(t, env.ControlPlane.Etcd.URL.String(), configuration, admissionregistrationv1.SideEffectClassSome)
	testenv.Eventually(t, func() error {
		webhook, err := operator.TryNetwork(t.Context(), env.Config, namespace, operator.DefaultConfig().Network)
		if err != nil || webhook != testenv.Webhook {
			return fmt.Errorf("TryNetwork under a webhook that takes no dry run returned %q, %w, want %s and the start to go on", webhook, err, testenv.Webhook)
		}
		return nil
	})
}
