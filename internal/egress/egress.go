// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package egress builds the egress rules of a control plane's NetworkPolicies from the operator configuration's network section
// (docs/decisions/control-plane-pods-locked-down.md).
package egress

import (
	"net/netip"
	"slices"

	"go4.org/netipx"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Network is the operator configuration's network section.
// Each list has omitempty, so that an empty one and a missing one give one operator revision.
type Network struct {
	// DNSPorts are the target ports of the cluster's DNS.
	DNSPorts []int32 `json:"dnsPorts,omitempty"`
	// BlockCIDRs are taken out of the public networks alone.
	BlockCIDRs []netip.Prefix `json:"blockCIDRs,omitempty"`
	// APIServerEgress and StoreEgress, for etcd's pods, come on top of the public networks.
	APIServerEgress []networkingv1.NetworkPolicyEgressRule `json:"apiServerEgress,omitempty"`
	StoreEgress     []networkingv1.NetworkPolicyEgressRule `json:"storeEgress,omitempty"`
	// ManagementAPIPorts are for etcd's sidecar and the compaction Job.
	ManagementAPIPorts []int32 `json:"managementAPIPorts,omitempty"`
}

func Default() Network {
	// 443 is the kubernetes Service's port, for an engine that checks a rule before the address is rewritten, and 6443 the API server's own.
	return Network{DNSPorts: []int32{53}, ManagementAPIPorts: []int32{443, 6443}}
}

var private = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("100.64.0.0/10"),
	// The clouds' metadata service answers here.
	netip.MustParsePrefix("169.254.0.0/16"),
	// Reserved, but Google Cloud gives it to nodes and pods.
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
}

// nat64 is the well-known prefix under which a NAT64 gateway reaches IPv4
// (https://www.rfc-editor.org/rfc/rfc6052#section-2.1).
var nat64 = netip.MustParsePrefix("64:ff9b::/96")

func (n Network) DNS() []networkingv1.NetworkPolicyEgressRule {
	var ports []networkingv1.NetworkPolicyPort
	for _, number := range n.DNSPorts {
		ports = append(ports, port(corev1.ProtocolUDP, number), port(corev1.ProtocolTCP, number))
	}
	return portsAlone(ports)
}

func (n Network) DNSOverUDP() []networkingv1.NetworkPolicyEgressRule {
	var ports []networkingv1.NetworkPolicyPort
	for _, number := range n.DNSPorts {
		ports = append(ports, port(corev1.ProtocolUDP, number))
	}
	return portsAlone(ports)
}

func (n Network) ManagementAPI() []networkingv1.NetworkPolicyEgressRule {
	var ports []networkingv1.NetworkPolicyPort
	for _, number := range n.ManagementAPIPorts {
		ports = append(ports, port(corev1.ProtocolTCP, number))
	}
	// The address is the node's or the cloud's, and no peer names that on every engine.
	return portsAlone(ports)
}

func portsAlone(ports []networkingv1.NetworkPolicyPort) []networkingv1.NetworkPolicyEgressRule {
	// A rule with neither a port nor a peer admits everything.
	if len(ports) == 0 {
		return nil
	}
	return []networkingv1.NetworkPolicyEgressRule{{Ports: ports}}
}

// Public spells the public networks out as plain prefixes.
// Some engines read a /0 as every address, and an except as a deny of every port
// (docs/decisions/control-plane-pods-locked-down.md).
func (n Network) Public() []networkingv1.NetworkPolicyEgressRule {
	var peers []networkingv1.NetworkPolicyPeer
	for _, prefix := range n.public() {
		peers = append(peers, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: prefix.String()}})
	}
	// BlockCIDRs can cover it all, and a rule without a peer admits everything.
	if len(peers) == 0 {
		return nil
	}
	return []networkingv1.NetworkPolicyEgressRule{{To: peers}}
}

func (n Network) public() []netip.Prefix {
	var b netipx.IPSetBuilder
	b.AddPrefix(netip.MustParsePrefix("0.0.0.0/0"))
	b.AddPrefix(netip.MustParsePrefix("::/0"))
	for _, prefix := range slices.Concat(private, n.BlockCIDRs) {
		b.RemovePrefix(prefix)
		if prefix.Addr().Is4() {
			b.RemovePrefix(image(prefix))
		}
	}
	set, err := b.IPSet()
	if err != nil {
		// LoadConfig refuses an invalid prefix, the only input the builder fails on.
		panic(err)
	}
	return set.Prefixes()
}

func image(prefix netip.Prefix) netip.Prefix {
	addr := nat64.Addr().As16()
	v4 := prefix.Addr().As4()
	copy(addr[12:], v4[:])
	return netip.PrefixFrom(netip.AddrFrom16(addr), nat64.Bits()+prefix.Bits())
}

func port(protocol corev1.Protocol, number int32) networkingv1.NetworkPolicyPort {
	return networkingv1.NetworkPolicyPort{Protocol: new(protocol), Port: new(intstr.FromInt32(number))}
}
