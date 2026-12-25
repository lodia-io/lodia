// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"net/netip"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
)

func blocks(t *testing.T, rules []networkingv1.NetworkPolicyEgressRule) (v4, v6 []netip.Prefix) {
	t.Helper()
	if len(rules) > 1 {
		t.Fatalf("public networks are %d rules, want at most 1", len(rules))
	}
	for _, rule := range rules {
		if len(rule.Ports) != 0 {
			t.Errorf("public networks name ports %+v, want none", rule.Ports)
		}
		if len(rule.To) == 0 {
			t.Fatal("public networks are a rule with no peer, which admits every destination")
		}
		for _, peer := range rule.To {
			if peer.IPBlock == nil || peer.PodSelector != nil || peer.NamespaceSelector != nil {
				t.Fatalf("public networks hold the peer %+v, want an ipBlock alone", peer)
			}
			if len(peer.IPBlock.Except) > 0 {
				t.Errorf("%s excepts %v", peer.IPBlock.CIDR, peer.IPBlock.Except)
			}
			prefix := netip.MustParsePrefix(peer.IPBlock.CIDR)
			if prefix.Bits() == 0 {
				t.Errorf("public networks hold %s", prefix)
			}
			if prefix != prefix.Masked() {
				t.Errorf("%s has bits beyond its prefix", prefix)
			}
			if prefix.Addr().Is4() {
				v4 = append(v4, prefix)
			} else {
				v6 = append(v6, prefix)
			}
		}
	}
	return v4, v6
}

func covers(prefixes []netip.Prefix, addr string) bool {
	a := netip.MustParseAddr(addr)
	for _, p := range prefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

func TestPublicNetworksLeaveOutThePrivateRangesAndTheirNAT64Images(t *testing.T) {
	v4, v6 := blocks(t, Default().Public())
	if len(v4) != 47 || len(v6) != 150 {
		t.Errorf("public networks are %d IPv4 and %d IPv6 blocks, want 47 and 150", len(v4), len(v6))
	}
	all := slices.Concat(v4, v6)
	for _, addr := range []string{
		"10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.1", "100.64.0.1", "100.127.255.255", "169.254.169.254", "240.0.0.1",
		"fd00::1", "fe80::1",
		"64:ff9b::a01:203", "64:ff9b::ac10:1", "64:ff9b::c0a8:101", "64:ff9b::6440:1", "64:ff9b::a9fe:a9fe", "64:ff9b::f000:1",
	} {
		if covers(all, addr) {
			t.Errorf("public networks admit %s", addr)
		}
	}
	for _, addr := range []string{"8.8.8.8", "172.32.0.1", "100.128.0.1", "1.1.1.1", "2001:4860:4860::8888", "64:ff9b::808:808", "fec0::1"} {
		if !covers(all, addr) {
			t.Errorf("public networks leave out %s", addr)
		}
	}
}

func TestBlockCIDRsAreTakenOutOfTheirOwnFamily(t *testing.T) {
	n := Default()
	n.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("2001:db8::/32")}
	v4, v6 := blocks(t, n.Public())
	all := slices.Concat(v4, v6)
	for _, addr := range []string{"203.0.113.7", "2001:db8::7", "64:ff9b::cb00:7107"} {
		if covers(all, addr) {
			t.Errorf("with %v blocked, public networks admit %s", n.BlockCIDRs, addr)
		}
	}
	for _, addr := range []string{"203.0.114.1", "2001:db9::1", "64:ff9b::cb00:7201", "::cb00:7107", "::ffff:cb00:7107"} {
		if !covers(all, addr) {
			t.Errorf("with %v blocked, public networks leave out %s", n.BlockCIDRs, addr)
		}
	}
}

func TestABlockedCIDRWithBitsBeyondItsPrefixBlocksItsPrefix(t *testing.T) {
	masked, unmasked := Default(), Default()
	masked.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("2001:db8::/32")}
	unmasked.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("203.0.113.7/24"), netip.MustParsePrefix("2001:db8::1/32")}
	if got, want := unmasked.Public(), masked.Public(); !reflect.DeepEqual(got, want) {
		t.Errorf("with %v blocked, public networks are %+v, want those of %v, %+v", unmasked.BlockCIDRs, got, masked.BlockCIDRs, want)
	}
}

func TestABlockedFamilyGivesNoBlocks(t *testing.T) {
	n := Default()
	n.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}
	v4, v6 := blocks(t, n.Public())
	if len(v4) != 0 || len(v6) == 0 {
		t.Errorf("with 0.0.0.0/0 blocked, public networks are %d IPv4 and %d IPv6 blocks, want none and some", len(v4), len(v6))
	}
	if covers(v6, "64:ff9b::808:808") {
		t.Error("with 0.0.0.0/0 blocked, public networks admit its NAT64 image")
	}
	n.BlockCIDRs = append(n.BlockCIDRs, netip.MustParsePrefix("::/0"))
	if rules := n.Public(); rules != nil {
		t.Errorf("with both families blocked, public networks are %+v, want no rule", rules)
	}
}

func TestPortRulesNameTheirPortsAndNoPeer(t *testing.T) {
	n := Network{DNSPorts: []int32{53, 8053}, ManagementAPIPorts: []int32{8443}}
	dns := n.DNS()
	if len(dns) != 1 || len(dns[0].To) != 0 || len(dns[0].Ports) != 4 {
		t.Fatalf("DNS is %+v, want one rule of four ports and no peer", dns)
	}
	for i, want := range []struct {
		protocol corev1.Protocol
		port     int
	}{{corev1.ProtocolUDP, 53}, {corev1.ProtocolTCP, 53}, {corev1.ProtocolUDP, 8053}, {corev1.ProtocolTCP, 8053}} {
		if got := dns[0].Ports[i]; *got.Protocol != want.protocol || got.Port.IntValue() != want.port || got.EndPort != nil {
			t.Errorf("DNS port %d is %s %s, want %s %d", i, *got.Protocol, got.Port, want.protocol, want.port)
		}
	}
	udp := n.DNSOverUDP()
	if len(udp) != 1 || len(udp[0].To) != 0 || len(udp[0].Ports) != 2 {
		t.Fatalf("DNS over UDP is %+v, want one rule of two ports and no peer", udp)
	}
	for i, want := range []int{53, 8053} {
		if got := udp[0].Ports[i]; *got.Protocol != corev1.ProtocolUDP || got.Port.IntValue() != want || got.EndPort != nil {
			t.Errorf("DNS over UDP port %d is %s %s, want UDP %d", i, *got.Protocol, got.Port, want)
		}
	}
	api := n.ManagementAPI()
	if len(api) != 1 || len(api[0].To) != 0 || len(api[0].Ports) != 1 || *api[0].Ports[0].Protocol != corev1.ProtocolTCP || api[0].Ports[0].Port.IntValue() != 8443 {
		t.Errorf("the management API is %+v, want TCP 8443 alone and no peer", api)
	}
	if rules := (Network{}).DNS(); rules != nil {
		t.Errorf("DNS without ports is %+v, want no rule", rules)
	}
	if rules := (Network{}).DNSOverUDP(); rules != nil {
		t.Errorf("DNS over UDP without ports is %+v, want no rule", rules)
	}
	if rules := (Network{}).ManagementAPI(); rules != nil {
		t.Errorf("the management API without ports is %+v, want no rule", rules)
	}
}
