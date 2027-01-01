// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	etcdobjects "go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

func TestNoSecretNameOfOneControlPlaneIsAnothers(t *testing.T) {
	suffixes := append([]string{string(lodiav1alpha1.EtcdBackupSecret)}, names(true)...)
	for _, role := range contract.EtcdCertificateRoles() {
		suffixes = append(suffixes, "etcd-"+string(role)+"-1", "etcd-"+string(role)+"-12")
	}
	for _, a := range suffixes {
		for _, b := range suffixes {
			if prefix, ok := strings.CutSuffix(a, "-"+b); ok {
				t.Errorf("<n>-%s of a ControlPlane <n> is also <n>-%s-%s of a ControlPlane <n>-%s", a, prefix, b, prefix)
			}
		}
	}
}

func gatewayControlPlane() *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev"},
		Spec:       lodiav1alpha1.ControlPlaneSpec{Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{ParentRef: lodiav1alpha1.ParentReference{Name: "tenants", Namespace: "gateway", SectionName: "tls"}}}},
	}
}

func TestTheTunnelsNameBelongsToGatewayModeOnly(t *testing.T) {
	if want, got := append(names(false), "tunnel-serving"), names(true); !slices.Equal(want, got) {
		t.Errorf("a ControlPlane has the names %v, one behind a Gateway %v: they differ by more than the tunnel's", names(false), got)
	}
	for mode, endpoint := range map[string]lodiav1alpha1.Endpoint{
		"nodePort":     {NodePort: &lodiav1alpha1.NodePortEndpoint{}},
		"loadBalancer": {LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
	} {
		other := &tenant{cp: &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}, Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: endpoint}}}
		if _, ok := other.reserved("dev-tunnel-serving"); ok {
			t.Errorf("%s reserves dev-tunnel-serving", mode)
		}
	}
	own := &tenant{cp: gatewayControlPlane()}
	if _, ok := own.reserved("dev-tunnel-serving"); !ok {
		t.Error("gateway does not reserve dev-tunnel-serving")
	}
	if _, ok := own.reserved("prod-tunnel-serving"); ok {
		t.Error("gateway reserves another ControlPlane's prod-tunnel-serving")
	}
}

func TestReservedNames(t *testing.T) {
	tn := &tenant{cp: &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}}
	for _, c := range []struct {
		name       string
		reserved   bool
		generation int
	}{
		{"dev-client-ca", true, 0},
		{"dev-encryption-config", true, 0},
		{"dev-etcd-ca", true, 0},
		{"dev-etcd-ca-1", true, 1},
		{"dev-etcd-backup-restore-12", true, 12},
		{"dev-etcd-ca-01", false, 0},
		{"dev-etcd-ca-0", false, 0},
		{"dev-etcd-ca-x", false, 0},
		{"dev-etcd-backup", false, 0},
		{"dev-client-ca-bundle", false, 0},
		{"prod-client-ca", false, 0},
	} {
		if g, ok := tn.reserved(c.name); ok != c.reserved || g != c.generation {
			t.Errorf("%s: reserved %t in generation %d, want %t in %d", c.name, ok, g, c.reserved, c.generation)
		}
	}
}

func TestEtcdsCertificatesNameWhateverTheRenderHasThemDialledBy(t *testing.T) {
	for _, members := range []int32{1, 3} {
		t.Run(fmt.Sprintf("members=%d", members), func(t *testing.T) {
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
			set, err := etcdobjects.StatefulSet(etcdobjects.Inputs{ControlPlane: cp, Class: &lodiav1alpha1.DatastoreClass{}, Generation: 1, Members: members})
			if err != nil {
				t.Fatal(err)
			}
			hosts := map[contract.EtcdCertificateRole][]string{}
			for _, service := range etcdobjects.Services(cp) {
				hosts[contract.EtcdServerRole] = append(hosts[contract.EtcdServerRole], service.Name)
			}
			addresses := strings.Split(etcdobjects.Servers(cp), ",")
			for ordinal := range int(members) {
				for _, argument := range set.Spec.Template.Spec.Containers[0].Command {
					_, value, _ := strings.Cut(strings.ReplaceAll(argument, "$(POD_NAME)", contract.EtcdPodName(cp.Name, ordinal)), "=")
					addresses = append(addresses, strings.Split(value, ",")...)
				}
			}
			for _, address := range addresses {
				u, err := url.Parse(address)
				if err != nil || u.Scheme != "https" || u.Hostname() == "0.0.0.0" {
					continue
				}
				role := contract.EtcdServerRole
				if u.Port() == strconv.Itoa(etcdpage.PortPeers) {
					role = contract.EtcdPeerRole
				}
				hosts[role] = append(hosts[role], u.Hostname())
			}
			if got := len(hosts[contract.EtcdPeerRole]); got != int(members) {
				t.Fatalf("the render advertises %d addresses to peers, want one of each of %d members", got, members)
			}
			for _, p := range (&tenant{cp: cp}).etcdProfiles() {
				certificate := x509.Certificate{DNSNames: p.profile.DNSNames, IPAddresses: p.profile.IPAddresses}
				for _, host := range hosts[p.role] {
					forms := []string{host}
					if net.ParseIP(host) == nil {
						name, _, _ := strings.Cut(host, "."+cp.Namespace+".svc")
						forms = []string{name, name + "." + cp.Namespace, name + "." + cp.Namespace + ".svc", name + "." + cp.Namespace + ".svc.cluster.local"}
					}
					for _, form := range forms {
						if err := certificate.VerifyHostname(form); err != nil {
							t.Errorf("the %s certificate: %v", p.role, err)
						}
					}
				}
			}
		})
	}
}
