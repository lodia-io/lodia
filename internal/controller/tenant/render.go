// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"text/template"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/versions"
)

// apiserverProxyClientSecret is what manifests/apiserver-proxy.yaml mounts.
const apiserverProxyClientSecret = "apiserver-proxy-client"

// configHashAnnotation rolls a workload of readAtStart when its ConfigMap changes.
const configHashAnnotation = "lodia.io/config-hash"

// readAtStart has, by id, the ConfigMap that the pods of a workload read as they start and never again.
// Of these workloads, kube-proxy exits only on a write or a rename of its config.conf
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-proxy/app/options.go#L294-L313),
// and the kubelet swaps a symlink to a new directory
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/util/atomic_writer.go#L97-L140).
// The agent makes its client of the kubeconfig once
// (https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.35.0/cmd/agent/app/server.go#L146-L166).
var readAtStart = map[entry]entry{
	{Group: "apps", Kind: "DaemonSet", Namespace: metav1.NamespaceSystem, Name: "kube-proxy"}:          {Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "kube-proxy"},
	{Group: "apps", Kind: "DaemonSet", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"}:  {Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent-kubeconfig"},
	{Group: "apps", Kind: "Deployment", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"}: {Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent-kubeconfig"},
}

// namingInCluster name status.endpoint.inCluster alone.
var namingInCluster = []entry{
	{Version: "v1", Kind: "Endpoints", Namespace: metav1.NamespaceDefault, Name: "kubernetes"},
	{Group: "discovery.k8s.io", Version: "v1", Kind: "EndpointSlice", Namespace: metav1.NamespaceDefault, Name: "kubernetes"},
}

// namingEndpoint are all the objects that name status.endpoint.
var namingEndpoint = append([]entry{
	{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespacePublic, Name: "cluster-info"},
	{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "kubeadm-config"},
	{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "kube-proxy"},
	{Group: "apps", Version: "v1", Kind: "DaemonSet", Namespace: metav1.NamespaceSystem, Name: "kube-proxy"},
	{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent-kubeconfig"},
	{Group: "apps", Version: "v1", Kind: "DaemonSet", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"},
	{Group: "apps", Version: "v1", Kind: "Deployment", Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"},
	{Group: "apps", Version: "v1", Kind: "DaemonSet", Namespace: metav1.NamespaceSystem, Name: "apiserver-proxy"},
}, namingInCluster...)

// goingWithAddons names the objects that a person can keep in place of Lodia's by disabling an addon.
var goingWithAddons = []string{"coredns", "kube-dns", "kube-proxy", "kubeadm:node-proxier", "system:coredns"}

// rendersEndpoint says whether every object that names endpoint holds it.
// Those that name inCluster alone hold it already where the previous report has the same, since a report moves only once all of them are applied.
func rendersEndpoint(objects []*unstructured.Unstructured, applied []entry, previous, endpoint lodiav1alpha1.EndpointStatus) bool {
	for _, obj := range objects {
		if e := entryOf(obj); contains(namingEndpoint, e) && !contains(applied, e) && (previous.InCluster != endpoint.InCluster || !contains(namingInCluster, e)) {
			return false
		}
	}
	return true
}

//go:embed manifests/*.yaml
var manifests embed.FS

var templates = template.Must(template.New("").Funcs(template.FuncMap{
	"indent": func(n int, s string) string {
		pad := strings.Repeat(" ", n)
		return pad + strings.ReplaceAll(strings.TrimSuffix(s, "\n"), "\n", "\n"+pad)
	},
	"quote": func(s string) (string, error) {
		quoted, err := json.Marshal(s)
		return string(quoted), err
	},
}).ParseFS(manifests, "manifests/*.yaml"))

type values struct {
	Name, Version, Domain    string
	Server, Endpoint         string
	ClusterInfo              string
	ServiceSubnet, PodSubnet string
	DNSIP                    string
	KubeProxyImage           string
	ProxyMode, ProxyHealthz  string
	ConntrackMaxPerCore      *int32
	CoreDNSImage             string
	CoreDNSReplicas          int32
	ForwardZones             []lodiav1alpha1.ForwardZone
	AgentImage               string
	KonnectivityHost         string
	KonnectivityPort         int32
	InClusterHost            string
	InClusterPort            int32
	AddressType              string
	AgentDeployment          bool
	AgentReplicas            int32
	NodeProxy, Tunnel        bool
	ExecImage                string
	ProxyListen              string
	ProxyUpstream            string
	ViewersGroup             string
	tunnelCert, tunnelKey    []byte
	kubeProxy, coreDNS       bool
}

func waitsFor(cp *lodiav1alpha1.ControlPlane) (string, string) {
	switch endpoint := cp.Status.Endpoint; {
	case cp.Status.Target == nil || cp.Status.Target.Version == "":
		return lodiav1alpha1.ReasonWaitingForTarget, "status.target has no version"
	case cp.Status.Target.OperatorRevision == "":
		return lodiav1alpha1.ReasonWaitingForTarget, "status.target has no operatorRevision"
	case endpoint == (lodiav1alpha1.EndpointStatus{}):
		return lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint is not published"
	case cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && endpoint.Tunnel == (lodiav1alpha1.HostPort{}):
		return lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint has no tunnel"
	}
	return "", ""
}

// newValues needs what waitsFor waits for.
// In place of values it returns a message where the running operator does not know the oldest version that runs.
func newValues(cp *lodiav1alpha1.ControlPlane, clusterCA []byte) (*values, string, error) {
	endpoint := cp.Status.Endpoint
	oldest, ok := versions.Oldest(runningVersions(cp)...)
	var images versions.Images
	if ok {
		images, ok = versions.For(oldest)
	}
	if !ok {
		return nil, fmt.Sprintf("the oldest version the components run, %q, is not a version Lodia runs", oldest), nil
	}
	inCluster, err := netip.ParseAddr(endpoint.InCluster.Host)
	if err != nil {
		return nil, "", err
	}
	addressType := discoveryv1.AddressTypeIPv4
	if inCluster.Is6() {
		addressType = discoveryv1.AddressTypeIPv6
	}
	v := &values{
		Name:             cp.Name,
		Version:          oldest,
		Domain:           string(cp.Spec.Networking.ClusterDomain),
		Endpoint:         net.JoinHostPort(endpoint.APIServer.Host, strconv.Itoa(int(endpoint.APIServer.Port))),
		KonnectivityHost: endpoint.Konnectivity.Host,
		KonnectivityPort: endpoint.Konnectivity.Port,
		InClusterHost:    inCluster.String(),
		InClusterPort:    endpoint.InCluster.Port,
		AddressType:      string(addressType),
		KubeProxyImage:   images.KubeProxy,
		ProxyMode:        "iptables",
		ProxyHealthz:     "127.0.0.1:10256",
		CoreDNSImage:     images.CoreDNS,
		CoreDNSReplicas:  2,
		AgentImage:       images.KonnectivityAgent,
		AgentReplicas:    1,
		ViewersGroup:     lodiav1alpha1.KubeconfigViewersGroup,
		kubeProxy:        true,
		coreDNS:          true,
	}
	if v.Domain == "" {
		v.Domain = "cluster.local"
	}
	v.Server = "https://" + v.Endpoint
	if cp.Spec.Endpoint.NodeProxy() {
		v.NodeProxy = true
		v.ProxyListen = net.JoinHostPort(v.InClusterHost, strconv.Itoa(int(endpoint.InCluster.Port)))
		v.ProxyUpstream = v.Endpoint
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		v.Tunnel = true
		v.ProxyUpstream = net.JoinHostPort(endpoint.Tunnel.Host, strconv.Itoa(int(endpoint.Tunnel.Port)))
	}
	var services, pods []string
	for _, cidr := range cp.Spec.Networking.ServiceCIDRs {
		services = append(services, string(cidr))
	}
	for _, cidr := range cp.Spec.Networking.PodCIDRs {
		pods = append(pods, string(cidr))
	}
	v.ServiceSubnet, v.PodSubnet = strings.Join(services, ","), strings.Join(pods, ",")
	dns, err := tenthAddress(services[0])
	if err != nil {
		return nil, "", err
	}
	v.DNSIP = dns.String()
	if addons := cp.Spec.Addons; addons != nil {
		if p := addons.KubeProxy; p != nil {
			v.kubeProxy = p.Enabled == nil || *p.Enabled
			if p.Mode != "" {
				v.ProxyMode = string(p.Mode)
			}
			if p.HealthzBindAddress != "" {
				v.ProxyHealthz = p.HealthzBindAddress
			}
			if p.Conntrack != nil {
				v.ConntrackMaxPerCore = p.Conntrack.MaxPerCore
			}
		}
		if d := addons.CoreDNS; d != nil {
			v.coreDNS = d.Enabled == nil || *d.Enabled
			if d.Replicas != 0 {
				v.CoreDNSReplicas = d.Replicas
			}
			// CoreDNS asks the first forward that holds a name, so a zone stands before its parent
			// (https://github.com/coredns/coredns/blob/v1.15.0/plugin/forward/README.md#examples).
			v.ForwardZones = slices.SortedFunc(slices.Values(d.ForwardZones), func(a, b lodiav1alpha1.ForwardZone) int {
				return cmp.Or(strings.Count(string(b.Zone), ".")-strings.Count(string(a.Zone), "."), strings.Compare(string(a.Zone), string(b.Zone)))
			})
		}
		if k := addons.Konnectivity; k != nil {
			v.AgentImage = versions.PinKonnectivity(images, k.Version).KonnectivityAgent
			if a := k.Agent; a != nil && a.Mode == "Deployment" {
				v.AgentDeployment = true
				if a.Replicas != 0 {
					v.AgentReplicas = a.Replicas
				}
			}
		}
	}
	info, err := clientcmd.Write(clientcmdapi.Config{Clusters: map[string]*clientcmdapi.Cluster{"": {Server: v.Server, CertificateAuthorityData: clusterCA}}})
	if err != nil {
		return nil, "", err
	}
	v.ClusterInfo = string(info)
	return v, "", nil
}

func reported(cp *lodiav1alpha1.ControlPlane) [3]string {
	var out [3]string
	if c := cp.Status.Components; c != nil {
		for i, s := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
			out[i] = s.Version
		}
	}
	return out
}

// runningVersions takes the target for a component without a report: it has had no full rollout, and so cannot have stayed behind.
func runningVersions(cp *lodiav1alpha1.ControlPlane) []string {
	out := reported(cp)
	for i := range out {
		if out[i] == "" {
			out[i] = cp.Status.Target.Version
		}
	}
	return out[:]
}

// tenthAddress is CoreDNS's ClusterIP, as kubeadm takes it
// (kubernetes@v1.35.0 cmd/kubeadm/app/constants/constants.go, GetDNSIP).
func tenthAddress(cidr string) (netip.Addr, error) {
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return netip.Addr{}, err
	}
	addr := prefix.Masked().Addr()
	for range 10 {
		addr = addr.Next()
	}
	return addr, nil
}

func render(v *values) ([]*unstructured.Unstructured, error) {
	files := []string{"bootstrap.yaml", "endpoints.yaml", "konnectivity.yaml", "viewer.yaml"}
	if v.kubeProxy {
		files = append(files, "kube-proxy.yaml")
	}
	if v.coreDNS {
		files = append(files, "coredns.yaml")
	}
	if v.NodeProxy {
		files = append(files, "apiserver-proxy.yaml")
	}
	var objects []*unstructured.Unstructured
	for _, file := range files {
		var b bytes.Buffer
		if err := templates.ExecuteTemplate(&b, file, v); err != nil {
			return nil, err
		}
		docs := utilyaml.NewYAMLReader(bufio.NewReader(&b))
		for {
			doc, err := docs.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("%s: %w", file, err)
			}
			obj := &unstructured.Unstructured{}
			if err := yaml.Unmarshal(doc, &obj.Object); err != nil {
				return nil, fmt.Errorf("%s: %w", file, err)
			}
			if len(obj.Object) == 0 {
				continue
			}
			labels := obj.GetLabels()
			if labels == nil {
				labels = map[string]string{}
			}
			labels[lodiav1alpha1.ManagedByLabel] = lodiav1alpha1.ManagedBy
			obj.SetLabels(labels)
			objects = append(objects, obj)
		}
	}
	if err := hashFiles(objects); err != nil {
		return nil, err
	}
	if v.Tunnel {
		objects = append(objects, apiserverProxyClient(v.tunnelCert, v.tunnelKey))
	}
	return objects, nil
}

// hashFiles has each workload of readAtStart name the hash of its ConfigMap, where the render has one.
func hashFiles(objects []*unstructured.Unstructured) error {
	rendered := map[entry]*unstructured.Unstructured{}
	for _, obj := range objects {
		rendered[entryOf(obj).id()] = obj
	}
	for id, file := range readAtStart {
		workload, config := rendered[id], rendered[file]
		if workload == nil || config == nil {
			continue
		}
		data, err := json.Marshal(config.Object["data"])
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		if err := unstructured.SetNestedField(workload.Object, hex.EncodeToString(sum[:]), "spec", "template", "metadata", "annotations", configHashAnnotation); err != nil {
			return err
		}
	}
	return nil
}

// withoutHash is a workload whose pods may start on another ConfigMap than that of its render.
func withoutHash(obj *unstructured.Unstructured) *unstructured.Unstructured {
	obj = obj.DeepCopy()
	unstructured.RemoveNestedField(obj.Object, "spec", "template", "metadata", "annotations", configHashAnnotation)
	return obj
}

// apiserverProxyClient is the whole Secret for both of its writers, render and deliverTunnelClient.
// They share a field manager, so that an apply without a field would remove it, and one without type would be refused.
func apiserverProxyClient(cert, key []byte) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      apiserverProxyClientSecret,
			"namespace": metav1.NamespaceSystem,
			"labels":    map[string]any{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy},
		},
		"type": string(corev1.SecretTypeTLS),
		"data": map[string]any{
			corev1.TLSCertKey:       base64.StdEncoding.EncodeToString(cert),
			corev1.TLSPrivateKeyKey: base64.StdEncoding.EncodeToString(key),
		},
	}}
}
