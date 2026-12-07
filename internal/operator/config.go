// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	sigsjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/egress"
)

const (
	// renewalSpread is how long after the first silent node's last renewal
	// the last one's can come: a kubelet renews its Lease every quarter of
	// its 40 s duration, with up to 4% jitter, so 10 s + 0.4 s
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubelet/kubelet.go#L1155-L1165,
	// https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubelet/apis/config/v1beta1/defaults.go#L150,
	// https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/component-helpers/apimachinery/lease/controller.go#L153).
	renewalSpread = 10*time.Second + 400*time.Millisecond

	// holdSlack is what the margin of docs/decisions/controller-manager-hold.md
	// keeps for a delay in Health's queue, in the API or in a failover of the
	// operator.
	holdSlack = 10 * time.Second
)

// Config is the operator's configuration file, read with --config. It holds
// only the sections some feature reads; a key outside them refuses to start.
type Config struct {
	Health      HealthConfig      `json:"health"`
	Fleet       FleetConfig       `json:"fleet"`
	Controllers ControllersConfig `json:"controllers"`
	Network     egress.Network    `json:"network"`
	Defaults    DefaultsConfig    `json:"defaults"`
	Discovery   DiscoveryConfig   `json:"discovery"`
}

// DiscoveryConfig holds where the public discovery of the ServiceAccount
// issuers of the ControlPlanes under discovery: Public is published.
type DiscoveryConfig struct {
	// URL is the public base URL each such ControlPlane's issuer is
	// <url>/<metadata.uid> under; empty, no ControlPlane publishes.
	URL string `json:"url"`
	// Namespace holds the discovery documents and their server.
	Namespace string `json:"namespace"`
}

// DefaultsConfig holds what every control plane runs with where its own
// objects set nothing.
type DefaultsConfig struct {
	// Resources are the requests and limits of each container named in
	// contract.ResourceContainers, which a ControlPlane's and a
	// DatastoreClass's resources merge over by resource name. An entry a file
	// names replaces the compiled one whole.
	Resources map[string]lodiav1alpha1.Resources `json:"resources"`
}

// ControllersConfig holds each controller's settings, under a key in
// camelCase that names the controller.
type ControllersConfig struct {
	PKI               ControllerConfig `json:"pki"`
	KubeconfigRequest ControllerConfig `json:"kubeconfigRequest"`
	Datastore         ControllerConfig `json:"datastore"`
	Backup            ControllerConfig `json:"backup"`
	DatastoreSample   ControllerConfig `json:"datastoreSample"`
	Lifecycle         ControllerConfig `json:"lifecycle"`
	Tenant            ControllerConfig `json:"tenant"`
	Health            ControllerConfig `json:"health"`
	HealthNodes       ControllerConfig `json:"healthNodes"`
	Workloads         ControllerConfig `json:"workloads"`
	Rehearsal         ControllerConfig `json:"rehearsal"`
}

// ControllerConfig holds a controller's concurrent reconciles.
type ControllerConfig struct {
	ConcurrentSyncs int `json:"concurrentSyncs"`
}

// FleetConfig holds the fleet limit and the rehearsals' own.
type FleetConfig struct {
	MaxConcurrentRollouts   int `json:"maxConcurrentRollouts"`
	MaxConcurrentRehearsals int `json:"maxConcurrentRehearsals"`
}

// HealthConfig holds Health's settings.
type HealthConfig struct {
	Period                   metav1.Duration `json:"period"`
	FailureThreshold         int             `json:"failureThreshold"`
	SilentAfter              metav1.Duration `json:"silentAfter"`
	NodeLeaseFailureFraction Thousandths     `json:"nodeLeaseFailureFraction"`
	ReleaseAfter             metav1.Duration `json:"releaseAfter"`
	MaxNodes                 int             `json:"maxNodes"`
}

// Thousandths is a fraction held as a whole number of thousandths, rounded
// from the value in the file, so that the checks and the share they guard
// compare the same integer.
type Thousandths int

func (t *Thousandths) UnmarshalJSON(data []byte) error {
	var fraction float64
	if err := json.Unmarshal(data, &fraction); err != nil {
		return err
	}
	*t = Thousandths(math.Round(fraction * 1000))
	return nil
}

// DefaultConfig is what the operator runs with when it is given no file, and
// for every key a file leaves out.
func DefaultConfig() Config {
	return Config{
		Health: HealthConfig{
			Period:                   metav1.Duration{Duration: 5 * time.Second},
			FailureThreshold:         3,
			SilentAfter:              metav1.Duration{Duration: 20 * time.Second},
			NodeLeaseFailureFraction: 600,
			ReleaseAfter:             metav1.Duration{Duration: 2 * time.Minute},
			MaxNodes:                 5000,
		},
		Fleet: FleetConfig{MaxConcurrentRollouts: 5, MaxConcurrentRehearsals: 5},
		Controllers: ControllersConfig{
			PKI: ControllerConfig{10}, KubeconfigRequest: ControllerConfig{10}, Datastore: ControllerConfig{10}, Backup: ControllerConfig{10},
			DatastoreSample: ControllerConfig{10}, Lifecycle: ControllerConfig{10}, Tenant: ControllerConfig{10}, Health: ControllerConfig{100},
			HealthNodes: ControllerConfig{100}, Workloads: ControllerConfig{10}, Rehearsal: ControllerConfig{10},
		},
		Network: egress.Default(),
		Defaults: DefaultsConfig{Resources: map[string]lodiav1alpha1.Resources{
			lodiav1alpha1.APIServerComponent:         figures("100m", "256Mi", "8Gi"),
			lodiav1alpha1.ControllerManagerComponent: figures("50m", "64Mi", "4Gi"),
			lodiav1alpha1.SchedulerComponent:         figures("20m", "32Mi", "512Mi"),
			"konnectivity-server":                    figures("20m", "32Mi", "128Mi"),
			"lodia-tunnel":                           figures("10m", "32Mi", "512Mi"),
			"lodia-signer":                           figures("10m", "16Mi", "32Mi"),
			"konnectivity-gate":                      figures("10m", "16Mi", "32Mi"),
			lodiav1alpha1.AuditContainer:             {Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("20m"), corev1.ResourceMemory: resource.MustParse("16Mi"), corev1.ResourceEphemeralStorage: resource.MustParse("3Gi")}, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("32Mi")}},
			contract.EtcdResources:                   figures("50m", "128Mi", "8Gi"),
			contract.BackupRestoreResources:          figures("50m", "128Mi", "8Gi"),
		}},
		Discovery: DiscoveryConfig{Namespace: "lodia-discovery"},
	}
}

func figures(cpu, memory, memoryLimit string) lodiav1alpha1.Resources {
	return lodiav1alpha1.Resources{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memoryLimit)},
	}
}

// LoadConfig reads the file at path over the defaults, strictly and with each
// key matched in case, as Kubernetes decodes an object and sigs.k8s.io/yaml's
// UnmarshalStrict does not, and checks the result. An empty path gives the
// defaults.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read the configuration: %w", err)
		}
		data, err := yaml.YAMLToJSONStrict(raw)
		if err != nil {
			return Config{}, fmt.Errorf("decode %s: %w", path, err)
		}
		strict, err := sigsjson.UnmarshalStrict(data, &cfg)
		if err == nil {
			err = errors.Join(strict...)
		}
		if err != nil {
			return Config{}, fmt.Errorf("decode %s: %w", path, err)
		}
	}
	if err := cfg.Health.validate(); err != nil {
		return Config{}, err
	}
	if n := cfg.Fleet.MaxConcurrentRollouts; n < 1 {
		return Config{}, fmt.Errorf("fleet.maxConcurrentRollouts is %d, want at least 1: with none no change Lodia starts ever rolls", n)
	}
	if n := cfg.Fleet.MaxConcurrentRehearsals; n < 0 {
		return Config{}, fmt.Errorf("fleet.maxConcurrentRehearsals is %d, want 0, which turns rehearsals off, or more", n)
	}
	if err := cfg.Controllers.validate(); err != nil {
		return Config{}, err
	}
	if err := validateNetwork(cfg.Network); err != nil {
		return Config{}, err
	}
	if err := validateResources(cfg.Defaults.Resources); err != nil {
		return Config{}, err
	}
	if err := cfg.Discovery.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (d DiscoveryConfig) validate() error {
	if d.URL == "" {
		return nil
	}
	if err := discovery.ValidateURL(d.URL); err != nil {
		return fmt.Errorf("discovery.url %q is no public base URL: %w", d.URL, err)
	}
	if errs := validation.IsDNS1123Label(d.Namespace); len(errs) > 0 {
		return fmt.Errorf("discovery.namespace %q is no namespace name: %s", d.Namespace, strings.Join(errs, "; "))
	}
	return nil
}

// validateResources refuses what a ControlPlane's resources refuse, a CPU
// limit, which a ControlPlane's CPU request would drop under the merge by
// name, and a zero ephemeral-storage limit, at which the kubelet would evict
// every pod of the container. A request needs no limit here: a platform may
// leave a container without one.
func validateResources(defaults map[string]lodiav1alpha1.Resources) error {
	for _, container := range slices.Sorted(maps.Keys(defaults)) {
		if !slices.Contains(contract.ResourceContainers(), container) {
			return fmt.Errorf("defaults.resources.%s names no container, want one of %s", container, strings.Join(contract.ResourceContainers(), ", "))
		}
		figures := defaults[container]
		for _, list := range []struct {
			name      string
			resources corev1.ResourceList
		}{{"requests", figures.Requests}, {"limits", figures.Limits}} {
			for _, name := range slices.Sorted(maps.Keys(list.resources)) {
				field := fmt.Sprintf("defaults.resources.%s.%s.%s", container, list.name, name)
				quantity := list.resources[name]
				switch {
				case name != corev1.ResourceCPU && name != corev1.ResourceMemory && name != corev1.ResourceEphemeralStorage:
					return fmt.Errorf("%s: a control plane container takes cpu, memory and ephemeral-storage alone", field)
				case quantity.Sign() < 0:
					return fmt.Errorf("%s is %s: a quantity cannot be negative", field, quantity.String())
				case list.name == "limits" && name == corev1.ResourceCPU:
					return fmt.Errorf("%s is set: Lodia sets no CPU limit: a ControlPlane that names a CPU request alone would drop it under the merge by name, and Go lowers GOMAXPROCS to it", field)
				case list.name == "limits" && name == corev1.ResourceEphemeralStorage && quantity.IsZero():
					return fmt.Errorf("%s is zero: the kubelet evicts a pod whose use passes its limit, so every pod of the container would be evicted", field)
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(figures.Requests)) {
			request := figures.Requests[name]
			if limit, ok := figures.Limits[name]; ok && request.Cmp(limit) > 0 {
				return fmt.Errorf("defaults.resources.%s.requests.%s is %s, above its limit %s: a request cannot exceed its limit", container, name, request.String(), limit.String())
			}
		}
	}
	return nil
}

// validateNetwork checks what the start's dry run cannot: a rule the API
// server admits that some engines would turn against the control plane, and
// a section that would cut every pod from DNS or etcd's from the management
// API.
func validateNetwork(n egress.Network) error {
	if len(n.DNSPorts) == 0 {
		return errors.New("network.dnsPorts is empty, want the target ports of the cluster's DNS: without one no control plane pod resolves a name")
	}
	if len(n.ManagementAPIPorts) == 0 {
		return errors.New("network.managementAPIPorts is empty, want the ports the management API server serves on: without one etcd's sidecar and the compaction Job cannot reach it")
	}
	for i, prefix := range n.BlockCIDRs {
		if !prefix.IsValid() {
			return fmt.Errorf("network.blockCIDRs[%d] is empty, want a CIDR", i)
		}
		if prefix.Addr().Is4In6() {
			return fmt.Errorf("network.blockCIDRs[%d] is %s, an IPv4-mapped IPv6 prefix: blocking it would leave IPv4-mapped prefixes in public networks, which name no address a packet carries; block the IPv4 range", i, prefix)
		}
	}
	for _, list := range []struct {
		name  string
		rules []networkingv1.NetworkPolicyEgressRule
	}{{"apiServerEgress", n.APIServerEgress}, {"storeEgress", n.StoreEgress}} {
		for i, rule := range list.rules {
			if len(rule.To) == 0 && (len(rule.Ports) == 0 || slices.ContainsFunc(rule.Ports, func(port networkingv1.NetworkPolicyPort) bool { return port.Port == nil })) {
				return fmt.Errorf("network.%s[%d] has no peer and no port, or an entry of ports without one, which would admit every address: name the peers the rule must reach, or a port in each entry of its ports", list.name, i)
			}
			for j, peer := range rule.To {
				if peer.IPBlock == nil {
					continue
				}
				field := fmt.Sprintf("network.%s[%d].to[%d].ipBlock", list.name, i, j)
				prefix, err := netip.ParsePrefix(peer.IPBlock.CIDR)
				switch {
				case err != nil:
					return fmt.Errorf("%s.cidr: %w", field, err)
				case prefix.Bits() == 0:
					return fmt.Errorf("%s.cidr is %s, which admits every address of its family, and on Cilium 1.17 and 1.18 in single-stack mode of both: name the prefixes the rule must reach, or give it ports and no peer, which admits any address on its ports", field, peer.IPBlock.CIDR)
				case len(peer.IPBlock.Except) > 0:
					return fmt.Errorf("%s.except is set, which the AWS network policy agent writes as a deny of the excepted range on every port, over the pod's rules by port, DNS's included: name the prefixes the rule must reach without one", field)
				case strictForm(prefix) != "":
					return fmt.Errorf("%s.cidr is %s, %s", field, peer.IPBlock.CIDR, strictForm(prefix))
				}
			}
		}
	}
	return nil
}

// strictForm says why a management API server of 1.36 or later, where
// StrictIPCIDRValidation is on, refuses prefix in a NetworkPolicy, and is
// empty when it admits it; netip refuses the third form, a leading zero, as it
// parses.
// @todo Drop once every minor Lodia supports for the management cluster has
// StrictIPCIDRValidation locked on: the start's dry run then refuses these
// forms itself.
func strictForm(prefix netip.Prefix) string {
	switch {
	case prefix.Addr().Is4In6():
		return "an IPv4-mapped IPv6 address, which a management API server of 1.36 or later refuses in a NetworkPolicy"
	case prefix != prefix.Masked():
		return fmt.Sprintf("with bits set beyond its prefix length, which a management API server of 1.36 or later refuses in a NetworkPolicy: write %s", prefix.Masked())
	}
	return ""
}

func (c ControllersConfig) validate() error {
	controllers := reflect.ValueOf(c)
	for i := range controllers.NumField() {
		name, _, _ := strings.Cut(controllers.Type().Field(i).Tag.Get("json"), ",")
		if n := controllers.Field(i).Interface().(ControllerConfig).ConcurrentSyncs; n < 1 {
			return fmt.Errorf("controllers.%s.concurrentSyncs is %d, want at least 1", name, n)
		}
	}
	return nil
}

func (h HealthConfig) validate() error {
	period, silentAfter := h.Period.Duration, h.SilentAfter.Duration
	switch {
	case period <= 0:
		return fmt.Errorf("health.period is %s, want a positive duration", period)
	case h.ReleaseAfter.Duration <= 0:
		return fmt.Errorf("health.releaseAfter is %s, want a positive duration", h.ReleaseAfter.Duration)
	case h.FailureThreshold <= 0:
		return fmt.Errorf("health.failureThreshold is %d, want a positive number", h.FailureThreshold)
	case h.MaxNodes <= 0:
		return fmt.Errorf("health.maxNodes is %d, want a positive number: with none Lodia counts no tenant's nodes", h.MaxNodes)
	case h.NodeLeaseFailureFraction <= 500 || h.NodeLeaseFailureFraction > 1000:
		return fmt.Errorf("health.nodeLeaseFailureFraction is %d thousandths, want more than 500 and at most 1000: one dead machine of two must not start a hold", h.NodeLeaseFailureFraction)
	case max(period, silentAfter) > contract.NodeMonitorGracePeriod:
		return fmt.Errorf("health.period %s and health.silentAfter %s must each fit the node monitor grace period %s", period, silentAfter, contract.NodeMonitorGracePeriod)
	case silentAfter <= renewalSpread+period:
		return fmt.Errorf("health.silentAfter is %s, want more than %s, the kubelets' renewals %s apart and one period, or a healthy node reads as silent", silentAfter, renewalSpread+period, renewalSpread)
	}
	hold := silentAfter + period + renewalSpread + contract.ControllerManagerRenewDeadline + contract.ControllerManagerRetryPeriod + holdSlack
	if hold > contract.NodeMonitorGracePeriod {
		return fmt.Errorf("health.silentAfter %s, health.period %s, the kubelets' renewals %s apart, the controller manager's renew deadline %s and retry period %s and %s of slack add up to %s, past the node monitor grace period %s: the first node could be marked before the controller manager exits",
			silentAfter, period, renewalSpread, contract.ControllerManagerRenewDeadline, contract.ControllerManagerRetryPeriod, holdSlack, hold, contract.NodeMonitorGracePeriod)
	}
	return nil
}
