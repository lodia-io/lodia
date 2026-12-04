// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	"go.lodia.io/lodia/internal/contract"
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
}

// ControllersConfig holds each controller's settings, by the controller's
// name.
type ControllersConfig struct {
	PKI               ControllerConfig `json:"pki"`
	KubeconfigRequest ControllerConfig `json:"kubeconfigrequest"`
	Datastore         ControllerConfig `json:"datastore"`
	Backup            ControllerConfig `json:"backup"`
	DatastoreSample   ControllerConfig `json:"datastore-sample"`
	Lifecycle         ControllerConfig `json:"lifecycle"`
	Tenant            ControllerConfig `json:"tenant"`
	Health            ControllerConfig `json:"health"`
	HealthNodes       ControllerConfig `json:"health-nodes"`
	Workloads         ControllerConfig `json:"workloads"`
	Rehearsal         ControllerConfig `json:"rehearsal"`
}

// ControllerConfig holds a controller's concurrent reconciles.
type ControllerConfig struct {
	Workers int `json:"workers"`
}

// FleetConfig holds the fleet limit and the rehearsals' own.
type FleetConfig struct {
	MaxConcurrentRollouts   int `json:"maxConcurrentRollouts"`
	MaxConcurrentRehearsals int `json:"maxConcurrentRehearsals"`
}

// HealthConfig holds Health's settings.
type HealthConfig struct {
	Period              metav1.Duration `json:"period"`
	FailuresBeforeFalse int             `json:"failuresBeforeFalse"`
	SilentAfter         metav1.Duration `json:"silentAfter"`
	HoldFraction        Thousandths     `json:"holdFraction"`
	ReleaseAfter        metav1.Duration `json:"releaseAfter"`
	MaxNodes            int             `json:"maxNodes"`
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
			Period:              metav1.Duration{Duration: 5 * time.Second},
			FailuresBeforeFalse: 3,
			SilentAfter:         metav1.Duration{Duration: 20 * time.Second},
			HoldFraction:        600,
			ReleaseAfter:        metav1.Duration{Duration: 2 * time.Minute},
			MaxNodes:            5000,
		},
		Fleet: FleetConfig{MaxConcurrentRollouts: 5, MaxConcurrentRehearsals: 5},
		Controllers: ControllersConfig{
			PKI: ControllerConfig{10}, KubeconfigRequest: ControllerConfig{10}, Datastore: ControllerConfig{10}, Backup: ControllerConfig{10},
			DatastoreSample: ControllerConfig{10}, Lifecycle: ControllerConfig{10}, Tenant: ControllerConfig{10}, Health: ControllerConfig{100},
			HealthNodes: ControllerConfig{100}, Workloads: ControllerConfig{10}, Rehearsal: ControllerConfig{10},
		},
		Network: egress.Default(),
	}
}

// LoadConfig reads the file at path, strictly, over the defaults, and checks
// the result. An empty path gives the defaults.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read the configuration: %w", err)
		}
		if err := yaml.UnmarshalStrict(raw, &cfg); err != nil {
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
	return cfg, nil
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
	for i, prefix := range n.BlockedCIDRs {
		if !prefix.IsValid() {
			return fmt.Errorf("network.blockedCIDRs[%d] is empty, want a CIDR", i)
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
				}
			}
		}
	}
	return nil
}

func (c ControllersConfig) validate() error {
	controllers := reflect.ValueOf(c)
	for i := range controllers.NumField() {
		name, _, _ := strings.Cut(controllers.Type().Field(i).Tag.Get("json"), ",")
		if n := controllers.Field(i).Interface().(ControllerConfig).Workers; n < 1 {
			return fmt.Errorf("controllers.%s.workers is %d, want at least 1", name, n)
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
	case h.FailuresBeforeFalse <= 0:
		return fmt.Errorf("health.failuresBeforeFalse is %d, want a positive number", h.FailuresBeforeFalse)
	case h.MaxNodes <= 0:
		return fmt.Errorf("health.maxNodes is %d, want a positive number: with none Lodia counts no tenant's nodes", h.MaxNodes)
	case h.HoldFraction <= 500 || h.HoldFraction > 1000:
		return fmt.Errorf("health.holdFraction is %d thousandths, want more than 500 and at most 1000: one dead machine of two must not start a hold", h.HoldFraction)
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
