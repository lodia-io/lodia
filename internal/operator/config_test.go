// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/operator"
)

func load(t *testing.T, content string) (operator.Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return operator.LoadConfig(path)
}

var semantic = func() conversion.Equalities {
	e := equality.Semantic.Copy()
	if err := e.AddFunc(func(a, b netip.Prefix) bool { return a == b }); err != nil {
		panic(err)
	}
	return e
}()

func seconds(s float64) metav1.Duration {
	return metav1.Duration{Duration: time.Duration(s * float64(time.Second))}
}

func TestWithoutAFileTheDefaultsApply(t *testing.T) {
	got, err := operator.LoadConfig("")
	if want := operator.DefaultConfig(); err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("LoadConfig(\"\") is %+v, %v, want %+v", got, err, want)
	}
}

func TestTheChartsValuesAreTheDefaults(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "charts", "lodia", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Health      operator.HealthConfig      `json:"health"`
		Fleet       operator.FleetConfig       `json:"fleet"`
		Controllers operator.ControllersConfig `json:"controllers"`
		Network     egress.Network             `json:"network"`
		Defaults    operator.DefaultsConfig    `json:"defaults"`
		Discovery   operator.DiscoveryConfig   `json:"discovery"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	if want := operator.DefaultConfig().Health; values.Health != want {
		t.Errorf("the chart's health values are %+v, want the operator's defaults %+v", values.Health, want)
	}
	if want := operator.DefaultConfig().Fleet; values.Fleet != want {
		t.Errorf("the chart's fleet values are %+v, want the operator's defaults %+v", values.Fleet, want)
	}
	if want := operator.DefaultConfig().Controllers; values.Controllers != want {
		t.Errorf("the chart's controllers values are %+v, want the operator's defaults %+v", values.Controllers, want)
	}
	if want := operator.DefaultConfig().Network; !semantic.DeepEqual(values.Network, want) {
		t.Errorf("the chart's network values are %+v, want the operator's defaults %+v", values.Network, want)
	}
	if want := operator.DefaultConfig().Defaults; !semantic.DeepEqual(values.Defaults, want) {
		t.Errorf("the chart's defaults values are %+v, want the operator's defaults %+v", values.Defaults, want)
	}
	if want := operator.DefaultConfig().Discovery; values.Discovery != want {
		t.Errorf("the chart's discovery url and namespace are %+v, want the operator's defaults %+v", values.Discovery, want)
	}
	fromChart, compiled := revisionInputs(), revisionInputs()
	fromChart.Config, compiled.Config = operator.DefaultConfig(), operator.DefaultConfig()
	fromChart.Config.Network, fromChart.Config.Defaults = values.Network, values.Defaults
	if a, b := revisionOf(t, fromChart), revisionOf(t, compiled); a != b {
		t.Errorf("the chart's network and defaults values give the revision %q, the operator's defaults %q", a, b)
	}
}

func TestEachControllersConcurrentSyncsComeFromItsKey(t *testing.T) {
	names := []string{"kubeconfigRequest", "componentCredential", datastore.BackupName, "backupRehearsal", "datastoreSample", "datastoreSpace", "datastoreEncryption", "controlPlane", tenant.Name, health.Name, "healthNodes", "rehearsal"}
	var content strings.Builder
	content.WriteString("controllers:\n")
	for i, name := range names {
		fmt.Fprintf(&content, "  %s:\n    concurrentSyncs: %d\n", name, 11+i)
	}
	got, err := load(t, content.String())
	if err != nil {
		t.Fatal(err)
	}
	c := got.Controllers
	for i, field := range []operator.ControllerConfig{c.KubeconfigRequest, c.ComponentCredential, c.Backup, c.BackupRehearsal, c.DatastoreSample, c.DatastoreSpace, c.DatastoreEncryption, c.ControlPlane, c.Tenant, c.Health, c.HealthNodes, c.Rehearsal} {
		if field.ConcurrentSyncs != 11+i {
			t.Errorf("controllers.%s.concurrentSyncs is %d, want %d", names[i], field.ConcurrentSyncs, 11+i)
		}
	}
	got, err = load(t, "controllers:\n  health:\n    concurrentSyncs: 30\n  controlPlane: {}\n")
	want := operator.DefaultConfig()
	want.Controllers.Health.ConcurrentSyncs = 30
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("a file that sets health's concurrentSyncs alone gives %+v, %v, want %+v", got, err, want)
	}
}

func TestAControllerWithoutConcurrentSyncsOrOfNoNameRefusesToStart(t *testing.T) {
	for _, c := range []struct{ name, content, refused string }{
		{"no concurrent syncs", "controllers:\n  healthNodes:\n    concurrentSyncs: 0\n", "controllers.healthNodes.concurrentSyncs"},
		{"fewer than none", "controllers:\n  tenant:\n    concurrentSyncs: -1\n", "controllers.tenant.concurrentSyncs"},
		{"a name no controller has", "controllers:\n  nodes:\n    concurrentSyncs: 10\n", `"controllers.nodes"`},
		{"a controller's name in place of its key", "controllers:\n  health-nodes:\n    concurrentSyncs: 10\n", `"controllers.health-nodes"`},
		{"a key beside concurrentSyncs", "controllers:\n  health:\n    workers: 10\n", `"controllers.health.workers"`},
		{"a key that differs from its controller's only in case", "controllers:\n  kubeconfigrequest:\n    concurrentSyncs: 7\n", `"controllers.kubeconfigrequest"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got, err := load(t, c.content); err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("LoadConfig returned %+v, %v, want an error that names %s", got, err, c.refused)
			}
		})
	}
}

func TestTheChartsGoMemLimitIsBetweenItsMemoryRequestAndLimit(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "charts", "lodia", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Resources  corev1.ResourceRequirements `json:"resources"`
		GoMemLimit string                      `json:"goMemLimit"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	units := map[string]int64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}
	number, unit := strings.TrimRightFunc(values.GoMemLimit, unicode.IsLetter), strings.TrimLeftFunc(values.GoMemLimit, unicode.IsDigit)
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || units[unit] == 0 {
		t.Fatalf("goMemLimit is %q, want a whole number of KiB, MiB, GiB or TiB, as the Go runtime reads it", values.GoMemLimit)
	}
	soft := n * units[unit]
	request, limit := values.Resources.Requests.Memory().Value(), values.Resources.Limits.Memory().Value()
	if request == 0 || soft < request || soft >= limit {
		t.Errorf("goMemLimit is %d bytes beside a memory request of %d and a limit of %d, want it at least the request and below the limit", soft, request, limit)
	}
}

func TestAMissingFileRefusesToStart(t *testing.T) {
	_, err := operator.LoadConfig(filepath.Join(t.TempDir(), "config.yaml"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("LoadConfig of a missing file returned %v, want an error that says it does not exist", err)
	}
}

func TestAFileKeepsTheDefaultsOfTheKeysItLeavesOut(t *testing.T) {
	for name, content := range map[string]string{"empty": "", "no keys": "health: {}\nfleet: {}\n"} {
		t.Run(name, func(t *testing.T) {
			got, err := load(t, content)
			if err != nil || !semantic.DeepEqual(got, operator.DefaultConfig()) {
				t.Errorf("a file with %s gives %+v, %v, want the defaults", name, got, err)
			}
		})
	}
	got, err := load(t, "health:\n  period: 4s\n")
	want := operator.DefaultConfig()
	want.Health.Period = seconds(4)
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("a file that sets only the period gives %+v, %v, want %+v", got, err, want)
	}
}

func TestTheMaxNodesComeFromTheFile(t *testing.T) {
	got, err := load(t, "health:\n  maxNodes: 120\n")
	want := operator.DefaultConfig()
	want.Health.MaxNodes = 120
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("a file that sets maxNodes to 120 gives %+v, %v, want %+v", got, err, want)
	}
	if got, err := load(t, ""); err != nil || got.Health.MaxNodes != 5000 {
		t.Errorf("a file without maxNodes gives %d, %v, want 5000", got.Health.MaxNodes, err)
	}
}

func TestAnUnknownKeyRefusesToStart(t *testing.T) {
	for _, c := range []struct{ name, content, key string }{
		{"a section no feature reads", "registry: mirror.example\n", `"registry"`},
		{"a key of the health section", "health:\n  perod: 5s\n", `"health.perod"`},
		{"a key of the health section that differs from one only in case", "health:\n  failurethreshold: 3\n", `"health.failurethreshold"`},
		{"a key beside the health section", "health:\n  period: 5s\ntenant:\n  applyInterval: 10m\n", `"tenant"`},
		{"a key of the fleet section", "fleet:\n  maxConcurrentRollout: 5\n", `"fleet.maxConcurrentRollout"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := load(t, c.content); err == nil || !strings.Contains(err.Error(), c.key) {
				t.Errorf("LoadConfig returned %v, want an error that names %s", err, c.key)
			}
		})
	}
}

func TestTheFleetLimitComesFromTheFileAndIsAtLeastOne(t *testing.T) {
	got, err := load(t, "fleet:\n  maxConcurrentRollouts: 2\n")
	want := operator.DefaultConfig()
	want.Fleet.MaxConcurrentRollouts = 2
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("a file that sets the fleet limit to 2 gives %+v, %v, want %+v", got, err, want)
	}
	for _, n := range []string{"0", "-1"} {
		if got, err := load(t, "fleet:\n  maxConcurrentRollouts: "+n+"\n"); err == nil || !strings.Contains(err.Error(), "fleet.maxConcurrentRollouts") {
			t.Errorf("a fleet limit of %s gives %+v, %v, want an error that names fleet.maxConcurrentRollouts", n, got, err)
		}
	}
}

func TestTheRehearsalsLimitComesFromTheFileAndZeroTurnsThemOff(t *testing.T) {
	for _, n := range []int{0, 2} {
		got, err := load(t, fmt.Sprintf("fleet:\n  maxConcurrentRehearsals: %d\n", n))
		want := operator.DefaultConfig()
		want.Fleet.MaxConcurrentRehearsals = n
		if err != nil || !semantic.DeepEqual(got, want) {
			t.Errorf("a file that sets the rehearsals' limit to %d gives %+v, %v, want %+v", n, got, err, want)
		}
	}
	if got, err := load(t, "fleet:\n  maxConcurrentRehearsals: -1\n"); err == nil || !strings.Contains(err.Error(), "fleet.maxConcurrentRehearsals") {
		t.Errorf("a rehearsals' limit of -1 gives %+v, %v, want an error that names fleet.maxConcurrentRehearsals", got, err)
	}
}

func TestTheRestoreRehearsalsLimitComesFromTheFileAndZeroTurnsThemOff(t *testing.T) {
	for _, n := range []int{0, 2} {
		got, err := load(t, fmt.Sprintf("fleet:\n  maxConcurrentRestoreRehearsals: %d\n", n))
		want := operator.DefaultConfig()
		want.Fleet.MaxConcurrentRestoreRehearsals = n
		if err != nil || !semantic.DeepEqual(got, want) {
			t.Errorf("a file that sets the restore rehearsals' limit to %d gives %+v, %v, want %+v", n, got, err, want)
		}
	}
	if got, err := load(t, "fleet:\n  maxConcurrentRestoreRehearsals: -1\n"); err == nil || !strings.Contains(err.Error(), "fleet.maxConcurrentRestoreRehearsals") {
		t.Errorf("a restore rehearsals' limit of -1 gives %+v, %v, want an error that names fleet.maxConcurrentRestoreRehearsals", got, err)
	}
}

func TestTheHealthSettingsAreCheckedBeforeTheManagerStarts(t *testing.T) {
	const (
		grace       = contract.NodeMonitorGracePeriod
		controllers = contract.ControllerManagerRenewDeadline + contract.ControllerManagerRetryPeriod
		renewals    = 10400 * time.Millisecond
		slack       = 10 * time.Second
	)
	period := 5 * time.Second
	edge := grace - period - renewals - controllers - slack
	if edge != 22600*time.Millisecond {
		t.Fatalf("the largest silentAfter at a period of 5s is %s, want 22.6s", edge)
	}
	for _, c := range []struct {
		name    string
		content string
		refused string
		holds   operator.Thousandths
	}{
		{name: "the defaults written out", content: "health:\n  period: 5s\n  failureThreshold: 3\n  silentAfter: 20s\n  nodeLeaseFailureFraction: 0.6\n  releaseAfter: 2m\n  maxNodes: 5000\n", holds: 600},

		{name: "a zero maxNodes", content: "health:\n  maxNodes: 0\n", refused: "health.maxNodes"},
		{name: "a negative maxNodes", content: "health:\n  maxNodes: -1\n", refused: "health.maxNodes"},
		{name: "one node", content: "health:\n  maxNodes: 1\n"},

		{name: "a zero period", content: "health:\n  period: 0s\n", refused: "health.period"},
		{name: "a negative period", content: "health:\n  period: -5s\n", refused: "health.period"},
		{name: "the shortest period that fits", content: "health:\n  period: 1ms\n"},
		{name: "a period that leaves no silentAfter, beside the default one", content: "health:\n  period: 10s\n", refused: "health.period is 10s, want less than 8.6s"},
		{name: "the same beside a silentAfter past one period and the renewals", content: "health:\n  period: 10s\n  silentAfter: 21s\n", refused: "health.period is 10s, want less than 8.6s"},
		{name: "the same beside a silentAfter within the grace period's margin", content: "health:\n  period: 10s\n  silentAfter: 17.6s\n", refused: "health.period is 10s, want less than 8.6s"},
		{name: "the shortest period that leaves none", content: "health:\n  period: 8.6s\n  silentAfter: 19s\n", refused: "health.period is 8.6s, want less than 8.6s"},
		{name: "a period just below it, beside the silentAfter that it leaves", content: "health:\n  period: 8.599s\n  silentAfter: 19s\n"},

		{name: "a zero releaseAfter", content: "health:\n  releaseAfter: 0s\n", refused: "health.releaseAfter"},
		{name: "a negative releaseAfter", content: "health:\n  releaseAfter: -1m\n", refused: "health.releaseAfter"},
		{name: "the shortest releaseAfter that fits", content: "health:\n  releaseAfter: 1ns\n"},

		{name: "zero failureThreshold", content: "health:\n  failureThreshold: 0\n", refused: "health.failureThreshold"},
		{name: "negative failureThreshold", content: "health:\n  failureThreshold: -1\n", refused: "health.failureThreshold"},
		{name: "a failure threshold of one", content: "health:\n  failureThreshold: 1\n"},

		{name: "a nodeLeaseFailureFraction of one half", content: "health:\n  nodeLeaseFailureFraction: 0.5\n", refused: "health.nodeLeaseFailureFraction"},
		{name: "a nodeLeaseFailureFraction that rounds down to one half", content: "health:\n  nodeLeaseFailureFraction: 0.5004\n", refused: "health.nodeLeaseFailureFraction"},
		{name: "a nodeLeaseFailureFraction below one half", content: "health:\n  nodeLeaseFailureFraction: 0.4996\n", refused: "health.nodeLeaseFailureFraction"},
		{name: "a zero nodeLeaseFailureFraction", content: "health:\n  nodeLeaseFailureFraction: 0\n", refused: "health.nodeLeaseFailureFraction"},
		{name: "a negative nodeLeaseFailureFraction", content: "health:\n  nodeLeaseFailureFraction: -0.6\n", refused: "health.nodeLeaseFailureFraction"},
		{name: "the least nodeLeaseFailureFraction above one half", content: "health:\n  nodeLeaseFailureFraction: 0.501\n", holds: 501},
		{name: "a nodeLeaseFailureFraction that rounds up above one half", content: "health:\n  nodeLeaseFailureFraction: 0.5006\n", holds: 501},
		{name: "a nodeLeaseFailureFraction of 1", content: "health:\n  nodeLeaseFailureFraction: 1\n", holds: 1000},
		{name: "a nodeLeaseFailureFraction that rounds down to 1", content: "health:\n  nodeLeaseFailureFraction: 1.0004\n", holds: 1000},
		{name: "a nodeLeaseFailureFraction above 1", content: "health:\n  nodeLeaseFailureFraction: 1.001\n", refused: "health.nodeLeaseFailureFraction is 1.001, want more than 0.5 and at most 1"},

		{name: "a silentAfter of one period and the renewals", content: "health:\n  silentAfter: 15.4s\n", refused: "health.silentAfter"},
		{name: "a silentAfter just above them", content: "health:\n  silentAfter: 15.401s\n"},
		{name: "the same at a period of 6s", content: "health:\n  period: 6s\n  silentAfter: 16.4s\n", refused: "health.silentAfter"},
		{name: "just above it at a period of 6s", content: "health:\n  period: 6s\n  silentAfter: 16.401s\n"},
		{name: "a zero silentAfter", content: "health:\n  silentAfter: 0s\n", refused: "health.silentAfter"},
		{name: "a silentAfter that with the period wraps past the longest duration", content: "health:\n  silentAfter: 2562047h47m16s\n", refused: "want at most 22.6s"},

		{name: "a margin of exactly the grace period", content: "health:\n  silentAfter: " + edge.String() + "\n"},
		{name: "a millisecond over the grace period", content: "health:\n  silentAfter: " + (edge + time.Millisecond).String() + "\n", refused: "want at most 22.6s"},
		{name: "a period that tips it over", content: "health:\n  period: 5.001s\n  silentAfter: " + edge.String() + "\n", refused: "want at most 22.599s"},
		{name: "a period that leaves it under", content: "health:\n  period: 4.999s\n  silentAfter: " + edge.String() + "\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := load(t, c.content)
			if c.refused != "" {
				if err == nil || !strings.Contains(err.Error(), c.refused) {
					t.Fatalf("LoadConfig returned %+v, %v, want an error that mentions %q", got, err, c.refused)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadConfig refused: %v", err)
			}
			if c.holds != 0 && got.Health.NodeLeaseFailureFraction != c.holds {
				t.Errorf("nodeLeaseFailureFraction is %d thousandths, want %d", got.Health.NodeLeaseFailureFraction, c.holds)
			}
		})
	}
}

func TestTheNetworkSectionComesFromTheFile(t *testing.T) {
	got, err := load(t, `network:
  dnsPorts: [53, 8053]
  blockCIDRs: [203.0.113.0/24, "2001:db8::/32"]
  storeEgress:
  - to:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: store
    ports:
    - protocol: TCP
      port: 7070
`)
	if err != nil {
		t.Fatal(err)
	}
	want := operator.DefaultConfig()
	want.Network.DNSPorts = []int32{53, 8053}
	want.Network.BlockCIDRs = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("2001:db8::/32")}
	want.Network.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{
		To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: "store"}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(7070))}},
	}}
	if !semantic.DeepEqual(got, want) {
		t.Errorf("the file gives %+v, want %+v", got.Network, want.Network)
	}
	if got, err := load(t, "network:\n  blockCIDRs: [0.0.0.0/0, \"::/0\"]\n"); err != nil || len(got.Network.BlockCIDRs) != 2 {
		t.Errorf("both families blocked give %+v, %v, want them accepted", got.Network.BlockCIDRs, err)
	}
	if got, err := load(t, "network:\n  blockCIDRs: [203.0.113.7/24, \"2001:db8::1/32\"]\n"); err != nil || len(got.Network.BlockCIDRs) != 2 {
		t.Errorf("blocked CIDRs with bits beyond their prefixes give %+v, %v, want them accepted", got.Network.BlockCIDRs, err)
	}
}

func TestANetworkSectionThatWouldCutOrOpenThePodsRefusesToStart(t *testing.T) {
	for _, c := range []struct{ name, content, refused string }{
		{"a key of the network section", "network:\n  dnsPort: [53]\n", `"network.dnsPort"`},
		{"a key of a rule", "network:\n  storeEgress:\n  - too: []\n", `"network.storeEgress[0].too"`},
		{"no DNS ports", "network:\n  dnsPorts: []\n", "network.dnsPorts"},
		{"no management API ports", "network:\n  managementAPIPorts: []\n", "network.managementAPIPorts"},
		{"an empty rule", "network:\n  apiServerEgress: [{}]\n", "network.apiServerEgress[0] would admit every address"},
		{"a rule of no peers and no ports", "network:\n  storeEgress:\n  - ports: [{port: 7070}]\n  - to: []\n    ports: []\n", "network.storeEgress[1] would admit every address"},
		{"a rule of no peer and a port without a number", "network:\n  apiServerEgress:\n  - ports: [{protocol: TCP}]\n", "network.apiServerEgress[0] would admit every address"},
		{"an empty blocked CIDR", "network:\n  blockCIDRs: [\"\"]\n", "network.blockCIDRs[0]"},
		{"a blocked CIDR that is none", "network:\n  blockCIDRs: [10.0.0.0]\n", "10.0.0.0"},
		{"an IPv4 /0 in apiServerEgress", "network:\n  apiServerEgress:\n  - to:\n    - ipBlock:\n        cidr: 0.0.0.0/0\n", "network.apiServerEgress[0].to[0].ipBlock.cidr is 0.0.0.0/0"},
		{"an IPv6 /0 in storeEgress", "network:\n  storeEgress:\n  - ports: [{port: 443}]\n  - to:\n    - podSelector: {}\n    - ipBlock:\n        cidr: ::/0\n", "network.storeEgress[1].to[1].ipBlock.cidr is ::/0"},
		{"a /0 with host bits", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: 10.0.0.0/0\n", "network.storeEgress[0].to[0].ipBlock.cidr is 10.0.0.0/0"},
		{"an except in apiServerEgress", "network:\n  apiServerEgress:\n  - to:\n    - ipBlock:\n        cidr: 10.0.0.0/8\n        except: [10.1.0.0/16]\n", "network.apiServerEgress[0].to[0].ipBlock.except"},
		{"an except in storeEgress", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: 10.0.0.0/8\n        except: [10.1.0.0/16]\n", "network.storeEgress[0].to[0].ipBlock.except"},
		{"a CIDR that is none in a rule", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: store\n", "network.storeEgress[0].to[0].ipBlock.cidr"},
		{"a blocked CIDR with a leading zero", "network:\n  blockCIDRs: [010.0.0.0/8]\n", "010.0.0.0/8"},
		{"an IPv4-mapped blocked CIDR", "network:\n  blockCIDRs: [\"::ffff:10.0.0.0/104\"]\n", "network.blockCIDRs[0] is ::ffff:10.0.0.0/104, an IPv4-mapped IPv6 prefix"},
		{"bits beyond the prefix in apiServerEgress", "network:\n  apiServerEgress:\n  - to:\n    - ipBlock:\n        cidr: 10.0.0.1/8\n", "network.apiServerEgress[0].to[0].ipBlock.cidr is 10.0.0.1/8, with bits set beyond its prefix length, which a management API server of 1.36 or later refuses in a NetworkPolicy: write 10.0.0.0/8"},
		{"a leading zero in apiServerEgress", "network:\n  apiServerEgress:\n  - to:\n    - ipBlock:\n        cidr: 10.0.0.0/08\n", "network.apiServerEgress[0].to[0].ipBlock.cidr"},
		{"an IPv4-mapped address in apiServerEgress", "network:\n  apiServerEgress:\n  - to:\n    - ipBlock:\n        cidr: \"::ffff:10.0.0.0/104\"\n", "network.apiServerEgress[0].to[0].ipBlock.cidr is ::ffff:10.0.0.0/104, an IPv4-mapped IPv6 address"},
		{"bits beyond the prefix in storeEgress", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: \"2001:db8::1/32\"\n", "network.storeEgress[0].to[0].ipBlock.cidr is 2001:db8::1/32, with bits set beyond its prefix length"},
		{"a leading zero in storeEgress", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: 010.0.0.0/8\n", "network.storeEgress[0].to[0].ipBlock.cidr"},
		{"an IPv4-mapped address in storeEgress", "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: \"::ffff:10.0.0.0/104\"\n", "network.storeEgress[0].to[0].ipBlock.cidr is ::ffff:10.0.0.0/104, an IPv4-mapped IPv6 address"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got, err := load(t, c.content); err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("LoadConfig returned %+v, %v, want an error that names %s", got.Network, err, c.refused)
			}
		})
	}
}

func TestARuleWithPortsAndNoPeerIsTheAdviceForEveryAddress(t *testing.T) {
	_, err := load(t, "network:\n  storeEgress:\n  - to:\n    - ipBlock:\n        cidr: 0.0.0.0/0\n")
	if err == nil || !strings.Contains(err.Error(), "leave the peer out and name ports") {
		t.Errorf("a /0 gives %v, want the advice of a rule with ports and no peer", err)
	}
}

func TestTheDefaultResourcesComeFromTheFileEntryByEntry(t *testing.T) {
	got, err := load(t, `defaults:
  resources:
    kube-apiserver:
      limits:
        memory: 8Gi
    kube-scheduler: null
`)
	if err != nil {
		t.Fatal(err)
	}
	want := operator.DefaultConfig()
	want.Defaults.Resources["kube-apiserver"] = lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("8Gi")}}
	want.Defaults.Resources["kube-scheduler"] = lodiav1alpha1.Resources{}
	if !semantic.DeepEqual(got.Defaults, want.Defaults) {
		t.Errorf("the file gives %+v, want %+v: an entry it names replaced whole, one set to null emptied, the others kept", got.Defaults, want.Defaults)
	}
	got, err = load(t, "defaults:\n  resources:\n    etcd:\n      requests:\n        memory: \"0\"\n      limits:\n        memory: null\n")
	request, requested := got.Defaults.Resources["etcd"].Requests[corev1.ResourceMemory]
	limit, limited := got.Defaults.Resources["etcd"].Limits[corev1.ResourceMemory]
	if err != nil || !requested || !request.IsZero() || !limited || !limit.IsZero() {
		t.Errorf("a zero request and a null limit give %+v, %v, want both accepted as zero", got.Defaults.Resources["etcd"], err)
	}
	got, err = load(t, "defaults:\n  resources:\n    etcd:\n      limits:\n        ephemeral-storage: 3Gi\n")
	storage, limited := got.Defaults.Resources["etcd"].Limits[corev1.ResourceEphemeralStorage]
	if err != nil || !limited || storage.Cmp(resource.MustParse("3Gi")) != 0 {
		t.Errorf("a limit of 3Gi on ephemeral storage gives %+v, %v, want it accepted", got.Defaults.Resources["etcd"], err)
	}
}

func TestDefaultResourcesThatPodsOrTheMergeWouldRefuseRefuseToStart(t *testing.T) {
	for _, c := range []struct{ name, entry, refused string }{
		{"claims", "claims: [{name: gpu}]", `"defaults.resources.etcd.claims"`},
		{"a misspelt key", "requets: {cpu: 1m}", `"defaults.resources.etcd.requets"`},
		{"a resource name", "requests: {nvidia.com/gpu: 1}", "defaults.resources.etcd.requests.nvidia.com/gpu: a control plane container takes cpu, memory and ephemeral-storage alone"},
		{"a negative request", "requests: {memory: -1Mi}", "defaults.resources.etcd.requests.memory is -1Mi: a quantity cannot be negative"},
		{"a negative limit", "limits: {memory: -1Mi}", "defaults.resources.etcd.limits.memory is -1Mi: a quantity cannot be negative"},
		{"a request above its limit", "requests: {memory: 2Gi}\n      limits: {memory: 1Gi}", "defaults.resources.etcd.requests.memory is 2Gi, above its limit of 1Gi"},
		{"a CPU limit", "limits: {cpu: \"2\"}", "defaults.resources.etcd.limits.cpu is set, and Lodia sets no CPU limits"},
		{"a zero ephemeral-storage limit", "limits: {ephemeral-storage: \"0\"}", "defaults.resources.etcd.limits.ephemeral-storage is zero"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got, err := load(t, "defaults:\n  resources:\n    etcd:\n      "+c.entry+"\n"); err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Errorf("LoadConfig returned %+v, %v, want an error that names %s", got.Defaults, err, c.refused)
			}
		})
	}
	if _, err := load(t, "defaults:\n  resources:\n    kube-schedular: {}\n"); err == nil || !strings.Contains(err.Error(), "defaults.resources.kube-schedular names no container") {
		t.Errorf("a misspelt container gives %v, want it refused", err)
	}
	if _, err := load(t, "defaults:\n  resource: {}\n"); err == nil || !strings.Contains(err.Error(), `"defaults.resource"`) {
		t.Errorf("a misspelt key of the defaults section gives %v, want it refused", err)
	}
}

func chartWithoutDependencies(t *testing.T) (helm, chart string) {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Fatal("helm is not on the PATH: the chart is rendered with it")
	}
	chart = filepath.Join(t.TempDir(), "lodia")
	if err := os.CopyFS(chart, os.DirFS(filepath.Join("..", "..", "charts", "lodia"))); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(chart, "charts")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(chart, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := yaml.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	delete(meta, "dependencies")
	if raw, err = yaml.Marshal(meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chart, "Chart.yaml"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return helm, chart
}

func loadThroughTheChart(t *testing.T, values string) (operator.Config, error) {
	t.Helper()
	out, err := rendered(t, values, "templates/configmap.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var configMap corev1.ConfigMap
	if err := yaml.Unmarshal(out, &configMap); err != nil {
		t.Fatal(err)
	}
	return load(t, configMap.Data["config.yaml"])
}

func TestTheChartRendersTheDefaultResourcesEntryByEntry(t *testing.T) {
	got, err := loadThroughTheChart(t, "defaults:\n  resources:\n    kube-apiserver:\n      limits: null\n    kube-scheduler: null\n")
	if err != nil {
		t.Fatal(err)
	}
	want := operator.DefaultConfig()
	want.Defaults.Resources["kube-apiserver"] = lodiav1alpha1.Resources{Requests: want.Defaults.Resources["kube-apiserver"].Requests}
	want.Defaults.Resources["kube-scheduler"] = lodiav1alpha1.Resources{}
	if !semantic.DeepEqual(got.Defaults, want.Defaults) {
		t.Errorf("the chart gives %+v, want %+v: kube-apiserver without a limit, kube-scheduler empty, the others as compiled", got.Defaults, want.Defaults)
	}
	got, err = loadThroughTheChart(t, "")
	if err != nil || !semantic.DeepEqual(got, operator.DefaultConfig()) {
		t.Errorf("the chart's own values give %+v, %v, want the compiled defaults", got, err)
	}
	fromChart, compiled := revisionInputs(), revisionInputs()
	fromChart.Config, compiled.Config = got, operator.DefaultConfig()
	if a, b := revisionOf(t, fromChart), revisionOf(t, compiled); a != b {
		t.Errorf("the chart's own values give the revision %q, the compiled defaults %q", a, b)
	}
	if _, err := loadThroughTheChart(t, "defaults:\n  resources:\n    kube-schedular:\n      requests:\n        cpu: 1m\n"); err == nil || !strings.Contains(err.Error(), "kube-schedular") {
		t.Errorf("a misspelt container through the chart gives %v, want it refused", err)
	}
	got, err = loadThroughTheChart(t, "health:\n  period: 4s\n  failureThreshold: 4\n  silentAfter: 19s\n  nodeLeaseFailureFraction: 0.7\n  releaseAfter: 3m\n  maxNodes: 120\nfleet:\n  maxConcurrentRollouts: 2\n  maxConcurrentRehearsals: 3\n  maxConcurrentRestoreRehearsals: 4\ncontrollers:\n  rehearsal:\n    concurrentSyncs: 17\n")
	want = operator.DefaultConfig()
	want.Health = operator.HealthConfig{Period: seconds(4), FailureThreshold: 4, SilentAfter: seconds(19), NodeLeaseFailureFraction: 700, ReleaseAfter: seconds(180), MaxNodes: 120}
	want.Fleet = operator.FleetConfig{MaxConcurrentRollouts: 2, MaxConcurrentRehearsals: 3, MaxConcurrentRestoreRehearsals: 4}
	want.Controllers.Rehearsal.ConcurrentSyncs = 17
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("the chart's health, fleet and controllers values give %+v, %v, want %+v", got, err, want)
	}
	got, err = loadThroughTheChart(t, "discovery:\n  url: https://oidc.example.com/lodia\n  namespace: lodia-oidc\n")
	if want := (operator.DiscoveryConfig{URL: "https://oidc.example.com/lodia", Namespace: "lodia-oidc"}); err != nil || got.Discovery != want {
		t.Errorf("the chart's discovery values give %+v, %v, want %+v", got.Discovery, err, want)
	}
}

func TestTheChartHandsItsNumbersOnAsWritten(t *testing.T) {
	got, err := loadThroughTheChart(t, "health: {maxNodes: null}\nfleet: {maxConcurrentRollouts: null, maxConcurrentRehearsals: null, maxConcurrentRestoreRehearsals: null}\ncontrollers: {health: {concurrentSyncs: null}}\n")
	if err != nil || !semantic.DeepEqual(got, operator.DefaultConfig()) {
		t.Errorf("numbers set to null give %+v, %v, want the defaults", got, err)
	}
	got, err = loadThroughTheChart(t, "fleet: {maxConcurrentRehearsals: 0, maxConcurrentRestoreRehearsals: 0}\n")
	want := operator.DefaultConfig()
	want.Fleet.MaxConcurrentRehearsals, want.Fleet.MaxConcurrentRestoreRehearsals = 0, 0
	if err != nil || !semantic.DeepEqual(got, want) {
		t.Errorf("rehearsals turned off through the chart give %+v, %v, want %+v", got, err, want)
	}
	for _, c := range []struct{ field, values string }{
		{"health.maxNodes", "health: {maxNodes: %s}"},
		{"fleet.maxConcurrentRollouts", "fleet: {maxConcurrentRollouts: %s}"},
		{"fleet.maxConcurrentRehearsals", "fleet: {maxConcurrentRehearsals: %s}"},
		{"fleet.maxConcurrentRestoreRehearsals", "fleet: {maxConcurrentRestoreRehearsals: %s}"},
		{"controllers.health.concurrentSyncs", "controllers: {health: {concurrentSyncs: %s}}"},
	} {
		for _, value := range []string{"five", "1.5", `"5"`} {
			if got, err := loadThroughTheChart(t, fmt.Sprintf(c.values, value)); err == nil || !strings.Contains(err.Error(), c.field) {
				t.Errorf("%s: %s through the chart gives %+v, %v, want a refusal that names it", c.field, value, got, err)
			}
		}
	}
}

func TestTheDiscoveryURLComesFromTheFileAndIsCheckedAtStart(t *testing.T) {
	got, err := load(t, "discovery:\n  url: https://oidc.example.com/lodia\n  namespace: lodia-oidc\n")
	if err != nil || got.Discovery != (operator.DiscoveryConfig{URL: "https://oidc.example.com/lodia", Namespace: "lodia-oidc"}) {
		t.Errorf("LoadConfig gives %+v, %v", got.Discovery, err)
	}
	got, err = load(t, "discovery:\n  url: \"\"\n  namespace: \"\"\n")
	if err != nil || got.Discovery.URL != "" {
		t.Errorf("without a URL LoadConfig gives %+v, %v, want no check of the namespace", got.Discovery, err)
	}
	for _, c := range []struct{ content, refused string }{
		{"discovery:\n  url: https://oidc.example.com:8443\n", "discovery.url"},
		{"discovery:\n  url: https://oidc.example.com/\n", "discovery.url"},
		{"discovery:\n  url: http://oidc.example.com\n", "discovery.url"},
		{"discovery:\n  url: https://oidc.example.com\n  namespace: \"\"\n", "discovery.namespace"},
		{"discovery:\n  url: https://oidc.example.com\n  namespace: Lodia_Discovery\n", "discovery.namespace"},
	} {
		if got, err := load(t, c.content); err == nil || !strings.Contains(err.Error(), c.refused) {
			t.Errorf("LoadConfig of %q gives %+v, %v, want a refusal naming %s", c.content, got.Discovery, err, c.refused)
		}
	}
}
