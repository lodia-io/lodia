// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

type placement struct {
	NodeSelector map[string]string   `json:"nodeSelector,omitempty"`
	Affinity     *corev1.Affinity    `json:"affinity,omitempty"`
	Tolerations  []corev1.Toleration `json:"tolerations,omitempty"`
}

func placementOf(pod corev1.PodSpec) placement {
	return placement{NodeSelector: pod.NodeSelector, Affinity: pod.Affinity, Tolerations: pod.Tolerations}
}

func rendered(t *testing.T, values string, templates ...string) ([]byte, error) {
	t.Helper()
	helm, chart := chartWithoutDependencies(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "values.yaml")
	if err := os.WriteFile(file, []byte(values), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"template", "lodia", chart, "--kubeconfig", filepath.Join(dir, "none"), "--namespace", "lodia-system", "--values", file}
	for _, template := range templates {
		args = append(args, "--show-only", template)
	}
	out, err := exec.CommandContext(t.Context(), helm, args...).Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		return nil, fmt.Errorf("render the chart: %w\n%s", err, exit.Stderr)
	}
	return out, err
}

func renderedPods(t *testing.T, values map[string]any) map[string]corev1.PodSpec {
	t.Helper()
	raw, err := yaml.Marshal(values)
	if err != nil {
		t.Fatal(err)
	}
	out, err := rendered(t, string(raw), "templates/deployment.yaml", "templates/discovery.yaml")
	if err != nil {
		t.Fatal(err)
	}
	pods := map[string]corev1.PodSpec{}
	reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(out)))
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return pods
		}
		if err != nil {
			t.Fatal(err)
		}
		var kind metav1.TypeMeta
		if err := yaml.Unmarshal(doc, &kind); err != nil {
			t.Fatal(err)
		}
		if kind.Kind != "Deployment" {
			continue
		}
		var deployment appsv1.Deployment
		if err := yaml.UnmarshalStrict(doc, &deployment); err != nil {
			t.Fatal(err)
		}
		pods[deployment.Name] = deployment.Spec.Template.Spec
	}
}

func TestThePodsOfTheOperatorAndTheDiscoveryServerTakeTheirPlacementAsWritten(t *testing.T) {
	operatorWants := placement{
		NodeSelector: map[string]string{"example.com/tier": "control-plane"},
		Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
				{Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpIn, Values: []string{"master-1"}},
			}}},
		}}},
		Tolerations: []corev1.Toleration{{Key: "node-role.kubernetes.io/control-plane", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
	}
	discoveryWants := placement{
		NodeSelector: map[string]string{"example.com/tier": "edge"},
		Affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
			Weight: 100,
			PodAffinityTerm: corev1.PodAffinityTerm{
				TopologyKey:   "topology.kubernetes.io/zone",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "lodia-discovery"}},
			},
		}}}},
		Tolerations: []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "edge", Effect: corev1.TaintEffectNoSchedule}},
	}
	pods := renderedPods(t, map[string]any{
		"nodeSelector": operatorWants.NodeSelector,
		"affinity":     operatorWants.Affinity,
		"tolerations":  operatorWants.Tolerations,
		"discovery": map[string]any{
			"url":          "https://oidc.example.com/lodia",
			"nodeSelector": discoveryWants.NodeSelector,
			"affinity":     discoveryWants.Affinity,
			"tolerations":  discoveryWants.Tolerations,
		},
	})
	for name, want := range map[string]placement{"lodia": operatorWants, "lodia-discovery": discoveryWants} {
		pod, ok := pods[name]
		if !ok {
			t.Fatalf("the chart renders no Deployment %s", name)
		}
		if got := placementOf(pod); !equality.Semantic.DeepEqual(got, want) {
			t.Errorf("the pods of %s are placed by %+v, want %+v", name, got, want)
		}
	}
}

func TestWithoutPlacementValuesNeitherPodIsPlaced(t *testing.T) {
	pods := renderedPods(t, map[string]any{"discovery": map[string]any{"url": "https://oidc.example.com/lodia"}})
	for _, name := range []string{"lodia", "lodia-discovery"} {
		pod, ok := pods[name]
		if !ok {
			t.Fatalf("the chart renders no Deployment %s", name)
		}
		if got := placementOf(pod); got.NodeSelector != nil || got.Affinity != nil || got.Tolerations != nil {
			t.Errorf("the pods of %s are placed by %+v, want no placement", name, got)
		}
	}
}

func TestTheNewPodsOfARolloutSpreadAmongThemselves(t *testing.T) {
	pods := renderedPods(t, map[string]any{"discovery": map[string]any{"url": "https://oidc.example.com/lodia"}})
	for _, name := range []string{"lodia", "lodia-discovery"} {
		spread := pods[name].TopologySpreadConstraints
		if len(spread) != 1 || !slices.Equal(spread[0].MatchLabelKeys, []string{appsv1.DefaultDeploymentUniqueLabelKey}) {
			t.Errorf("the pods of %s are spread by %+v, want those of one ReplicaSet counted alone", name, spread)
		}
	}
}

func TestTheOperatorLogsAtInfoUntilAnotherLevelIsGiven(t *testing.T) {
	for want, values := range map[string]map[string]any{
		"--zap-log-level=info":  {},
		"--zap-log-level=debug": {"logLevel": "debug"},
		"--zap-log-level=error": {"logLevel": "error"},
	} {
		values["discovery"] = map[string]any{"url": "https://oidc.example.com/lodia"}
		if args := renderedPods(t, values)["lodia"].Containers[0].Args; !slices.Contains(args, want) {
			t.Errorf("the operator runs with %q, want %s", args, want)
		}
	}
}

func TestTheChartTakesNoLogLevelButItsThree(t *testing.T) {
	for _, level := range []string{"warn", "8", `"8"`, "null"} {
		out, err := rendered(t, "logLevel: "+level+"\n", "templates/deployment.yaml")
		if err == nil || !strings.Contains(err.Error(), "logLevel must be error, info or debug") {
			t.Errorf("with logLevel at %s the chart renders\n%s\n%v, want a refusal that names the levels", level, out, err)
		}
	}
}

func TestTheDiscoveryServersPolicyIsNotRenderedWithoutThePortsThatItOpens(t *testing.T) {
	for _, ports := range []string{"dnsPorts", "managementAPIPorts"} {
		for _, none := range []string{"null", "[]"} {
			out, err := rendered(t, "discovery: {url: https://oidc.example.com/lodia}\nnetwork: {"+ports+": "+none+"}\n", "templates/discovery.yaml")
			if err == nil || !strings.Contains(err.Error(), "network."+ports) {
				t.Errorf("with network.%s at %s the chart renders\n%s\n%v, want a refusal that names it", ports, none, out, err)
			}
		}
	}
}
