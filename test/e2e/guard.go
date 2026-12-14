// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package e2e is Lodia's end-to-end suite, behind the build tag e2e.
// It runs only against a cluster that it is given by name (docs/decisions/e2e-on-a-named-cluster.md).
package e2e

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"k8s.io/client-go/tools/clientcmd"
)

// ContextPrefix is what kind puts before the name of a cluster, and then how the names that make e2e gives begin.
const ContextPrefix = "kind-lodia-e2e"

// helmKubePrefix begins the variables that helm lays over its --kubeconfig
// (https://github.com/helm/helm/blob/v4.3.1/pkg/cli/environment.go#L102-L109).
const helmKubePrefix = "HELM_KUBE"

// noKubeconfig takes the current context away from a command that is not given the cluster's kubeconfig, and that would then use it, as hydrophone does
// (https://github.com/kubernetes-sigs/hydrophone/blob/v0.8.0/pkg/types/flags.go#L161-L174).
const noKubeconfig = "/nonexistent"

// RequireNamedCluster refuses every cluster but the suite's own, and once it has that one it hides the current context from the process.
func RequireNamedCluster(path string) error {
	if path == "" {
		return errors.New("E2E_KUBECONFIG is not set: the e2e suite runs only against a cluster named on the command line; make e2e creates one")
	}
	if names := helmKubeVariables(); len(names) > 0 {
		return fmt.Errorf("the environment sets %s: helm lays its HELM_KUBE variables over --kubeconfig, so the chart would reach a cluster other than the one %s names", strings.Join(names, ", "), path)
	}
	cfg, err := clientcmd.LoadFromFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if len(cfg.Contexts) != 1 {
		return fmt.Errorf("%s has %d contexts; the e2e suite needs exactly one", path, len(cfg.Contexts))
	}
	if _, ok := cfg.Contexts[cfg.CurrentContext]; !ok {
		return fmt.Errorf("%s: current context %q does not exist", path, cfg.CurrentContext)
	}
	if !strings.HasPrefix(cfg.CurrentContext, ContextPrefix) {
		return fmt.Errorf("context %q does not start with %q: the e2e suite runs only against its own kind cluster", cfg.CurrentContext, ContextPrefix)
	}
	return os.Setenv(clientcmd.RecommendedConfigPathEnvVar, noKubeconfig)
}

func kindCluster(kubeconfig string) (string, error) {
	cfg, err := clientcmd.LoadFromFile(kubeconfig)
	if err != nil {
		return "", err
	}
	return strings.TrimPrefix(cfg.CurrentContext, "kind-"), nil
}

func helmKubeVariables() []string {
	var names []string
	for _, kv := range os.Environ() {
		if name, value, _ := strings.Cut(kv, "="); strings.HasPrefix(name, helmKubePrefix) && value != "" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}
