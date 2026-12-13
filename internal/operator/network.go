// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"
	"fmt"
	"slices"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/egress"
)

// TryNetwork sends every rule of network in one NetworkPolicy by dry run. A
// value that the management API server refuses then stops the start, and not
// the next pass of every tenant. It returns the name of a webhook that takes no
// dry run, which is no verdict.
func TryNetwork(ctx context.Context, cfg *rest.Config, namespace string, network egress.Network) (string, error) {
	c, err := client.New(cfg, client.Options{Scheme: Scheme()})
	if err != nil {
		return "", err
	}
	policy := &networkingv1.NetworkPolicy{
		// Under a fixed name a policy of somebody else's could answer AlreadyExists.
		ObjectMeta: metav1.ObjectMeta{GenerateName: "lodia-network-", Namespace: namespace},
		Spec: networkingv1.NetworkPolicySpec{
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress:      slices.Concat(network.DNS(), network.ManagementAPI(), network.Public(), network.APIServerEgress, network.StoreEgress),
		},
	}
	err = c.Create(ctx, policy, client.DryRunAll)
	switch webhook := apistatus.DryRunUnsupported(err); {
	case err == nil:
		return "", nil
	case webhook != "":
		return webhook, nil
	case apistatus.Refused(err):
		return "", fmt.Errorf("the management API server refuses a NetworkPolicy of the rules the configuration's network section gives every control plane: %w", err)
	default:
		return "", fmt.Errorf("send the rules of the configuration's network section by dry run: %w", err)
	}
}
