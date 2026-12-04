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

// TryNetwork sends one NetworkPolicy that holds every rule network gives the
// control planes' policies to namespace by server-side dry run, so that a
// value the management API server refuses stops the start, not every
// tenant's next pass, and the API server is the one judge of what it admits.
// It is created under a generated name, which no policy someone else named
// can answer with AlreadyExists. A webhook that cannot take a dry run gives no
// verdict: TryNetwork returns its name and no error.
func TryNetwork(ctx context.Context, cfg *rest.Config, namespace string, network egress.Network) (string, error) {
	c, err := client.New(cfg, client.Options{Scheme: Scheme()})
	if err != nil {
		return "", err
	}
	policy := &networkingv1.NetworkPolicy{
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
