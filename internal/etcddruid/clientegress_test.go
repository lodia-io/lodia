// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"slices"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
)

func TestTheClientRuleSelectsTheMembersOfItsEtcdAlone(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(s).Build()
	pods := map[string]map[string]string{}
	for _, name := range []string{"dev", "other"} {
		if err := c.Create(t.Context(), &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: name + "-etcd", Namespace: "team-a", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: name}}}); err != nil {
			t.Fatal(err)
		}
		member, err := druidtest.MemberPod(t.Context(), c, "team-a", name, 0)
		if err != nil {
			t.Fatal(err)
		}
		pods[name+" member"] = member.Labels
		pods[name+" rehearsal of a restore"] = map[string]string{lodiav1alpha1.ControlPlaneLabel: name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent, contract.RehearsalLabel: contract.RestoreRehearsal}
		pods[name+" rehearsal of a minor step"] = map[string]string{lodiav1alpha1.ControlPlaneLabel: name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}
	}
	selector := labels.SelectorFromSet(etcddruid.ClientEgress(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}).To[0].PodSelector.MatchLabels)
	var selected []string
	for name, podLabels := range pods {
		if selector.Matches(labels.Set(podLabels)) {
			selected = append(selected, name)
		}
	}
	if !slices.Equal(selected, []string{"dev member"}) {
		t.Errorf("the rule selects the pods of %v, want the member of dev alone", selected)
	}
}
