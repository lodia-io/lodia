// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
)

func TestAnEtcdIsAtRestOnlyWhileEveryMemberServesTheClusterOnRecord(t *testing.T) {
	const members = 3
	in := etcd.Inputs{
		ControlPlane: &lodiav1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "e2e-records"},
			Spec:       lodiav1alpha1.ControlPlaneSpec{HighAvailability: lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}},
		},
		Class: &lodiav1alpha1.DatastoreClass{
			ObjectMeta: metav1.ObjectMeta{Name: "fast", Generation: 1},
			Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi")}},
		},
		Generation: 1,
	}
	record := func(change func(*etcd.Records)) func(*testing.T, *appsv1.StatefulSet) {
		return func(t *testing.T, set *appsv1.StatefulSet) {
			records, err := etcd.RecordsOf(set)
			if err != nil {
				t.Fatal(err)
			}
			change(&records)
			if err := records.Write(set); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, c := range []struct {
		name    string
		older   bool
		serve   []etcdtest.Option
		change  func(*testing.T, *appsv1.StatefulSet)
		members int
		want    string
	}{
		{"at rest", false, nil, nil, members, ""},
		{"asked for another number", false, nil, nil, 1, "want 1"},
		{"a member is down", false, []etcdtest.Option{etcdtest.Down(2)}, nil, members, "2 ready"},
		{"the quorum is lost", false, []etcdtest.Option{etcdtest.QuorumLost()}, nil, members, "0 ready"},
		{"a pod is of an older template", true, []etcdtest.Option{etcdtest.Rolling(1)}, nil, members, "2 pods on revision"},
		{"the status is behind the spec", false, nil, func(_ *testing.T, set *appsv1.StatefulSet) { set.Generation++ }, members, "generation 1 observed 0"},
		{"no cluster is on record", false, nil, record(func(r *etcd.Records) { r.Formed = nil }), members, "no cluster is on record"},
		{"the record cannot be read", false, nil, func(_ *testing.T, set *appsv1.StatefulSet) { set.Annotations[lodiav1alpha1.EtcdFormedAnnotation] = "{" }, members, lodiav1alpha1.EtcdFormedAnnotation},
		{"no birth is on record", false, nil, record(func(r *etcd.Records) { r.Born = nil }), members, "no cluster is on record"},
		{"another cluster answers", false, nil, record(func(r *etcd.Records) { r.Says.Cluster = new(r.Formed.Cluster + 1) }), members, "another cluster answers"},
		{"the members' controller waits", false, nil, record(func(r *etcd.Records) { r.Says.Waits = "a person" }), members, "waits: StatefulSet"},
		{"a voter is left without a pod", false, nil, record(func(r *etcd.Records) {
			r.Formed.Voters = append(r.Formed.Voters, etcd.Voter{Name: "dev-etcd-3", ID: 1})
		}), members, "4 members vote"},
		{"a member says nothing yet", false, nil, record(func(r *etcd.Records) { r.Says.Members = r.Says.Members[:2] }), members, "2 say something"},
		{"a member has another ID than its voter", false, nil, record(func(r *etcd.Records) { r.Formed.Voters[1].ID++ }), members, "member 1 is not"},
		{"a pod is ready and its member does not serve", false, nil, record(func(r *etcd.Records) { r.Says.Members[2].Serves = false }), members, "member 2 is not"},
		{"a member served on an older template", false, nil, record(func(r *etcd.Records) { r.Says.Members[0].Revision = "dev-etcd-older" }), members, "member 0 is not"},
	} {
		t.Run(c.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, lodiav1alpha1.AddToScheme} {
				if err := add(scheme); err != nil {
					t.Fatal(err)
				}
			}
			k8s := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.StatefulSet{}, &corev1.Pod{}).Build()
			in := in
			serve := func(options ...etcdtest.Option) {
				t.Helper()
				if _, err := etcdtest.Apply(t.Context(), k8s, in); err != nil {
					t.Fatal(err)
				}
				if err := etcdtest.Serve(t.Context(), k8s, "team-a", "dev", options...); err != nil {
					t.Fatal(err)
				}
			}
			if serve(); c.older {
				in.Generation++
			}
			serve(c.serve...)
			set := &appsv1.StatefulSet{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: "team-a", Name: contract.EtcdName("dev")}, set); err != nil {
				t.Fatal(err)
			}
			if c.change != nil {
				c.change(t, set)
			}
			_, err := etcdAtRest(set, c.members)
			if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Errorf("it is answered %v, want %q", err, c.want)
			}
		})
	}
}
