// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
)

func storeWith(t *testing.T, backup druidv1alpha1.BackupSpec, objects ...client.Object) (*etcddruid.Store, client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, druidv1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}, Spec: druidv1alpha1.EtcdSpec{Backup: backup}}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(append(objects, etcd)...).Build()
	store, err := (&etcddruid.Engine{}).Get(t.Context(), cl, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	return store, cl
}

func TestAChangeIsExpectedInTheStore(t *testing.T) {
	const form = "2006-01-02T15:04:05Z"
	for _, c := range []struct {
		name, from string
		period     time.Duration
		schedule   *string
		want       string
	}{
		{name: "by the third delta", from: "2026-12-16T10:00:00Z", period: 5 * time.Minute, schedule: new("0 0 * * *"), want: "2026-12-16T10:15:00Z"},
		{name: "a minute later at least", from: "2026-12-16T10:00:00Z", period: 10 * time.Second, want: "2026-12-16T10:01:00Z"},
		{name: "with a period of one second", from: "2026-12-16T10:00:00Z", period: time.Second, schedule: new("0 0 * * *"), want: "2026-12-16T10:01:00Z"},
		{name: "an hour after the next daily snapshot", from: "2026-12-16T10:00:00Z", schedule: new("30 2 * * *"), want: "2026-12-17T03:30:00Z"},
		{name: "a period under a second", from: "2026-12-16T10:00:00Z", period: 999 * time.Millisecond, schedule: new("30 2 * * *"), want: "2026-12-17T03:30:00Z"},
		{name: "an hour after the next working day's", from: "2026-12-18T10:00:00Z", schedule: new("0 0 * * 1-5"), want: "2026-12-21T01:00:00Z"},
		{name: "an hour after the next month's", from: "2026-12-16T10:00:00Z", schedule: new("0 0 1 * *"), want: "2027-01-01T01:00:00Z"},
		{name: "a minute before the schedule", from: "2026-12-16T23:59:00Z", schedule: new("0 0 * * *"), want: "2026-12-17T01:00:00Z"},
		{name: "a second less before it", from: "2026-12-16T23:59:01Z", schedule: new("0 0 * * *"), want: "2026-12-18T01:00:00Z"},
		{name: "a schedule that does not parse", from: "2026-12-16T10:00:00Z", schedule: new("0 0 32 * *"), want: "2026-12-17T11:00:00Z"},
		{name: "a schedule that never comes", from: "2026-12-16T10:00:00Z", schedule: new("0 0 30 2 *"), want: "2026-12-17T11:00:00Z"},
		{name: "no schedule", from: "2026-12-16T10:00:00Z", want: "2026-12-17T11:00:00Z"},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, _ := storeWith(t, druidv1alpha1.BackupSpec{DeltaSnapshotPeriod: &metav1.Duration{Duration: c.period}, FullSnapshotSchedule: c.schedule})
			from, err := time.Parse(form, c.from)
			if err != nil {
				t.Fatal(err)
			}

			got := store.Expected(from.In(time.FixedZone("east", 5*60*60)))

			if got := got.UTC().Format(form); got != c.want {
				t.Errorf("a change at %s is expected at %s, want %s", c.from, got, c.want)
			}
		})
	}
}

func TestTheNewestSnapshotIsTheLaterOfTheTwoLeases(t *testing.T) {
	created := metav1.NewTime(time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC))
	early, late := new(metav1.NewMicroTime(created.Add(time.Hour))), new(metav1.NewMicroTime(created.Add(2*time.Hour)))
	lease := func(name string, renewed *metav1.MicroTime, holder *string) client.Object {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-" + name, Namespace: "team-a", CreationTimestamp: created}, Spec: coordinationv1.LeaseSpec{RenewTime: renewed, HolderIdentity: holder}}
	}
	for _, c := range []struct {
		name   string
		leases []client.Object
		want   etcddruid.Saved
	}{
		{"no Lease", nil, etcddruid.Saved{}},
		{"the store's Leases, and nothing saved", []client.Object{lease("full-snap", nil, nil), lease("delta-snap", nil, nil)}, etcddruid.Saved{At: created.Time, None: true}},
		{"a full snapshot alone", []client.Object{lease("full-snap", early, new("7")), lease("delta-snap", nil, nil)}, etcddruid.Saved{At: early.Time, Revision: 7}},
		{"a delta since", []client.Object{lease("full-snap", early, new("7")), lease("delta-snap", late, new("12"))}, etcddruid.Saved{At: late.Time, Revision: 12}},
		{"a full snapshot since", []client.Object{lease("full-snap", late, new("20")), lease("delta-snap", early, new("12"))}, etcddruid.Saved{At: late.Time, Revision: 20}},
		{"a full snapshot, and a period without a delta since", []client.Object{lease("full-snap", early, new("20")), lease("delta-snap", late, new("12"))}, etcddruid.Saved{At: late.Time, Revision: 20}},
		{"holders that are no revisions", []client.Object{lease("full-snap", early, new("dev-etcd-0")), lease("delta-snap", late, new(""))}, etcddruid.Saved{At: late.Time}},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, cl := storeWith(t, druidv1alpha1.BackupSpec{}, c.leases...)

			got, err := (&etcddruid.Engine{}).Saved(t.Context(), cl, store)

			if err != nil || !got.At.Equal(c.want.At) || got.None != c.want.None || got.Revision != c.want.Revision {
				t.Errorf("the newest snapshot is %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}
