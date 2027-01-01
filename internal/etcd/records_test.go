// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
)

func annotated(annotations map[string]string) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Annotations: annotations}}
}

func TestARecordThatCannotBeReadIsAnErrorThatNamesItsKey(t *testing.T) {
	for _, value := range []string{``, `empty`, `null`, `[]`, `{}`, `{"from":"empty"`, `{"from":""}`, `{"from":"Empty"}`, `{"From":"empty"}`, `{"from":"snapshot"}`, `{"from":"empty","from":"empty"}`} {
		birth, err := etcd.BirthOf(annotated(map[string]string{lodiav1alpha1.EtcdBirthAnnotation: value}))
		if birth != nil || err == nil || !strings.Contains(err.Error(), "lodia.io/etcd-birth") || !strings.Contains(err.Error(), "dev-etcd") {
			t.Errorf("the birth %s is read as %+v: %v, want an error that names the key and the StatefulSet", value, birth, err)
		}
	}
	for _, annotations := range []map[string]string{nil, {lodiav1alpha1.EtcdMembersAnnotation: ""}, {lodiav1alpha1.EtcdMembersAnnotation: "2"}, {lodiav1alpha1.EtcdMembersAnnotation: "03"}, {lodiav1alpha1.EtcdMembersAnnotation: "three"}} {
		members, err := etcd.WantedMembers(annotated(annotations))
		if members != 0 || err == nil || !strings.Contains(err.Error(), "lodia.io/etcd-members") || !strings.Contains(err.Error(), "dev-etcd") {
			t.Errorf("the members of %v are read as %d: %v, want an error that names the key and the StatefulSet", annotations, members, err)
		}
	}
}

func TestTheErrorOfARecordReadsTheSameFromEveryProcess(t *testing.T) {
	birth := func(set *appsv1.StatefulSet) error { _, err := etcd.BirthOf(set); return err }
	members := func(set *appsv1.StatefulSet) error { _, err := etcd.WantedMembers(set); return err }
	for _, c := range []struct {
		key, value string
		read       func(*appsv1.StatefulSet) error
		want       string
	}{
		{"lodia.io/etcd-birth", `empty`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{"from":1}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `null`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{"from":null}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{"from":""}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{"From":"empty"}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: it is not a JSON object with one string as "from"`},
		{"lodia.io/etcd-birth", `{"from":"snapshot"}`, birth, `read the annotation lodia.io/etcd-birth of StatefulSet dev-etcd: from is "snapshot", which this version does not know`},
		{"lodia.io/etcd-members", `three`, members, `read the annotation lodia.io/etcd-members of StatefulSet dev-etcd: "three" is neither 1 nor 3`},
	} {
		if err := c.read(annotated(map[string]string{c.key: c.value})); err == nil || err.Error() != c.want {
			t.Errorf("%s: %s is read with the error\n%v\nwant\n%s", c.key, c.value, err, c.want)
		}
	}
}

func TestABirthIsReadPastTheFieldsOfALaterVersion(t *testing.T) {
	birth, err := etcd.BirthOf(annotated(map[string]string{lodiav1alpha1.EtcdBirthAnnotation: `{"from":"empty","later":{"a":1}}`}))
	if err != nil || birth == nil || birth.From != "empty" {
		t.Errorf("the birth is read as %+v: %v, want one from empty", birth, err)
	}
	if birth, err := etcd.BirthOf(annotated(nil)); birth != nil || err != nil {
		t.Errorf("without the annotation the birth is %+v: %v, want none", birth, err)
	}
}
