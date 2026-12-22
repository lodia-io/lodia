// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	authenticationv1 "k8s.io/api/authentication/v1"
	flowcontrolv1 "k8s.io/api/flowcontrol/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

func TestTheFlowSchemaTakesTheOperatorsLeaseAlone(t *testing.T) {
	needsEnvtest(t)
	const release, ns = "system", "platform"
	objects, err := renderChart(t, release, ns)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(objects, func(obj *unstructured.Unstructured) bool { return obj.GetKind() == "FlowSchema" })
	if i < 0 {
		t.Fatal("the chart renders no FlowSchema")
	}
	schema := objects[i]
	if err := k8s.Create(context.Background(), schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := k8s.Delete(context.Background(), schema); err != nil {
			t.Error(err)
		}
	})

	httpClient, err := rest.HTTPClientFor(env.Config)
	if err != nil {
		t.Fatal(err)
	}
	server, _, err := rest.DefaultServerUrlFor(env.Config)
	if err != nil {
		t.Fatal(err)
	}
	takes := func(account, method, path string) (bool, error) {
		req, err := http.NewRequestWithContext(t.Context(), method, server.JoinPath(path).String(), nil)
		if err != nil {
			return false, err
		}
		req.Header.Set(authenticationv1.ImpersonateUserHeader, "system:serviceaccount:"+ns+":"+account)
		res, err := httpClient.Do(req)
		if err != nil {
			return false, err
		}
		uid := res.Header.Get(flowcontrolv1.ResponseHeaderMatchedFlowSchemaUID)
		if uid == "" {
			err = fmt.Errorf("the answer %s names no FlowSchema", res.Status)
		}
		return uid == string(schema.GetUID()), errors.Join(err, res.Body.Close())
	}
	const leases, lease = "/apis/coordination.k8s.io/v1/namespaces/" + ns + "/leases", "/lodia.io"
	eventually(t, func() error {
		taken, err := takes(release, http.MethodGet, leases+lease)
		if err == nil && !taken {
			err = errors.New("the operator's read of its lease never went by the chart's FlowSchema")
		}
		return err
	})
	for _, c := range []struct {
		name, account, method, path string
		want                        bool
	}{
		{"the operator creates its lease", release, http.MethodPost, leases, true},
		{"the operator renews its lease", release, http.MethodPut, leases + lease, true},
		{"the operator reads its ConfigMap", release, http.MethodGet, "/api/v1/namespaces/" + ns + "/configmaps/" + release + "-config", false},
		{"the operator reads a lease in a tenant's namespace", release, http.MethodGet, "/apis/coordination.k8s.io/v1/namespaces/team-a/leases/prod-eu-etcd-0", false},
		{"etcd-druid renews the operator's lease", "etcd-druid", http.MethodPut, leases + lease, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if taken, err := takes(c.account, c.method, c.path); err != nil || taken != c.want {
				t.Errorf("by the chart's FlowSchema: %t, want %t (%v)", taken, c.want, err)
			}
		})
	}
}
