// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/metrics"
	"go.lodia.io/lodia/internal/testenv"
)

var otherModes = []struct {
	name string
	mode lodiav1alpha1.Endpoint
}{
	{"loadBalancer", lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}}},
	{"nodePort", lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}},
}

func startMode(t *testing.T, mode lodiav1alpha1.Endpoint) (*lodiav1alpha1.ControlPlane, *endpoint) {
	t.Helper()
	cp := controlPlaneWith(t, mode)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	testenv.Eventually(t, func() error { return expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()) })
	return cp, e
}

func expectPathFailures(t *testing.T, failures *prometheus.CounterVec, want map[string]float64) {
	t.Helper()
	for _, path := range []string{lodiav1alpha1.MetricProbeAPI, lodiav1alpha1.MetricProbeInternal, lodiav1alpha1.MetricProbeTunnel, lodiav1alpha1.MetricProbeKonnectivity} {
		if got := testutil.ToFloat64(failures.WithLabelValues(path)); got != want[path] {
			t.Errorf("path %s counts %v failures, want %v", path, got, want[path])
		}
	}
}

func failUntilFalse(t *testing.T, cp *lodiav1alpha1.ControlPlane, e *endpoint) *prometheus.CounterVec {
	t.Helper()
	pause(t, cp)
	failures := metrics.NewProbeFailures()
	probe := newReconciler(500 * time.Millisecond)
	probe.ProbeFailures = failures
	for failed := 1; failed < failureThreshold; failed++ {
		probe.Client = unpaused(t, cp)
		reconcile(t, probe, cp)
		if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
			t.Fatalf("after %d failed passes: %v", failed, err)
		}
	}
	probe.Client = unpaused(t, cp)
	reconcile(t, probe, cp)
	return failures
}

func TestOutsideGatewayModeKonnectivityFailingAloneTurnsReachableFalse(t *testing.T) {
	for _, m := range otherModes {
		t.Run(m.name, func(t *testing.T) {
			for _, c := range []struct {
				name, cause string
				serve       func(t *testing.T, e *endpoint) string
			}{
				{"nothing listens", "connection refused", func(t *testing.T, _ *endpoint) string { return deadAddress(t) }},
				{"a serving certificate of another CA", unknownAuthority, func(t *testing.T, _ *endpoint) string {
					other, err := certs.NewCA("other-ca", time.Now(), time.Hour)
					if err != nil {
						t.Fatal(err)
					}
					return serveTLS(t, other)
				}},
				{"a serving certificate without the host's name", "its certificate does not verify: cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs", func(t *testing.T, e *endpoint) string {
					return servePair(t, servingPair(t, e.ca, certs.Profile{DNSNames: []string{"konnectivity.elsewhere.test"}}))
				}},
			} {
				t.Run(c.name, func(t *testing.T) {
					cp, e := startMode(t, m.mode)
					konnectivity := c.serve(t, e)
					publishEndpoint(t, cp, e.Listener.Addr().String(), konnectivity, "")
					failures := failUntilFalse(t, cp, e)
					if err := expect(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed, "konnectivity: "+konnectivity+" did not complete a TLS handshake: "+c.cause); err != nil {
						t.Fatal(err)
					}
					expectPathFailures(t, failures, map[string]float64{lodiav1alpha1.MetricProbeKonnectivity: failureThreshold})
				})
			}
		})
	}
}
