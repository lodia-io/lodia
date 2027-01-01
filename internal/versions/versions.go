// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package versions is the table of the Kubernetes minors Lodia runs and the images of each version.
package versions

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/version"
)

const registry = "registry.k8s.io"

type Images struct {
	APIServer          string
	ControllerManager  string
	Scheduler          string
	KubeProxy          string
	CoreDNS            string
	KonnectivityServer string
	KonnectivityAgent  string
}

// CoreDNS is kubeadm's pin for each minor (kubernetes/kubernetes cmd/kubeadm/app/constants/constants.go at v1.35.0, v1.36.0, v1.37.1 and v1.38.0).
// Konnectivity 0.NN serves Kubernetes 1.NN (apiserver-network-proxy README).
// @todo: 1.38 runs 0.37, as Kubernetes' own manifests at v1.38.0 do, until there is a 0.38 (todo.md).
// The newest patch is in https://dl.k8s.io/release/stable-<minor>.txt, and the End of Life in https://kubernetes.io/releases/.
var minors = map[string]struct{ coreDNS, konnectivity, latest, endOfSupport string }{
	"1.35": {"v1.13.1", "v0.35.0", "v1.35.12", "2027-02-28"},
	"1.36": {"v1.14.2", "v0.36.0", "v1.36.8", "2027-06-28"},
	"1.37": {"v1.14.6", "v0.37.3", "v1.37.4", "2027-10-28"},
	"1.38": {"v1.15.0", "v0.37.3", "v1.38.0", "2028-02-28"},
}

// EtcdVersion is the etcd that etcd-druid's etcd-wrapper runs
// (https://github.com/gardener/etcd-wrapper/blob/v0.8.5/go.mod#L10).
const EtcdVersion = "v3.5.27"

// EtcdArchives are the sums of what test/etcdbinary fetches, from the release's SHA256SUMS.
var EtcdArchives = map[string]string{
	"etcd-v3.5.27-darwin-amd64.zip":   "7e1655623b7c14cb5f3a20be7ff7bed1a61109aed4398b8be677fd9fc016c2e0",
	"etcd-v3.5.27-darwin-arm64.zip":   "1b00a9739b8874e310d799a5cad1fae41a3af9387752fb4211946ee08b267ab4",
	"etcd-v3.5.27-linux-amd64.tar.gz": "0aad9a9e4e0817a021e933f9806a2b2960a62f949ad5a3d6436d8886945cb1bc",
	"etcd-v3.5.27-linux-arm64.tar.gz": "1277309f540c5a0329c428f95455c9f76d24f768c8d28fd2753e891c379053fa",
}

// EngineEtcdVersion is the etcd that the tests of lodia-etcd, of internal/etcdpage and under internal/etcd run, and some of lodia-exec.
// lodia-etcd reads that etcd's log with the packages of its server, which go.mod has at the same version.
const EngineEtcdVersion = "v3.7.5"

// EngineEtcdArchives are the sums of what test/etcdbinary fetches, from the release's SHA256SUMS.
var EngineEtcdArchives = map[string]string{
	"etcd-v3.7.5-darwin-amd64.zip":   "ad1349e367ea960e42d8a13921bec96ed6295024f57a4c287a2a27a73c38495a",
	"etcd-v3.7.5-darwin-arm64.zip":   "a081a6600666139ead6de9b0bc60e05781d59735f910e48c1bd447a4e530f7e1",
	"etcd-v3.7.5-linux-amd64.tar.gz": "c94423a71b2fd7ce4f291968ae7d7bc76194ee16b99d2d8a83001f25f64712b4",
	"etcd-v3.7.5-linux-arm64.tar.gz": "f213bf7cad661ff125d07dae8f9453425861a214e27946eab7d71babba20b9db",
}

// EngineEtcdImage spells its tag out, so that a test sees the version move without the digest.
const EngineEtcdImage = "gcr.io/etcd-development/etcd:v3.7.5@sha256:330f243d2836a7d6af3d0468c64d308b7db17cc932e0836fabb0f2e28518c58b"

// EtcdImage runs the etcd of a restore's check, and that of a minor step's rehearsal, which needs the etcdctl and the etcdutl in it
// (https://github.com/etcd-io/etcd/releases/tag/v3.5.27).
const EtcdImage = "gcr.io/etcd-development/etcd:" + EtcdVersion + "@sha256:8e402d61918b1d847c322c8eb11541884d76f3dbcc267afd98347493269bd007"

// APIServerGates turn off the mixed-version proxy, which reaches no peer here and still keeps a key of each API server's under an etcd lease of 15 s
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/apiserver/server.go#L191-L206).
// A lease that expires while a restore replays delta snapshots drops a write or aborts it
// (https://github.com/gardener/etcd-backup-restore/issues/1045, https://github.com/gardener/etcd-backup-restore/issues/1046).
var APIServerGates = map[string]bool{"UnknownVersionInteroperabilityProxy": false}

func For(version string) (Images, bool) {
	minor, ok := Minor(version)
	m, supported := minors[minor]
	if !ok || !supported {
		return Images{}, false
	}
	return Images{
		APIServer:          registry + "/kube-apiserver:" + version,
		ControllerManager:  registry + "/kube-controller-manager:" + version,
		Scheduler:          registry + "/kube-scheduler:" + version,
		KubeProxy:          registry + "/kube-proxy:" + version,
		CoreDNS:            registry + "/coredns/coredns:" + m.coreDNS,
		KonnectivityServer: registry + "/kas-network-proxy/proxy-server:" + m.konnectivity,
		KonnectivityAgent:  registry + "/kas-network-proxy/proxy-agent:" + m.konnectivity,
	}, true
}

func PinKonnectivity(images Images, pin string) Images {
	if pin == "" {
		return images
	}
	images.KonnectivityServer, images.KonnectivityAgent = withTag(images.KonnectivityServer, pin), withTag(images.KonnectivityAgent, pin)
	return images
}

func withTag(image, tag string) string {
	name, _, _ := strings.Cut(image, ":")
	return name + ":" + tag
}

var konnectivityReload, clientReread = version.MustParseSemantic("v0.37.3"), version.MustParseSemantic("v1.36.0")

// KonnectivityReloads says that this konnectivity-server has --enable-tls-certificate-reload
// (https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.3/cmd/server/app/options/options.go#L179).
// An earlier one refuses to start with it.
func (i Images) KonnectivityReloads() bool {
	return tagAtLeast(i.KonnectivityServer, konnectivityReload)
}

// SchedulerRereadsCA says that this kube-scheduler, a client of the API server, reads its kubeconfig's CA file again while it runs
// (https://github.com/kubernetes/client-go/blob/v0.36.0/features/known_features.go#L115).
func (i Images) SchedulerRereadsCA() bool {
	return tagAtLeast(i.Scheduler, clientReread)
}

func tagAtLeast(image string, least *version.Version) bool {
	v, err := version.ParseSemantic(image[strings.LastIndex(image, ":")+1:])
	return err == nil && v.AtLeast(least)
}

func Minor(version string) (string, bool) {
	major, rest, ok := strings.Cut(strings.TrimPrefix(version, "v"), ".")
	minor, _, hasPatch := strings.Cut(rest, ".")
	return major + "." + minor, ok && hasPatch
}

func Oldest(reported ...string) (string, bool) {
	oldest, found := "", false
	var floor *version.Version
	for _, r := range reported {
		v, err := version.ParseSemantic(r)
		if err != nil {
			// What cannot be compared may be the oldest.
			return "", false
		}
		if !found || v.LessThan(floor) {
			oldest, floor, found = r, v, true
		}
	}
	return oldest, found
}

func Newer(a, b string) bool {
	va, errA := version.ParseSemantic(a)
	vb, errB := version.ParseSemantic(b)
	return errA == nil && errB == nil && vb.LessThan(va)
}

func Latest(minor string) (string, bool) {
	m, ok := minors[minor]
	return m.latest, ok
}

func EndOfSupport(minor string) (time.Time, bool) {
	day, err := time.Parse(time.DateOnly, minors[minor].endOfSupport)
	return day, err == nil
}

// Step is the version that a minor step from target towards spec goes to.
func Step(spec, target string) (version, minor string, inTable bool) {
	targetMinor, _ := Minor(target)
	minor, inTable = Next(targetMinor)
	if !inTable {
		return "", minor, false
	}
	if specMinor, _ := Minor(spec); specMinor == minor {
		return spec, minor, true
	}
	version, _ = Latest(minor)
	return version, minor, true
}

func Next(minor string) (string, bool) {
	v, err := version.ParseGeneric(minor)
	if err != nil {
		return "", false
	}
	next := fmt.Sprintf("%d.%d", v.Major(), v.Minor()+1)
	_, ok := minors[next]
	return next, ok
}

func MinorsAhead(from, to string) (int, bool) {
	a, errFrom := version.ParseGeneric(from)
	b, errTo := version.ParseGeneric(to)
	if errFrom != nil || errTo != nil || a.Major() != b.Major() {
		return 0, false
	}
	return int(b.Minor()) - int(a.Minor()), true
}

func Minors() []string {
	return slices.Sorted(maps.Keys(minors))
}
