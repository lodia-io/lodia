// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcdtest stands in for the StatefulSet controller and the kubelet of a tenant's etcd, for test files alone.
// StandIn runs lodia-etcd and etcd's release binary by the command of the pod, on directories that stand for the pod's volumes.
// Its members reach each other through a proxy of its own, which knows their pods by name.
// Serve runs nothing, and writes what those two and the members' controller leave of an etcd.
package etcdtest

import (
	"cmp"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	terminationLog = "termination-log"
	// servesOn is the helper's 13.5 s for an operator that passes once a second while a pod ends.
	servesOn = 13
)

// Build builds lodia-etcd into dir, with its termination message in the directory that it runs in.
func Build(dir string) error {
	out, err := exec.CommandContext(context.Background(), "go", "build", "-ldflags=-X main.terminationLog="+terminationLog, "-o", dir, "go.lodia.io/lodia/cmd/lodia-etcd").CombinedOutput() //nolint:gosec // G204: the directory is the test's own
	if err != nil {
		return fmt.Errorf("build lodia-etcd: %w\n%s", err, out)
	}
	return nil
}

// Certificates are the Secrets of one generation for an etcd, as the pods mount them and a client reads them.
func Certificates(cp *lodiav1alpha1.ControlPlane, generation int) ([]client.Object, error) {
	now := time.Now()
	ca, err := certs.NewCA("etcd-ca", now, 24*time.Hour)
	if err != nil {
		return nil, err
	}
	bundle, err := certs.CertPEM(ca.Cert)
	if err != nil {
		return nil, err
	}
	secret := func(role contract.EtcdCertificateRole, data map[string][]byte) client.Object {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: cp.Namespace, Name: contract.EtcdCertificateSecretName(cp.Name, role, generation),
				Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
			},
			Data: data,
		}
	}
	var hosts []string
	for i := range etcd.MostMembers {
		hosts = append(hosts, contract.EtcdMemberHost(cp.Namespace, cp.Name, contract.EtcdPodName(cp.Name, i)))
	}
	secrets := []client.Object{secret(contract.EtcdCARole, map[string][]byte{lodiav1alpha1.CACertKey: bundle})}
	for _, role := range []contract.EtcdCertificateRole{contract.EtcdServerRole, contract.EtcdPeerRole, contract.EtcdClientRole} {
		leaf, err := ca.Issue(certs.Profile{
			CommonName:  string(role),
			DNSNames:    hosts,
			IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			Usages:      []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}, now, time.Hour)
		if err != nil {
			return nil, err
		}
		cert, certErr := certs.CertPEM(leaf.Cert)
		key, keyErr := certs.KeyPEM(leaf.Key)
		if err := errors.Join(certErr, keyErr); err != nil {
			return nil, err
		}
		secrets = append(secrets, secret(role, map[string][]byte{lodiav1alpha1.TLSCertKey: cert, lodiav1alpha1.TLSPrivateKeyKey: key}))
	}
	return secrets, nil
}

// StandIn is the StatefulSet controller, the kubelets, the scheduler and the provisioner of volumes for one tenant.
type StandIn struct {
	// Loses says whether the kubelet misses a change of the word's annotation to this text.
	Loses func(word string) bool
	// NoImage is the image of an etcd container that never starts.
	NoImage string
	// ServesOn is how many passes the processes of a pod that ends go on for, unless they end before.
	ServesOn int

	t         testing.TB
	c         client.Client
	namespace string
	helper    string
	etcd      string
	dir       string
	// proxy is the address of the one that etcd reaches its peers through.
	proxy string

	mu   sync.Mutex
	pods map[types.UID]*pod
	next byte
	// ports are of this machine, by the pod's name and its own, and stay as one pod follows another that has ended.
	ports map[string]map[string]string
	// tunnels are the connections between two pods, and cut the lines, by the pods' names, that the proxy refuses.
	tunnels map[net.Conn][2]*pod
	cut     map[[2]string]bool
	// nodes are the tenant's own, silent those whose kubelet does nothing, and off those of them that are cut off.
	nodes  []string
	silent map[string]bool
	off    map[string]bool
}

// pod is what the kubelet knows of one.
type pod struct {
	name  string
	node  string
	ip    string
	ports map[string]string
	dir   string
	files map[string]string
	// mounts are the directories of the volumes, by the path in the container.
	mounts   map[string]string
	wordFile string
	word     string
	runs     *process
	starts   int32
	last     *corev1.ContainerStateTerminated
	// ending counts the passes since the helper was told to end.
	ending int
}

type process struct {
	cmd     *exec.Cmd
	started time.Time
	done    chan struct{}
}

// New needs the directory that Build has built into.
func New(t testing.TB, c client.Client, namespace, helper string) *StandIn {
	t.Helper()
	s := &StandIn{
		ServesOn: servesOn, t: t, c: c, namespace: namespace, helper: helper, etcd: testetcd.Binary(t), dir: t.TempDir(),
		pods: map[types.UID]*pod{}, ports: map[string]map[string]string{}, cut: map[[2]string]bool{}, tunnels: map[net.Conn][2]*pod{}, silent: map[string]bool{}, off: map[string]bool{},
	}
	for range etcd.MostMembers {
		s.AddNode()
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.proxy = listener.Addr().String()
	server := &http.Server{Handler: http.HandlerFunc(s.tunnel), ReadHeaderTimeout: time.Minute}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, p := range s.pods {
			p.kill()
			if t.Failed() {
				out, _ := os.ReadFile(filepath.Join(p.dir, "log"))
				t.Logf("the end of the log of Pod %s:\n%s", p.name, out[max(0, len(out)-8<<10):])
			}
		}
	})
	return s
}

// Dial reaches what runs behind the address of a pod.
func (s *StandIn) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	_, conn, err := s.dial(ctx, network, port, func(p *pod) bool { return p.ip == host && !s.off[p.node] })
	return conn, err
}

// DialOnItsNode is Dial from the pod's own node, which may be cut off.
func (s *StandIn) DialOnItsNode(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	_, conn, err := s.dial(ctx, network, port, func(p *pod) bool { return p.ip == host })
	return conn, err
}

// dial asks under the lock whether a pod is the one.
func (s *StandIn) dial(ctx context.Context, network, port string, is func(*pod) bool) (*pod, net.Conn, error) {
	s.mu.Lock()
	var to *pod
	local := ""
	for _, p := range s.pods {
		if p.runs != nil && is(p) {
			to, local = p, p.ports[port]
		}
	}
	s.mu.Unlock()
	if local == "" {
		return nil, nil, &net.OpError{Op: "dial", Net: network, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", local))
	return to, conn, err
}

// Cut keeps the etcd of one pod from reaching that of another, which still reaches it, until Mend.
func (s *StandIn) Cut(from, to string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cut[[2]string{from, to}] = true
	s.breaks(func(line [2]*pod) bool { return path.Base(line[0].name) == from && path.Base(line[1].name) == to })
}

func (s *StandIn) breaks(which func(line [2]*pod) bool) {
	for conn, line := range s.tunnels {
		if which(line) {
			_ = conn.Close()
		}
	}
}

func (s *StandIn) Mend(from, to string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.cut, [2]string{from, to})
}

// tunnel connects an etcd, which signs in by the UID of its pod, to the peer whose host it names.
func (s *StandIn) tunnel(w http.ResponseWriter, r *http.Request) {
	r.Header.Set("Authorization", r.Header.Get("Proxy-Authorization"))
	uid, _, _ := r.BasicAuth()
	host, port, _ := net.SplitHostPort(r.Host)
	labels := strings.Split(host, ".")
	var from *pod
	to, peer, err := s.dial(r.Context(), "tcp", port, func(p *pod) bool {
		from = s.pods[types.UID(uid)]
		return r.Method == http.MethodConnect && from != nil && !s.off[from.node] && !s.off[p.node] &&
			len(labels) >= 3 && p.name == labels[2]+"/"+labels[0] && !s.cut[[2]string{path.Base(from.name), labels[0]}]
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = peer.Close() }()
	conn, early, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	s.mu.Lock()
	s.tunnels[conn] = [2]*pod{from, to}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.tunnels, conn)
	}()
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}
	ended := make(chan struct{}, 2)
	for _, way := range []struct {
		to   net.Conn
		from io.Reader
	}{{peer, early}, {conn, peer}} {
		go func() {
			_, _ = io.Copy(way.to, way.from)
			ended <- struct{}{}
		}()
	}
	<-ended
}

// Volume is the directory that stands for the volume of a claim.
func (s *StandIn) Volume(claim *corev1.PersistentVolumeClaim) string {
	return filepath.Join(s.dir, string(claim.UID))
}

// Crash ends the processes of a pod at once, and the next Pass starts them again.
func (s *StandIn) Crash(uid types.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pods[uid].kill()
}

// Freeze holds the processes of a pod as they are, with their connections, until Crash.
func (s *StandIn) Freeze(uid types.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := syscall.Kill(-s.pods[uid].runs.cmd.Process.Pid, syscall.SIGSTOP); err != nil {
		s.t.Error(err)
	}
}

// Pass does once what they do for a StatefulSet and its pods, and what it finds missing waits for the next.
func (s *StandIn) Pass(ctx context.Context, key types.NamespacedName) error {
	return pass(ctx, s.c, key, s.stands, s.run)
}

// Pass does once what the StatefulSet controller does, and has kubelet pass over each pod that stands.
func Pass(ctx context.Context, c client.Client, key types.NamespacedName, kubelet func(context.Context, *corev1.Pod) error) error {
	return pass(ctx, c, key, func(ctx context.Context, set *appsv1.StatefulSet, revision string, ordinal int) (*corev1.Pod, error) {
		if ordinal >= int(ptr.Deref(set.Spec.Replicas, 1)) {
			return nil, nil
		}
		return standing(ctx, c, set, revision, ordinal, node)
	}, kubelet)
}

func pass(ctx context.Context, c client.Client, key types.NamespacedName, pod func(ctx context.Context, set *appsv1.StatefulSet, revision string, ordinal int) (*corev1.Pod, error), kubelet func(context.Context, *corev1.Pod) error) error {
	set := &appsv1.StatefulSet{}
	if err := c.Get(ctx, key, set); err != nil {
		return err
	}
	revision, err := revisionOf(set)
	if err != nil {
		return err
	}
	var pods []*corev1.Pod
	for i := range etcd.MostMembers {
		stands, err := pod(ctx, set, revision, i)
		if err != nil {
			return err
		}
		if stands == nil {
			continue
		}
		if err := kubelet(ctx, stands); err != nil {
			return err
		}
		pods = append(pods, stands)
	}
	before := set.DeepCopy()
	set.Status = counted(set, revision, pods)
	return report(ctx, c, set, before)
}

// Runs is the kubelet's pass over a pod whose container of etcd runs, for a test that has no process behind the pod.
// It ends a pod that is being deleted, and serves is asked about any other once that has its address.
func Runs(ctx context.Context, c client.Client, pod *corev1.Pod, serves func(*corev1.Pod) bool) error {
	if !pod.DeletionTimestamp.IsZero() {
		return client.IgnoreNotFound(c.Delete(ctx, pod, client.GracePeriodSeconds(0), client.Preconditions{UID: &pod.UID}))
	}
	before := pod.DeepCopy()
	pod.Status.PodIP = addressOf(pod)
	(&member{pod: pod, stays: true, serves: serves(pod)}).tell()
	return report(ctx, c, pod, before)
}

// counted is the status of a StatefulSet whose newest revision is this one and that has these pods
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/statefulset/stateful_set_control.go#L374-L403).
// Until each of them is of it and ready, the current revision stays the one before
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/statefulset/stateful_set_utils.go#L645-L651).
func counted(set *appsv1.StatefulSet, revision string, pods []*corev1.Pod) appsv1.StatefulSetStatus {
	status := appsv1.StatefulSetStatus{
		ObservedGeneration: set.Generation, CurrentRevision: cmp.Or(set.Status.CurrentRevision, revision), UpdateRevision: revision,
		CollisionCount: set.Status.CollisionCount,
	}
	for _, pod := range pods {
		status.Replicas++
		if podstatus.Ready(pod) {
			status.ReadyReplicas++
			status.AvailableReplicas++
		}
		runs := pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		if runs == status.CurrentRevision {
			status.CurrentReplicas++
		}
		if runs == revision {
			status.UpdatedReplicas++
		}
	}
	if wanted := ptr.Deref(set.Spec.Replicas, 1); status.UpdatedReplicas == wanted && status.ReadyReplicas == wanted && status.Replicas == wanted {
		status.CurrentRevision, status.CurrentReplicas = revision, wanted
	}
	return status
}

// report sends nothing where the object's status stays.
func report(ctx context.Context, c client.Client, obj, before client.Object) error {
	patch := client.MergeFrom(before)
	if data, err := patch.Data(obj); err != nil || string(data) == "{}" {
		return err
	}
	return client.IgnoreNotFound(c.Status().Patch(ctx, obj, patch))
}

func revisionOf(set *appsv1.StatefulSet) (string, error) {
	template, err := json.Marshal(set.Spec.Template)
	if err != nil {
		return "", err
	}
	sum := fnv.New32a()
	_, _ = sum.Write(template)
	return fmt.Sprintf("%s-%08x", set.Name, sum.Sum32()), nil
}

// stands is the pod of an ordinal after one step of the StatefulSet controller, and nil where there is none.
// A pod at or beyond the replicas is deleted, and its claims stay.
func (s *StandIn) stands(ctx context.Context, set *appsv1.StatefulSet, revision string, ordinal int) (*corev1.Pod, error) {
	name, found := set.Name+"-"+strconv.Itoa(ordinal), &corev1.Pod{}
	beyond := ordinal >= int(ptr.Deref(set.Spec.Replicas, 1))
	switch err := s.c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: name}, found); {
	case apierrors.IsNotFound(err):
		if err := s.release(ctx, set, name); err != nil || beyond {
			return nil, err
		}
		on, err := s.takes(ctx, set, ordinal)
		if err != nil {
			return nil, err
		}
		pod, err := standing(ctx, s.c, set, revision, ordinal, on)
		if err != nil || pod == nil {
			return nil, err
		}
		return pod, s.provides(ctx, set, pod)
	case err == nil && beyond && found.DeletionTimestamp.IsZero():
		return nil, client.IgnoreNotFound(s.c.Delete(ctx, found, client.Preconditions{UID: &found.UID}))
	case err == nil && found.Spec.NodeName == "":
		return found, s.places(ctx, set, found, ordinal)
	default:
		return found, err
	}
}

// node is the name of the one that takes each pod of Pass and Serve, so that only a forced deletion or a terminal phase ends the pod.
const node = "node-1"

// standing is the pod of an ordinal, made with its claims where there is none, and nil while one of these is being deleted
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/statefulset/stateful_pod_control.go#L381-L405).
func standing(ctx context.Context, c client.Client, set *appsv1.StatefulSet, revision string, ordinal int, on string) (*corev1.Pod, error) {
	name := set.Name + "-" + strconv.Itoa(ordinal)
	found := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: name}, found); err == nil || !apierrors.IsNotFound(err) {
		return found, err
	}
	made := &corev1.Pod{ObjectMeta: *set.Spec.Template.ObjectMeta.DeepCopy(), Spec: *set.Spec.Template.Spec.DeepCopy()}
	made.Name, made.Namespace = name, set.Namespace
	made.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}
	made.Labels = maps.Clone(made.Labels)
	made.Labels[appsv1.ControllerRevisionHashLabelKey] = revision
	made.Labels[appsv1.StatefulSetPodNameLabel] = name
	made.Labels[appsv1.PodIndexLabel] = strconv.Itoa(ordinal)
	made.Spec.Hostname, made.Spec.Subdomain, made.Spec.NodeName = name, set.Spec.ServiceName, on
	if stay, err := claimed(ctx, c, set, name); err != nil || !stay {
		return nil, err
	}
	for _, template := range set.Spec.VolumeClaimTemplates {
		made.Spec.Volumes = append(made.Spec.Volumes, corev1.Volume{Name: template.Name, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: template.Name + "-" + name},
		}})
	}
	return made, c.Create(ctx, made)
}

// claimed makes the claims of a pod that are missing, and says whether none is being deleted.
func claimed(ctx context.Context, c client.Client, set *appsv1.StatefulSet, pod string) (stay bool, err error) {
	for _, template := range set.Spec.VolumeClaimTemplates {
		claim, stored := template.DeepCopy(), &corev1.PersistentVolumeClaim{}
		claim.Name, claim.Namespace = template.Name+"-"+pod, set.Namespace
		switch err := c.Get(ctx, client.ObjectKeyFromObject(claim), stored); {
		case apierrors.IsNotFound(err):
			if err := c.Create(ctx, claim); err != nil {
				return false, err
			}
		case err != nil || !stored.DeletionTimestamp.IsZero():
			return false, err
		}
	}
	return true, nil
}

// release lets go of the claims that are marked for deletion, of a pod that is not there or has no node
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/volume/pvcprotection/pvc_protection_controller.go#L455-L475).
func (s *StandIn) release(ctx context.Context, set *appsv1.StatefulSet, pod string) error {
	for _, template := range set.Spec.VolumeClaimTemplates {
		claim := &corev1.PersistentVolumeClaim{}
		if err := s.c.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: template.Name + "-" + pod}, claim); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		before := claim.DeepCopy()
		if claim.DeletionTimestamp.IsZero() || !controllerutil.RemoveFinalizer(claim, "kubernetes.io/pvc-protection") {
			continue
		}
		if err := client.IgnoreNotFound(s.c.Patch(ctx, claim, client.MergeFrom(before))); err != nil {
			return err
		}
	}
	return nil
}

// run is the kubelet's pass over one pod.
func (s *StandIn) run(ctx context.Context, stands *corev1.Pod) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The processes of a pod that was deleted at once end as its kubelet finds it gone.
	name, left := stands.Namespace+"/"+stands.Name, false
	for uid, p := range s.pods {
		switch {
		case p.name != name || uid == stands.UID:
		case s.silent[p.node]:
			left = true
		default:
			p.kill()
			delete(s.pods, uid)
		}
	}
	if stands.Spec.NodeName == "" || s.silent[stands.Spec.NodeName] {
		return nil
	}
	p := s.pods[stands.UID]
	if p == nil {
		if left || s.ports[name] == nil {
			s.ports[name] = map[string]string{}
		}
		s.next++
		p = &pod{name: name, node: stands.Spec.NodeName, ip: net.IPv4(10, 244, 0, s.next).String(), ports: s.ports[name], dir: filepath.Join(s.dir, string(stands.UID))}
		if err := s.mount(ctx, stands, p); err != nil {
			return err
		}
		s.pods[stands.UID] = p
	}
	container := etcdOf(stands)
	switch {
	case stands.DeletionTimestamp.IsZero():
	case p.goesOn(s.ServesOn):
		return s.tell(ctx, stands, p, container, false)
	default:
		p.kill()
		delete(s.pods, stands.UID)
		return client.IgnoreNotFound(s.c.Delete(ctx, stands, client.GracePeriodSeconds(0), client.Preconditions{UID: &stands.UID}))
	}
	if err := s.bring(p, stands.Annotations[lodiav1alpha1.EtcdStartAnnotation]); err != nil {
		return err
	}
	if p.runs != nil {
		select {
		case <-p.runs.done:
			p.last = p.ended()
			p.runs = nil
		default:
		}
	}
	waits := container.Image == s.NoImage
	if p.runs == nil && !waits {
		if err := s.start(p, container, stands); err != nil {
			return err
		}
	}
	return s.tell(ctx, stands, p, container, waits)
}

func etcdOf(stands *corev1.Pod) corev1.Container {
	i := slices.IndexFunc(stands.Spec.Containers, func(c corev1.Container) bool { return c.Name == etcd.ContainerName })
	return stands.Spec.Containers[i]
}

// mount makes a directory of each volume of etcd's container.
func (s *StandIn) mount(ctx context.Context, stands *corev1.Pod, p *pod) error {
	p.files = map[string]string{"/usr/local/bin/etcd": s.etcd}
	p.mounts = map[string]string{}
	for _, mount := range etcdOf(stands).VolumeMounts {
		volume := stands.Spec.Volumes[slices.IndexFunc(stands.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == mount.Name })]
		dir := filepath.Join(p.dir, mount.Name)
		installed := slices.ContainsFunc(stands.Spec.InitContainers[0].VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == mount.Name })
		switch {
		case installed:
			p.mounts[mount.MountPath] = s.helper
			continue
		case volume.PersistentVolumeClaim != nil:
			claim := &corev1.PersistentVolumeClaim{}
			if err := s.c.Get(ctx, client.ObjectKey{Namespace: stands.Namespace, Name: volume.PersistentVolumeClaim.ClaimName}, claim); err != nil {
				return err
			}
			dir = s.Volume(claim)
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		p.mounts[mount.MountPath] = dir
		switch {
		case volume.DownwardAPI != nil:
			p.wordFile = filepath.Join(dir, volume.DownwardAPI.Items[0].Path)
			p.word = stands.Annotations[lodiav1alpha1.EtcdStartAnnotation]
			if err := os.WriteFile(p.wordFile, []byte(p.word), 0o600); err != nil {
				return err
			}
		case volume.Secret != nil:
			secret := &corev1.Secret{}
			if err := s.c.Get(ctx, client.ObjectKey{Namespace: stands.Namespace, Name: volume.Secret.SecretName}, secret); err != nil {
				return err
			}
			for name, content := range secret.Data {
				if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// bring gives the pod's file the word of its annotation, unless the kubelet loses the change.
func (s *StandIn) bring(p *pod, word string) error {
	if p.word == word {
		return nil
	}
	p.word = word
	if s.Loses != nil && s.Loses(word) {
		return nil
	}
	// Whole at once, as the kubelet's link to another directory.
	next := p.wordFile + ".next"
	if err := os.WriteFile(next, []byte(word), 0o600); err != nil {
		return err
	}
	return os.Rename(next, p.wordFile)
}

var (
	listened = regexp.MustCompile(`(=|//)(0\.0\.0\.0|127\.0\.0\.1|):(\d+)$`)
	// dialed is a client's address of a member, which its own helper and those of the others go by.
	dialed = regexp.MustCompile(`https://([a-z][^.,]*)\.[^:,]+:(` + strconv.Itoa(etcdpage.PortClients) + `)`)
)

// port is where this machine serves the port of a pod.
func (s *StandIn) port(pod, port string) string {
	if s.ports[pod] == nil {
		s.ports[pod] = map[string]string{}
	}
	if s.ports[pod][port] == "" {
		s.ports[pod][port] = testetcd.Port(s.t, "127.0.0.1")
	}
	return s.ports[pod][port]
}

func (s *StandIn) start(p *pod, container corev1.Container, stands *corev1.Pod) error {
	env := []string{"HTTPS_PROXY=http://" + string(stands.UID) + ":x@" + s.proxy}
	var vars []string
	for _, e := range container.Env {
		value := e.Value
		if e.ValueFrom != nil && e.ValueFrom.FieldRef != nil {
			value = map[string]string{"metadata.name": stands.Name, "metadata.uid": string(stands.UID)}[e.ValueFrom.FieldRef.FieldPath]
		}
		env = append(env, e.Name+"="+value)
		vars = append(vars, "$("+e.Name+")", value)
	}
	named := strings.NewReplacer(vars...)
	line := slices.Clone(container.Command)
	for i := range line {
		line[i] = listened.ReplaceAllStringFunc(p.here(named.Replace(line[i])), func(address string) string {
			parts := listened.FindStringSubmatch(address)
			return parts[1] + "127.0.0.1:" + s.port(p.name, parts[3])
		})
		line[i] = dialed.ReplaceAllStringFunc(line[i], func(address string) string {
			parts := dialed.FindStringSubmatch(address)
			return "https://127.0.0.1:" + s.port(stands.Namespace+"/"+parts[1], parts[2])
		})
	}
	log, err := os.OpenFile(filepath.Join(p.dir, "log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = log.Close() }()
	_ = os.Remove(filepath.Join(p.dir, terminationLog))
	cmd := exec.CommandContext(context.Background(), line[0], line[1:]...) //nolint:gosec // G204: the command of a pod that Lodia has rendered
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = p.dir, env, log, log
	// With a group of their own the helper and its etcd end together.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	runs := &process{cmd: cmd, started: time.Now(), done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(runs.done)
	}()
	p.runs = runs
	p.starts++
	return nil
}

// here is an argument with the files and the directories of this machine for the container's.
func (p *pod) here(arg string) string {
	name, value, flag := strings.Cut(arg, "=")
	if !flag {
		name, value = "", arg
	} else {
		name += "="
	}
	if file, ok := p.files[value]; ok {
		return name + file
	}
	for mounted, dir := range p.mounts {
		if rest, ok := strings.CutPrefix(value, mounted); ok && (rest == "" || rest[0] == '/') {
			return name + dir + rest
		}
	}
	return arg
}

// goesOn tells the helper once that its pod ends, and says whether it runs on in this pass.
func (p *pod) goesOn(passes int) bool {
	if p.runs == nil {
		return false
	}
	if p.ending == 0 {
		_ = p.runs.cmd.Process.Signal(syscall.SIGTERM)
	}
	p.ending++
	select {
	case <-p.runs.done:
		return false
	default:
		return p.ending <= passes
	}
}

func (p *pod) kill() {
	if p.runs == nil {
		return
	}
	_ = syscall.Kill(-p.runs.cmd.Process.Pid, syscall.SIGKILL)
	<-p.runs.done
}

func (p *pod) ended() *corev1.ContainerStateTerminated {
	message, _ := os.ReadFile(filepath.Join(p.dir, terminationLog))
	code := int32(p.runs.cmd.ProcessState.ExitCode())
	if code < 0 {
		code = 128 + int32(syscall.SIGKILL)
	}
	reason := "Error"
	if code == 0 {
		reason = "Completed"
	}
	return &corev1.ContainerStateTerminated{
		ExitCode: code, Reason: reason, Message: string(message),
		StartedAt: metav1.NewTime(p.runs.started).Rfc3339Copy(), FinishedAt: metav1.Now().Rfc3339Copy(),
	}
}

// tell writes the pod's status, by the readiness probe of etcd's container.
func (s *StandIn) tell(ctx context.Context, stands *corev1.Pod, p *pod, container corev1.Container, waits bool) error {
	status := corev1.ContainerStatus{Name: container.Name, Image: container.Image, RestartCount: max(0, p.starts-1)}
	if p.last != nil {
		status.LastTerminationState.Terminated = p.last
	}
	if waits {
		status.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: fmt.Sprintf("Back-off pulling image %q", container.Image)}
	} else {
		status.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(p.runs.started).Rfc3339Copy()}
		status.Started = new(true)
		status.Ready = ready(ctx, "http://127.0.0.1:"+s.port(p.name, strconv.Itoa(etcdpage.PortHelper))+container.ReadinessProbe.HTTPGet.Path)
	}
	before := stands.DeepCopy()
	saysOf(stands, p.ip, status)
	return report(ctx, s.c, stands, before)
}

// saysOf is what the kubelet says of a pod on its node, by the container of etcd alone.
// The pod waits only until that container has run once
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/kubelet_pods.go#L1713-L1951).
func saysOf(pod *corev1.Pod, ip string, container corev1.ContainerStatus) {
	phase, ready := corev1.PodRunning, corev1.ConditionFalse
	if container.State.Waiting != nil && container.LastTerminationState.Terminated == nil {
		phase = corev1.PodPending
	}
	if container.Ready {
		ready = corev1.ConditionTrue
	}
	pod.Status.Phase, pod.Status.PodIP, pod.Status.PodIPs = phase, ip, []corev1.PodIP{{IP: ip}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{container}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}, {Type: corev1.PodReady, Status: ready}}
}

func ready(ctx context.Context, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return false
	}
	response, err := (&http.Transport{DisableKeepAlives: true}).RoundTrip(request)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}
