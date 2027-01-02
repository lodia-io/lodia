// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcdtest stands in for the StatefulSet controller and the kubelet of a tenant's etcd, for test files alone.
// StandIn runs lodia-etcd and etcd's release binary by the command of the pod, on directories that stand for the pod's volumes.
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
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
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

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/testetcd"
)

const terminationLog = "termination-log"

// Build builds lodia-etcd into dir, with its termination message in the directory that it runs in.
func Build(dir string) error {
	out, err := exec.CommandContext(context.Background(), "go", "build", "-ldflags=-X main.terminationLog="+terminationLog, "-o", dir, "go.lodia.io/lodia/cmd/lodia-etcd").CombinedOutput() //nolint:gosec // G204: the directory is the test's own
	if err != nil {
		return fmt.Errorf("build lodia-etcd: %w\n%s", err, out)
	}
	return nil
}

// Certificates are the Secrets of one generation for an etcd of one member, as the pods mount them and a client reads them.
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
	secrets := []client.Object{secret(contract.EtcdCARole, map[string][]byte{lodiav1alpha1.CACertKey: bundle})}
	for _, role := range []contract.EtcdCertificateRole{contract.EtcdServerRole, contract.EtcdPeerRole, contract.EtcdClientRole} {
		leaf, err := ca.Issue(certs.Profile{
			CommonName:  string(role),
			DNSNames:    []string{contract.EtcdMemberHost(cp.Namespace, cp.Name, contract.EtcdPodName(cp.Name, 0))},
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

// StandIn is both for the StatefulSets that its Pass is called for.
type StandIn struct {
	// Loses says whether the kubelet misses a change of the word's annotation to this text.
	Loses func(word string) bool
	// NoImage is the image of an etcd container that never starts.
	NoImage string

	t      testing.TB
	c      client.Client
	helper string
	etcd   string
	dir    string

	mu   sync.Mutex
	pods map[types.UID]*pod
	next byte
}

// pod is what the kubelet knows of one.
type pod struct {
	name  string
	ip    string
	dir   string
	files map[string]string
	// mounts are the directories of the volumes, by the path in the container.
	mounts   map[string]string
	wordFile string
	word     string
	runs     *process
	starts   int32
	last     *corev1.ContainerStateTerminated
}

type process struct {
	cmd     *exec.Cmd
	started time.Time
	done    chan struct{}
	// ports are of this machine, by the pod's.
	ports map[string]string
}

// New needs the directory that Build has built into.
func New(t testing.TB, c client.Client, helper string) *StandIn {
	t.Helper()
	s := &StandIn{t: t, c: c, helper: helper, etcd: testetcd.Binary(t), dir: t.TempDir(), pods: map[types.UID]*pod{}}
	t.Cleanup(func() {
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
	s.mu.Lock()
	local := ""
	for _, p := range s.pods {
		if p.ip == host && p.runs != nil {
			local = p.runs.ports[port]
		}
	}
	s.mu.Unlock()
	if local == "" {
		return nil, &net.OpError{Op: "dial", Net: network, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", local))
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

// Pass does once what the two do for a StatefulSet and its pods, and what it finds missing waits for the next.
func (s *StandIn) Pass(ctx context.Context, key types.NamespacedName) error {
	return Pass(ctx, s.c, key, s.run)
}

// Pass does once what the StatefulSet controller does, and has kubelet pass over each pod that stands.
func Pass(ctx context.Context, c client.Client, key types.NamespacedName, kubelet func(context.Context, *corev1.Pod) error) error {
	set := &appsv1.StatefulSet{}
	if err := c.Get(ctx, key, set); err != nil {
		return err
	}
	revision, err := revisionOf(set)
	if err != nil {
		return err
	}
	var pods []*corev1.Pod
	for i := range int(ptr.Deref(set.Spec.Replicas, 1)) {
		stands, err := standing(ctx, c, set, revision, i, node)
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

// node is the name of the one that takes each pod, so that only a forced deletion or a terminal phase ends the pod.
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
	for _, template := range set.Spec.VolumeClaimTemplates {
		claim, stored := template.DeepCopy(), &corev1.PersistentVolumeClaim{}
		claim.Name, claim.Namespace = template.Name+"-"+name, set.Namespace
		switch err := c.Get(ctx, client.ObjectKeyFromObject(claim), stored); {
		case apierrors.IsNotFound(err):
			if err := c.Create(ctx, claim); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		case !stored.DeletionTimestamp.IsZero():
			return nil, nil
		}
		made.Spec.Volumes = append(made.Spec.Volumes, corev1.Volume{Name: template.Name, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name},
		}})
	}
	return made, c.Create(ctx, made)
}

// run is the kubelet's pass over one pod.
func (s *StandIn) run(ctx context.Context, stands *corev1.Pod) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The processes of a pod that was deleted at once end as the kubelet finds it gone.
	for uid, p := range s.pods {
		if p.name == stands.Namespace+"/"+stands.Name && uid != stands.UID {
			p.kill()
			delete(s.pods, uid)
		}
	}
	p := s.pods[stands.UID]
	if p == nil {
		s.next++
		p = &pod{name: stands.Namespace + "/" + stands.Name, ip: net.IPv4(10, 244, 0, s.next).String(), dir: filepath.Join(s.dir, string(stands.UID))}
		if err := s.mount(ctx, stands, p); err != nil {
			return err
		}
		s.pods[stands.UID] = p
	}
	container := etcdOf(stands)
	if !stands.DeletionTimestamp.IsZero() {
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
		if err := p.start(container, stands); err != nil {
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

var listened = regexp.MustCompile(`(=|//)(0\.0\.0\.0|127\.0\.0\.1|):(\d+)$`)

func (p *pod) start(container corev1.Container, stands *corev1.Pod) error {
	ports := map[string]string{}
	var env, vars []string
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
			if ports[parts[3]] == "" {
				ports[parts[3]] = freePort()
			}
			return parts[1] + "127.0.0.1:" + ports[parts[3]]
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
	runs := &process{cmd: cmd, started: time.Now(), done: make(chan struct{}), ports: ports}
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

func freePort() string {
	for {
		port := strconv.Itoa(10_000 + rand.IntN(20_000))
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:"+port)
		if err == nil {
			_ = l.Close()
			return port
		}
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
		status.Ready = ready(ctx, "http://127.0.0.1:"+p.runs.ports[strconv.Itoa(etcdpage.PortHelper)]+container.ReadinessProbe.HTTPGet.Path)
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
