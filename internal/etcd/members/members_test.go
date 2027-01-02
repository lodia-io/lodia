// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	env    *testenv.Env
	role   *rest.Config
	holds  cache.TransformFunc
	helper string
)

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the tests of the etcd members' controller")
	env = testenv.Start(testenv.Options{Scheme: testenv.Scheme()})
	role = env.AsController(members.Name)
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		env.Fatal("read what the operator's cache holds", err)
	}
	holds = options.DefaultTransform
	dir, err := os.MkdirTemp("", "lodia-etcd-")
	if err != nil {
		env.Fatal("make a directory for lodia-etcd", err)
	}
	if err := etcdtest.Build(dir); err != nil {
		env.Fatal("the helper", err)
	}
	helper = dir
	const waitingMoreThanComputing = "8"
	if err := flag.Set("test.parallel", waitingMoreThanComputing); err != nil {
		env.Fatal("let the tests wait side by side", err)
	}
	code := env.Finish(m.Run())
	if err := os.RemoveAll(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

type tenant struct {
	t       *testing.T
	in      etcd.Inputs
	change  func(*appsv1.StatefulSet)
	kubelet *etcdtest.StandIn
	etcd    *etcd.Client
	members *members.Reconciler
	clock   *clocktesting.FakePassiveClock
	sent    *testenv.Requests
	says    func(line string)
	ends    bool
	shutOut bool
	shut    string
	reads   func(runtime.Object) error
	fails   func(error) bool
	born    string
	formed  string
}

func newTenant(t *testing.T) *tenant {
	t.Helper()
	return newTenantWith(t, func(*appsv1.StatefulSet) {})
}

func newTenantWith(t *testing.T, change func(*appsv1.StatefulSet)) *tenant {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "members-"}}
	if err := env.Client.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:            "v1.38.1",
			DatastoreClassName: "small",
			Endpoint:           lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := env.Client.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	secrets, err := etcdtest.Certificates(cp, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range secrets {
		if err := env.Client.Create(t.Context(), secret); err != nil {
			t.Fatal(err)
		}
	}
	n := &tenant{
		t: t, change: change, clock: clocktesting.NewFakePassiveClock(time.Now()), sent: &testenv.Requests{},
		in: etcd.Inputs{
			ControlPlane: cp,
			Class: &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: "small", UID: "c1a55000-0000-4000-8000-000000000001", Generation: 1},
				Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi")}},
			},
			Generation: 1, Members: 1, Revision: "test",
			HelperImage: "registry.example/lodia-etcd:test", EtcdImage: "registry.example/etcd:test",
		},
	}
	n.kubelet = etcdtest.New(t, env.Client, ns.Name, helper)
	n.etcd = &etcd.Client{Secrets: env.Client, Dial: n.kubelet.Dial}
	n.restart()
	n.build()
	return n
}

func (n *tenant) live() client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if n.reads != nil {
				obj.SetName(key.Name)
				if err := n.reads(obj); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if n.reads != nil {
				if err := n.reads(list); err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
	})
}

func cached() client.WithWatch {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		switch obj.(type) {
		case *corev1.Node, *corev1.PersistentVolume, *storagev1.StorageClass:
			return fmt.Errorf("%T %s is read from the cache", obj, key.Name)
		}
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		_, err := holds(obj)
		return err
	}})
}

func (n *tenant) restart() {
	n.members = &members.Reconciler{
		Client: n.sent.Writes(cached()), Reader: n.live(), Clock: n.clock,
		Etcd: &etcd.Client{Secrets: env.Client, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			switch {
			case n.shutOut:
				return nil, errors.New("the operator is shut out")
			case address == n.shut:
				return nil, errors.New("no route to host")
			}
			return n.kubelet.Dial(ctx, network, address)
		}},
	}
}

func (n *tenant) build() {
	n.t.Helper()
	stored := &appsv1.StatefulSet{}
	n.in.Stored = nil
	if err := env.Client.Get(n.t.Context(), n.key(contract.EtcdName("dev")), stored); err == nil {
		n.in.Stored = stored
	} else if !apierrors.IsNotFound(err) {
		n.t.Fatal(err)
	}
	set, err := etcd.StatefulSet(n.in)
	if err != nil {
		n.t.Fatal(err)
	}
	n.change(set)
	pass := objectwrite.Writer{Client: env.Client, Live: env.Client, Manager: contract.BuilderFieldManager, Memory: &objectwrite.Memory{}}.Pass(n.in.ControlPlane, false)
	if result := pass.Apply(n.t.Context(), objectwrite.Object{Render: set})[0]; result.Err() != nil || !result.Applied {
		n.t.Fatalf("the StatefulSet is not applied: %v", result.Err())
	}
}

func (n *tenant) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: n.in.ControlPlane.Namespace, Name: name}
}

func (n *tenant) get(obj client.Object, name string) {
	n.t.Helper()
	if err := env.Client.Get(n.t.Context(), n.key(name), obj); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) set() *appsv1.StatefulSet {
	n.t.Helper()
	set := &appsv1.StatefulSet{}
	n.get(set, contract.EtcdName("dev"))
	return set
}

func (n *tenant) pod() *corev1.Pod {
	n.t.Helper()
	return n.podOf(0)
}

func (n *tenant) podOf(i int) *corev1.Pod {
	n.t.Helper()
	pod := &corev1.Pod{}
	if err := client.IgnoreNotFound(env.Client.Get(n.t.Context(), n.key(contract.EtcdPodName("dev", i)), pod)); err != nil {
		n.t.Fatal(err)
	}
	return pod
}

func (n *tenant) claim() *corev1.PersistentVolumeClaim {
	n.t.Helper()
	return n.claimOf(0)
}

func (n *tenant) claimOf(i int) *corev1.PersistentVolumeClaim {
	n.t.Helper()
	claim := &corev1.PersistentVolumeClaim{}
	if err := client.IgnoreNotFound(env.Client.Get(n.t.Context(), n.key(contract.EtcdClaimName("dev", i)), claim)); err != nil {
		n.t.Fatal(err)
	}
	return claim
}

func (n *tenant) records() etcd.Records {
	n.t.Helper()
	records, err := etcd.RecordsOf(n.set())
	if err != nil {
		n.t.Fatal(err)
	}
	return records
}

func (n *tenant) word() *etcdpage.Word {
	n.t.Helper()
	return n.wordOf(0)
}

func (n *tenant) wordOf(i int) *etcdpage.Word {
	n.t.Helper()
	word, err := etcdpage.ReadWord([]byte(n.podOf(i).Annotations[lodiav1alpha1.EtcdStartAnnotation]))
	if err != nil {
		n.t.Fatal(err)
	}
	return word
}

func (n *tenant) run() {
	n.t.Helper()
	if err := n.kubelet.Pass(n.t.Context(), n.key(contract.EtcdName("dev"))); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) pass() (ctrl.Result, []string) {
	n.t.Helper()
	n.sent.Take()
	if n.ends {
		n.restart()
	}
	ctx := logf.IntoContext(n.t.Context(), funcr.New(func(_, line string) {
		if n.says != nil {
			n.says(line)
		}
	}, funcr.Options{Verbosity: 1}))
	result, err := n.members.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
	if err != nil && (n.fails == nil || !n.fails(err)) {
		n.t.Fatalf("the pass fails: %v", err)
	}
	sent := n.sent.Take()
	if mayBeRefused := len(sent) > 0 && (strings.HasPrefix(sent[0], "create eviction") || strings.HasPrefix(sent[0], "delete ")); len(sent) > 1 && !mayBeRefused || len(sent) > 2 {
		n.t.Fatalf("one pass sends %q", sent)
	}
	n.holds()
	return result, sent
}

func (n *tenant) holds() {
	n.t.Helper()
	set := n.set()
	records, err := etcd.RecordsOf(set)
	if err != nil {
		n.t.Fatal(err)
	}
	born, formed := set.Annotations["lodia.io/etcd-born"], ""
	if f := records.Formed; f != nil {
		formed = fmt.Sprintf("%s from %s by etcd %s", f.Cluster, f.From, f.Minor)
	}
	if formed != "" && born == "" {
		n.t.Fatalf("the cluster %s is on record and no first one", formed)
	}
	if formed != "" && n.formed == "" && !slices.ContainsFunc([]int{0, 1, 2}, n.marked) {
		n.t.Fatalf("the cluster %s is on record before a claim says that it has held data", formed)
	}
	if n.born != "" && born != n.born || n.formed != "" && formed != n.formed {
		n.t.Fatalf("the record of %s, first %s, became %s, first %s", n.formed, n.born, formed, born)
	}
	n.born, n.formed = born, formed
	pod, word := n.pod(), n.word()
	switch start := records.Seeding; {
	case word == nil || formed != "":
	case start == nil || !slices.Contains(start.Words, word.ID):
		n.t.Fatalf("the pod carries the word %s, and the start on record is %+v", word.ID, start)
	case word.Go && start.Go != pod.UID && word.ID == start.Words[len(start.Words)-1]:
		n.t.Fatalf("the word on the pod %s has go, and the record names the pod %q", pod.UID, start.Go)
	}
}

func (n *tenant) until(what string, is func() bool) []string {
	n.t.Helper()
	var all []string
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		n.run()
		_, sent := n.pass()
		all = append(all, sent...)
		if is() {
			return all
		}
	}
	n.t.Fatalf("after two minutes it is not so that %s: %+v", what, n.set().Annotations)
	return nil
}

func (n *tenant) member() etcd.MemberSays {
	n.t.Helper()
	says := n.records().Says
	if says == nil {
		return etcd.MemberSays{}
	}
	return says.Members[0]
}

func (n *tenant) waits() string {
	n.t.Helper()
	says := n.records().Says
	if says == nil {
		return ""
	}
	return says.Waits
}

func (n *tenant) serves() bool {
	n.t.Helper()
	member := n.member()
	return n.records().Formed != nil && n.word() == nil && member.Serves && member.Pod == n.pod().UID && n.marked(0)
}

func (n *tenant) marked(i int) bool {
	n.t.Helper()
	return n.claimOf(i).Annotations["lodia.io/etcd-data"] == "true"
}

func (n *tenant) bears() {
	n.t.Helper()
	n.until("the cluster is on record and its member serves", n.serves)
}

func (n *tenant) replace() {
	n.t.Helper()
	n.drains(0)
	n.untilGone()
}

func (n *tenant) drains(i int) {
	n.t.Helper()
	if err := env.Client.Delete(n.t.Context(), n.podOf(i)); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) untilGone() {
	n.t.Helper()
	ends := func(i int) bool { return n.podOf(i).DeletionTimestamp != nil }
	for ends(0) || ends(1) || ends(2) {
		n.run()
	}
}

func (n *tenant) wipe() {
	n.t.Helper()
	n.wipes(0)
}

func (n *tenant) wipes(i int) {
	n.t.Helper()
	dir := n.kubelet.Volume(n.claimOf(i))
	files, err := os.ReadDir(dir)
	if err != nil {
		n.t.Fatal(err)
	}
	for _, file := range files {
		if err := os.RemoveAll(filepath.Join(dir, file.Name())); err != nil {
			n.t.Fatal(err)
		}
	}
}

func (n *tenant) after(time time.Duration) { n.clock.SetTime(n.clock.Now().Add(time)) }

func (n *tenant) passes(count int) []string {
	n.t.Helper()
	var all []string
	for range count {
		n.run()
		_, sent := n.pass()
		all = append(all, sent...)
	}
	return all
}

func (n *tenant) buildsANewerTemplate() {
	n.t.Helper()
	n.in.Class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	n.build()
}

func (n *tenant) marksTheClaim() {
	n.t.Helper()
	n.marksTheClaimOf(0)
}

func (n *tenant) marksTheClaimOf(i int) {
	n.t.Helper()
	if err := env.Client.Delete(n.t.Context(), n.claimOf(i)); err != nil {
		n.t.Fatal(err)
	}
	if n.claimOf(i).DeletionTimestamp.IsZero() {
		n.t.Fatal("the claim is not marked for deletion")
	}
}

func (n *tenant) holdsTheClaim(i int) (letsIt func()) {
	n.t.Helper()
	held := func(change func(client.Object, string) bool) {
		n.t.Helper()
		claim := n.claimOf(i)
		before := claim.DeepCopy()
		change(claim, "example.com/held")
		if err := env.Client.Patch(n.t.Context(), claim, client.MergeFrom(before)); err != nil {
			n.t.Fatal(err)
		}
	}
	held(controllerutil.AddFinalizer)
	return func() {
		n.t.Helper()
		held(controllerutil.RemoveFinalizer)
	}
}

func TestTheStandInMakesNoPodOnAClaimThatIsBeingDeleted(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.run()
	letsIt := n.holdsTheClaim(0)
	n.marksTheClaim()
	n.replace()
	n.run()
	claim := n.claim()
	if pod := n.pod(); pod.UID != "" {
		t.Errorf("the pod %s stands on the claim that ends since %s", pod.UID, claim.DeletionTimestamp)
	}
	letsIt()
	n.run()
	if n.claim().UID == claim.UID || n.pod().UID == "" {
		t.Errorf("once the claim is gone the next is %s, was %s, and its pod %q", n.claim().UID, claim.UID, n.pod().UID)
	}
}

func TestABirthPutsTheClusterThatEtcdReportsOnRecord(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	asked := &testenv.Requests{}
	n.members.Reader = asked.Server(env.Client)
	sent := n.until("the member serves", n.serves)
	dialed, err := n.members.Etcd.Connect(t.Context(), "dev", n.set(), n.pod())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dialed.Close() }()
	status, err := dialed.Status(t.Context(), dialed.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	cluster, member, records := etcdpage.ID(status.Header.GetClusterId()), etcdpage.ID(status.Header.GetMemberId()), n.records()
	formed := records.Formed
	if formed.Cluster != cluster || *records.Born != cluster || records.Seeding != nil {
		t.Errorf("the record has the cluster %s, the first %s and the start %+v, and etcd reports %s", formed.Cluster, records.Born, records.Seeding, cluster)
	}
	if formed.From != "empty" || formed.Minor != "3.7" || len(formed.Voters) != 1 || formed.Voters[0] != (etcd.Voter{Name: "dev-etcd-0", ID: member}) {
		t.Errorf("the record says %+v, want the minor 3.7, from empty, with dev-etcd-0 as %s", formed, member)
	}
	says := records.Says
	if m := says.Members[0]; !m.Votes || !m.Serves || *m.ID != member || m.State != "Runs" || m.Pod != n.pod().UID || m.Revision != n.set().Status.UpdateRevision || m.Says != "" {
		t.Errorf("of the member it says %+v", m)
	}
	if says.Cluster == nil || *says.Cluster != cluster || says.Waits != "" || len(says.Alarms) != 0 {
		t.Errorf("it says that the cluster %s answers with the alarms %q, and waits for %q", says.Cluster, says.Alarms, says.Waits)
	}
	if started := says.Started; started == nil || started.Cluster != cluster || started.From != "empty" || started.Member != "dev-etcd-0" || started.Word == "" {
		t.Errorf("it says that the start ended as %+v", started)
	}
	pod := slices.DeleteFunc(sent, func(request string) bool { return request != "patch Pod dev-etcd-0" })
	if len(pod) != 3 {
		t.Errorf("the pod was patched %d times, want the word, go and its removal", len(pod))
	}
	if live := asked.Take(); !slices.Equal(live, []string{
		"get PersistentVolumeClaim data-dev-etcd-0", "get PersistentVolumeClaim data-dev-etcd-1", "get PersistentVolumeClaim data-dev-etcd-2",
		"get PersistentVolumeClaim data-dev-etcd-0",
		"get StatefulSet dev-etcd", "get PersistentVolumeClaim data-dev-etcd-0",
	}) {
		t.Errorf("the birth reads %q past the cache, want each claim, its own for go on record, and the StatefulSet with it for go", live)
	}
}

func TestAFlagThatEtcdDoesNotKnowFailsTheBirth(t *testing.T) {
	t.Parallel()
	n := newTenantWith(t, func(set *appsv1.StatefulSet) {
		etcd := &set.Spec.Template.Spec.Containers[0]
		etcd.Command = append(etcd.Command, "--no-such-flag")
	})
	n.until("the etcd ends", func() bool { return strings.Contains(n.member().Says, "ended with the code") })
	if formed := n.records().Formed; formed != nil {
		t.Errorf("the cluster %s is on record", formed.Cluster)
	}
}

func TestTheNextPodOnTheSameVolumeLeavesTheClusterOnRecordAndGetsNoWord(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	first := n.pod().UID
	n.replace()
	sent := n.until("the next pod serves", n.serves)
	if n.pod().UID == first {
		t.Fatal("the pod is still the first")
	}
	if slices.ContainsFunc(sent, func(request string) bool { return request != "patch StatefulSet dev-etcd" }) {
		t.Errorf("under the next pod the controller sends %q", sent)
	}
}

func TestAFormedTenantWhoseVolumeIsEmptyWaitsForAPerson(t *testing.T) {
	t.Parallel()
	for _, under := range []string{"the living pod", "its successor"} {
		t.Run(under, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.bears()
			n.kubelet.Crash(n.pod().UID)
			n.wipe()
			if under == "its successor" {
				n.replace()
			}
			n.until("the page says NoData", func() bool { return n.member().State == "NoData" })
			if waits := n.waits(); !strings.Contains(waits, "holds no data of the etcd cluster "+n.records().Formed.Cluster.String()) || !strings.Contains(waits, "a person") {
				t.Errorf("it waits for %q", waits)
			}
			n.after(time.Hour)
			if sent := n.passes(10); len(sent) != 0 {
				t.Errorf("ten more passes send %q", sent)
			}
			if files, err := os.ReadDir(n.kubelet.Volume(n.claim())); err != nil || len(files) != 0 {
				t.Errorf("the empty volume has %v, %v", files, err)
			}
		})
	}
}

func TestABirthEndsTheSameUnderAControllerThatEndsAfterEachWrite(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	words := map[string]bool{}
	n.until("the member serves", func() bool {
		if start := n.records().Seeding; start != nil {
			for _, word := range start.Words {
				words[word] = true
			}
		}
		n.restart()
		return n.serves()
	})
	if len(words) != 1 {
		t.Errorf("the birth took the words %v, want one", slices.Collect(maps.Keys(words)))
	}
}

func TestABirthEndsTheSameWhenEachPatchFirstMeetsAConflict(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	conflicts, last := 0, ""
	n.sent.Answer = func(request string) error {
		if last == request {
			last = ""
			return nil
		}
		last = request
		conflicts++
		return apierrors.NewConflict(schema.GroupResource{}, "dev-etcd", errors.New("the object has been modified"))
	}
	n.bears()
	if conflicts < 6 {
		t.Errorf("%d patches met a conflict, want each of a birth", conflicts)
	}
}

type overtaken struct {
	client.Client
	by               func() error
	changed, refused int
}

func (o *overtaken) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	now := obj.DeepCopyObject().(client.Object)
	if err := errors.Join(o.by(), o.Get(ctx, client.ObjectKeyFromObject(obj), now)); err != nil {
		return err
	}
	if now.GetResourceVersion() != obj.GetResourceVersion() {
		o.changed++
	}
	err := o.Client.Patch(ctx, obj, patch, opts...)
	if apierrors.IsConflict(err) {
		o.refused++
	}
	return err
}

func TestOfTwoControllersOneMakesEachChangeAndTheOtherIsRefused(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	second := &members.Reconciler{Client: env.Client, Reader: env.Client, Clock: n.clock, Etcd: n.members.Etcd}
	first := &overtaken{Client: n.members.Client, by: func() error {
		_, err := second.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
		return err
	}}
	n.members.Client = first
	n.bears()
	if first.changed < 5 || first.refused != first.changed {
		t.Errorf("of %d changes to an object that the other had changed before, %d were refused", first.changed, first.refused)
	}
	if started := n.records().Says.Started; started == nil || started.Cluster != n.records().Formed.Cluster {
		t.Errorf("the start ended as %+v, and %s is on record", started, n.records().Formed.Cluster)
	}
}

func TestAVolumeEmptiedAfterGoGetsOneMoreWord(t *testing.T) {
	t.Parallel()
	for _, under := range []string{"the living pod", "its successor"} {
		t.Run(under, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.untilToldToGo()
			first := n.records().Seeding.Words
			n.untilRuns()
			n.kubelet.Crash(n.pod().UID)
			n.wipe()
			if under == "its successor" {
				n.replace()
			}
			var words []string
			n.until("the member serves", func() bool {
				if start := n.records().Seeding; start != nil {
					words = start.Words
				}
				return n.serves()
			})
			if len(words) != 2 || words[0] != first[0] || n.records().Says.Started.Word != words[1] {
				t.Errorf("after the words %v the start had %v, and ended by %s", first, words, n.records().Says.Started.Word)
			}
		})
	}
}

func (n *tenant) untilToldToGo() {
	n.t.Helper()
	n.until("the pod is told to go", func() bool { word := n.word(); return word != nil && word.Go })
}

func (n *tenant) holdsBackTheNote() (letsIt func()) {
	n.t.Helper()
	return n.holdsBackTheNoteIn(filepath.Join(filepath.Dir(n.kubelet.Volume(n.claim())), string(n.pod().UID), "own"))
}

func (n *tenant) holdsBackTheNoteIn(dir string) (letsIt func()) {
	n.t.Helper()
	inTheWay := filepath.Join(dir, "member.json.new")
	if err := os.Mkdir(inTheWay, 0o700); err != nil {
		n.t.Fatal(err)
	}
	return func() {
		if err := os.RemoveAll(inTheWay); err != nil {
			n.t.Fatal(err)
		}
	}
}

const unwritten = "Pod dev-etcd-0 is not ready until its helper has written its note: open "

func TestAClusterWhoseHelperCannotWriteItsNoteDoesNotGoOnRecord(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	letsIt := n.holdsBackTheNote()
	n.until("the note is waited for", func() bool { return strings.HasPrefix(n.waits(), unwritten) })
	n.after(time.Hour)
	n.passes(5)
	if formed := n.records().Formed; formed != nil {
		t.Errorf("the cluster %s is on record, and its helper has no note of the word", formed.Cluster)
	}
	letsIt()
	n.bears()
}

func TestAMemberThatServesAndCannotWriteItsNoteSaysSo(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.kubelet.NoImage = n.in.EtcdImage
	n.replace()
	n.run()
	letsIt := n.holdsBackTheNote()
	n.kubelet.NoImage = ""
	n.until("the note is waited for", func() bool { return n.serves() && strings.HasPrefix(n.waits(), unwritten) })
	letsIt()
	n.until("nothing is waited for", func() bool { return n.waits() == "" })
}

func TestAClusterGoesOnRecordOnlyOnceAnEmptiedVolumeWouldNotBeginItAgain(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	letsIt, answered := n.holdsBackTheNote(), 0
	n.until("the cluster is on record", func() bool {
		if answer, err := n.members.Etcd.Ask(t.Context(), "dev", n.set(), n.pod()); err == nil && answer.NotRead == nil {
			answered++
		}
		if answered == 5 {
			letsIt()
		}
		return n.records().Formed != nil
	})
	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	letsIt()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		n.run()
		page, err := n.members.Etcd.Page(t.Context(), n.pod())
		switch {
		case err != nil:
		case page.State == "NoData":
			return
		case page.State == "Runs":
			t.Fatalf("the cluster %s is on record and its volume was emptied, and an etcd runs there again", n.records().Formed.Cluster)
		}
	}
	t.Error("after half a minute the helper says neither NoData nor Runs")
}

func TestAClusterGoesOnRecordOnceThePageAnswers(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	n.members.Etcd.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		if strings.HasSuffix(address, ":2381") {
			return nil, &net.OpError{Op: "dial", Net: network, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
		}
		return n.kubelet.Dial(ctx, network, address)
	}
	n.until("the page is waited for", func() bool {
		return strings.HasPrefix(n.waits(), "Pod dev-etcd-0 begins a new etcd cluster, which goes on record once its page answers: ")
	})
	n.passes(3)
	if formed := n.records().Formed; formed != nil {
		t.Errorf("the cluster %s is on record, and its page has not named it", formed.Cluster)
	}
	n.members.Etcd.Dial = n.kubelet.Dial
	n.bears()
}

func TestATemplateThatLetsTheNoteBeWrittenReplacesThePodAfterAMinute(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	n.holdsBackTheNote()
	n.until("the note is waited for", func() bool { return strings.HasPrefix(n.waits(), unwritten) })
	stuck, word := n.pod().UID, n.records().Seeding.Words[0]
	n.buildsANewerTemplate()
	n.passes(3)
	n.after(time.Minute)
	if sent := n.passes(1); !slices.Equal(sent, []string{"delete Pod dev-etcd-0"}) {
		t.Errorf("after the minute it sends %q, and waits for %q", sent, n.waits())
	}
	n.bears()
	if started := n.records().Says.Started; n.pod().UID == stuck || started.Word != word {
		t.Errorf("the start ended with %+v on the pod %s, want the word %s and another pod than %s", started, n.pod().UID, word, stuck)
	}
}

func (n *tenant) untilRuns() {
	n.t.Helper()
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		n.run()
		answer, unasked := n.members.Etcd.Ask(n.t.Context(), "dev", n.set(), n.pod())
		page, unpaged := n.members.Etcd.Page(n.t.Context(), n.pod())
		if unasked == nil && answer.NotRead == nil && unpaged == nil && page.Cluster != nil {
			return
		}
	}
	n.t.Fatal("etcd does not run after a minute")
}

func TestAPodReplacedAfterGoBringsTheFirstWordsCluster(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	first := n.records().Seeding.Words
	n.untilRuns()
	n.kubelet.NoImage = n.in.EtcdImage
	n.replace()
	n.passes(3)
	if start := n.records().Seeding; start == nil || !slices.Equal(start.Words, first) {
		t.Errorf("before the next pod's etcd runs the start is %+v, and it began with the words %v", start, first)
	}
	n.kubelet.NoImage = ""
	n.bears()
	if started := n.records().Says.Started; started.Word != first[0] {
		t.Errorf("the start ended by %s, want %s", started.Word, first[0])
	}
}

func TestAWordThatTheKubeletLosesIsWrittenAgain(t *testing.T) {
	t.Parallel()
	goes := func(word string) bool { return strings.Contains(word, `"go":true`) }
	given := func(word string) bool { return word != "" && !goes(word) }
	for name, lost := range map[string]func(string) bool{"the word": given, "its go": goes} {
		t.Run(name+" once", func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.kubelet.Loses = func(word string) bool { return lost(word) && !strings.Contains(word, `"again":1`) }
			n.until("it is lost", func() bool {
				word := n.word()
				return word != nil && lost(n.pod().Annotations[lodiav1alpha1.EtcdStartAnnotation])
			})
			n.passes(2)
			n.after(5*time.Second - 1)
			if sent := n.passes(3); len(sent) != 0 {
				t.Errorf("before its five seconds the controller sends %q", sent)
			}
			n.after(1)
			if sent := n.passes(1); len(sent) != 1 || n.word().Again != 1 {
				t.Errorf("after them it sends %q, and the word is %+v", sent, n.word())
			}
			n.bears()
		})
		t.Run(name+" for good", func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.kubelet.Loses = lost
			n.until("it is lost", func() bool {
				word := n.word()
				return word != nil && lost(n.pod().Annotations[lodiav1alpha1.EtcdStartAnnotation])
			})
			for range 10 {
				n.passes(2)
				n.after(5 * time.Second)
			}
			if again := n.word().Again; again != 5 {
				t.Errorf("it was written again %d times, want 5", again)
			}
			if waits := n.waits(); !strings.Contains(waits, "does not see its annotation lodia.io/etcd-start") {
				t.Errorf("it waits for %q", waits)
			}
		})
	}
}

func ofAnotherControlPlane(set *appsv1.StatefulSet) {
	command := set.Spec.Template.Spec.Containers[0].Command
	command[slices.IndexFunc(command, func(arg string) bool { return strings.HasPrefix(arg, "--control-plane=") })] = "--control-plane=another"
}

func TestAPodThatWouldMakeAnotherClusterIsNotToldToGo(t *testing.T) {
	t.Parallel()
	n := newTenantWith(t, ofAnotherControlPlane)
	n.until("the word is tried", func() bool { return n.member().State == "Tried" })
	n.after(time.Hour)
	n.passes(5)
	start := n.records().Seeding
	peer := etcd.PeerURL(n.in.ControlPlane.Namespace, "dev", "dev-etcd-0")
	word := etcdpage.Word{ID: start.Words[0]}
	makes, reckoned := word.Cluster("another", peer), word.Cluster(string(n.in.ControlPlane.UID), peer)
	if start.Go != "" || n.word().Go || len(start.Words) != 1 {
		t.Errorf("the start is %+v, and the word %+v", start, n.word())
	}
	if waits := n.waits(); !strings.Contains(waits, makes.String()) || !strings.Contains(waits, reckoned.String()) {
		t.Errorf("it waits for %q, want %s and %s named", waits, makes, reckoned)
	}
}

func TestAWordOfNoStartIsTakenOff(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	stray, err := etcdpage.WriteWord(etcdpage.Word{ID: "stray", From: etcdpage.FromEmpty, Go: true})
	if err != nil {
		t.Fatal(err)
	}
	pod := n.pod()
	pod.Annotations = map[string]string{lodiav1alpha1.EtcdStartAnnotation: string(stray)}
	if err := env.Client.Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	if _, sent := n.pass(); !slices.Equal(sent, []string{"patch Pod dev-etcd-0"}) || n.word() != nil {
		t.Errorf("the pass sends %q, and the pod carries %+v", sent, n.word())
	}
}

func TestANewerRevisionEvictsThePodOnce(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	first := n.pod().UID
	n.buildsANewerTemplate()
	sent := n.until("the next pod serves", func() bool { return n.serves() && n.pod().UID != first })
	n.after(time.Hour)
	sent = append(sent, n.passes(5)...)
	evicted := slices.DeleteFunc(sent, func(request string) bool { return !strings.HasSuffix(request, " Pod dev-etcd-0") })
	if !slices.Equal(evicted, []string{"create eviction of Pod dev-etcd-0"}) || n.member().Revision != n.set().Status.UpdateRevision {
		t.Errorf("of the pod it sends %q, and the last is of the revision %s, want %s", evicted, n.member().Revision, n.set().Status.UpdateRevision)
	}
}

type stale struct {
	client.Client
	shows client.Object
}

func (s *stale) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if reflect.TypeOf(obj) == reflect.TypeOf(s.shows) && key.Name == s.shows.GetName() {
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(s.shows.DeepCopyObject()).Elem())
		return nil
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

type cutDown struct{ client.Client }

func ours(key, _ string) bool { return strings.HasPrefix(key, "lodia.io/") }

func (c cutDown) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := c.Client.Get(ctx, key, obj, opts...)
	maps.DeleteFunc(obj.GetAnnotations(), func(key, value string) bool { return !ours(key, value) })
	return err
}

func TestAnnotationsThatTheCacheLeavesOutStay(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.run()
	others := func() (of []map[string]string) {
		for _, obj := range []client.Object{n.set(), n.pod(), n.claim()} {
			annotations := obj.GetAnnotations()
			maps.DeleteFunc(annotations, ours)
			of = append(of, annotations)
		}
		return of
	}
	for _, obj := range []client.Object{n.set(), n.pod(), n.claim()} {
		before := obj.DeepCopyObject().(client.Object)
		annotations := map[string]string{"example.com/addresses": "10.0.0.1"}
		maps.Copy(annotations, obj.GetAnnotations())
		obj.SetAnnotations(annotations)
		if err := env.Client.Patch(t.Context(), obj, client.MergeFrom(before)); err != nil {
			t.Fatal(err)
		}
	}
	n.members.Client = cutDown{n.members.Client}
	had, words := others(), 0
	n.until("the cluster is on record and the word is off the pod", func() bool {
		if n.wordOf(0) != nil {
			words++
		}
		return words > 0 && n.wordOf(0) == nil && n.records().Formed != nil
	})
	if has := others(); !slices.EqualFunc(has, had, maps.Equal) {
		t.Errorf("beside Lodia's own the StatefulSet, the pod and the claim have the annotations %v, want %v", has, had)
	}
}

func TestACacheThatStillShowsThePodBeforeDoesNotEndTheNext(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	before := n.pod()
	n.buildsANewerTemplate()
	n.until("the next pod serves", func() bool { return n.serves() && n.pod().UID != before.UID })
	next := n.pod().UID
	n.members.Client = &stale{Client: n.members.Client, shows: before}
	n.pass()
	n.after(time.Minute)
	if _, sent := n.pass(); len(sent) != 0 {
		t.Errorf("the pass sends %q", sent)
	}
	if pod := n.pod(); pod.UID != next || !pod.DeletionTimestamp.IsZero() {
		t.Errorf("after it the pod is %s, which ends at %v, want %s", pod.UID, pod.DeletionTimestamp, next)
	}
}

func TestAPodStaysWhereOnlyTheCacheShowsTheGroundToReplaceIt(t *testing.T) {
	t.Parallel()
	for name, behind := range map[string]func(*tenant) client.Object{
		"the claim is marked for deletion": func(n *tenant) client.Object {
			claim := n.claim()
			n.buildsANewerTemplate()
			n.marksTheClaim()
			return claim
		},
		"the claim is another": func(n *tenant) client.Object {
			claim := n.claim()
			n.buildsANewerTemplate()
			claim.UID = "gone"
			return claim
		},
		"the claim is marked for deletion while nobody answers": func(n *tenant) client.Object {
			claim := n.claim()
			n.buildsANewerTemplate()
			n.shutOut = true
			n.passes(1)
			n.after(time.Minute)
			n.marksTheClaim()
			return claim
		},
		"the pod is of the newest template": func(n *tenant) client.Object {
			set, first := n.set(), n.pod().UID
			n.buildsANewerTemplate()
			n.until("the next pod serves", func() bool { return n.serves() && n.pod().UID != first })
			return set
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.bears()
			shows := behind(n)
			n.run()
			before := n.pod()
			n.members.Client = &stale{Client: n.members.Client, shows: shows}
			if _, sent := n.pass(); len(sent) != 0 {
				t.Errorf("the pass sends %q", sent)
			}
			if pod := n.pod(); pod.UID != before.UID || !pod.DeletionTimestamp.IsZero() {
				t.Errorf("the pod %s ends at %v", before.UID, pod.DeletionTimestamp)
			}
		})
	}
}

func TestARecordThatCannotBeReadStopsThePass(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"lodia.io/etcd-birth", "lodia.io/etcd-members", "lodia.io/etcd-born", "lodia.io/etcd-formed", "lodia.io/etcd-seeding", "lodia.io/etcd-says"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			set := n.set()
			set.Annotations[key] = "?"
			if err := env.Client.Update(t.Context(), set); err != nil {
				t.Fatal(err)
			}
			_, err := n.members.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
			if sent := n.sent.Take(); err == nil || !strings.Contains(err.Error(), key) || len(sent) != 0 {
				t.Errorf("the pass sends %q and ends with %v", sent, err)
			}
		})
	}
}

func TestAnObjectThatCannotBeReadStopsThePass(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	refused := errors.New("the cache is closed")
	for _, kind := range []client.Object{&appsv1.StatefulSet{}, &corev1.PersistentVolumeClaim{}, &corev1.Pod{}} {
		n.members.Client = interceptor.NewClient(n.sent.Writes(env.Client), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if reflect.TypeOf(obj) == reflect.TypeOf(kind) {
					return refused
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		n.sent.Take()
		_, err := n.members.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
		if sent := n.sent.Take(); !errors.Is(err, refused) || len(sent) != 0 {
			t.Errorf("without the %T the pass sends %q and ends with %v", kind, sent, err)
		}
	}
}

func TestAPanicOfAReadIsTheTenantsErrorWithItsStackInTheLog(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	n.members.Etcd = nil
	lines := make(chan string, 10)
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, line string) { lines <- line }, funcr.Options{}))
	n.sent.Take()
	_, err := n.members.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
	if sent := n.sent.Take(); err == nil || strings.Count(err.Error(), "panic: runtime error: ") != 2 || len(sent) != 0 {
		t.Errorf("the pass sends %q and ends with %v", sent, err)
	}
	close(lines)
	var logged []string
	for line := range lines {
		logged = append(logged, line)
	}
	for _, read := range []string{"etcd.(*Client).Page", "etcd.(*Client).Ask"} {
		if !slices.ContainsFunc(logged, func(line string) bool {
			return strings.Contains(line, "Observed a panic") && strings.Contains(line, read)
		}) {
			t.Errorf("no line of the log has the stack of %s: %q", read, logged)
		}
	}
}

func TestAnOlderPodThatNeverRunsIsReplacedAfterAMinute(t *testing.T) {
	t.Parallel()
	const broken = "registry.example/etcd:broken"
	for _, formed := range []bool{false, true} {
		t.Run(fmt.Sprintf("with a cluster on record %t", formed), func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			n.kubelet.NoImage = broken
			if formed {
				n.bears()
			}
			n.in.EtcdImage = broken
			n.build()
			n.until("the pod of the broken image stands", func() bool {
				pod := n.pod()
				return slices.ContainsFunc(pod.Spec.Containers, func(c corev1.Container) bool { return c.Image == broken }) && n.member().Pod == pod.UID
			})
			n.in.EtcdImage = "registry.example/etcd:mended"
			n.build()
			n.passes(1)
			stuck := n.pod().UID
			n.after(time.Minute - 1)
			if sent := n.passes(3); len(sent) != 0 {
				t.Errorf("within the minute the controller sends %q", sent)
			}
			n.after(1)
			if sent := n.passes(1); !slices.Equal(sent, []string{"delete Pod dev-etcd-0"}) {
				t.Errorf("after the minute it sends %q", sent)
			}
			n.bears()
			if n.pod().UID == stuck {
				t.Error("the pod still stands")
			}
		})
	}
}

func TestATemplateThatMendsABirthReplacesThePodAfterAMinute(t *testing.T) {
	t.Parallel()
	n := newTenantWith(t, ofAnotherControlPlane)
	n.until("the word is tried", func() bool { return n.member().State == "Tried" })
	stuck := n.pod().UID
	n.change = func(*appsv1.StatefulSet) {}
	n.build()
	n.passes(3)
	n.after(time.Minute - 1)
	if sent := n.passes(3); len(sent) != 0 {
		t.Errorf("within the minute the controller sends %q", sent)
	}
	n.after(1)
	if sent := n.passes(1); !slices.Equal(sent, []string{"delete Pod dev-etcd-0"}) {
		t.Errorf("after the minute it sends %q, and waits for %q", sent, n.waits())
	}
	n.bears()
	if n.pod().UID == stuck {
		t.Error("the pod still stands")
	}
}

func TestABirthEndsAfterAnOperatorThatWasBehindGaveTheNextPodAnOlderWord(t *testing.T) {
	t.Parallel()
	for _, recorded := range []int{1, 2} {
		t.Run(fmt.Sprintf("with %d words on record", recorded), func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			var before *appsv1.StatefulSet
			n.until("the pod that is told to go is on record", func() bool {
				start := n.records().Seeding
				if start != nil && start.Go == "" {
					before = n.set()
				}
				return start != nil && start.Go != ""
			})
			first := n.records().Seeding.Words[0]
			n.replace()
			if recorded == 2 {
				n.until("the next word is on record", func() bool { return len(n.records().Seeding.Words) == 2 })
			}
			behind := &members.Reconciler{Client: &stale{Client: env.Client, shows: before}, Reader: env.Client, Clock: n.clock, Etcd: n.members.Etcd}
			testenv.Eventually(t, func() error {
				n.run()
				if _, err := behind.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)}); err != nil {
					return err
				}
				page, err := n.members.Etcd.Page(t.Context(), n.pod())
				if err == nil && (page.State != "Tried" || page.Word != first) {
					err = fmt.Errorf("the next pod says %+v", page)
				}
				return err
			})
			n.bears()
			if started := n.records().Says.Started; started.Word == first {
				t.Errorf("the start ended by its first word %s, whose cluster was lost", first)
			}
		})
	}
}

func TestABirthEndsAfterAnOlderWordIsPutBesideTheDataOfTheNewest(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGo()
	older := n.records().Seeding.Words[0]
	n.replace()
	n.until("the newest word is told to go", func() bool {
		start, word := n.records().Seeding, n.word()
		return len(start.Words) == 2 && word != nil && word.Go && word.ID == start.Words[1]
	})
	newest, letsIt := n.records().Seeding.Words[1], n.holdsBackTheNote()
	n.until("the note is waited for", func() bool { return strings.HasPrefix(n.waits(), unwritten) })
	n.kubelet.Crash(n.pod().UID)
	n.puts(older)
	letsIt()
	n.until("the birth has ended", func() bool {
		if waits := n.waits(); strings.Contains(waits, "a person") {
			t.Fatalf("a person is sent: %s", waits)
		}
		return n.serves()
	})
	if started := n.records().Says.Started; started.Word != newest {
		t.Errorf("the start ended by the word %s, and the data is of %s", started.Word, newest)
	}
}

func (n *tenant) puts(word string) {
	n.t.Helper()
	text, err := etcdpage.WriteWord(etcdpage.Word{ID: word, From: etcdpage.FromEmpty})
	if err != nil {
		n.t.Fatal(err)
	}
	pod := n.pod()
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, lodiav1alpha1.EtcdStartAnnotation, string(text))
	if err := env.Client.Update(n.t.Context(), pod); err != nil {
		n.t.Fatal(err)
	}
}

func (n *tenant) untilThePage(what string, is func(*etcdpage.Page) bool) {
	n.t.Helper()
	var last *etcdpage.Page
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		n.run()
		page, err := n.members.Etcd.Page(n.t.Context(), n.pod())
		if err != nil {
			continue
		}
		if is(page) {
			return
		}
		last = page
	}
	n.t.Fatalf("after a minute the page does not say that %s: %+v", what, last)
}

func (n *tenant) untilToldToGoBy(words int) []string {
	n.t.Helper()
	var start *etcd.Seeding
	n.until(fmt.Sprintf("the pod is told to go by the word %d", words), func() bool {
		word := n.word()
		start = n.records().Seeding
		return start != nil && len(start.Words) == words && word != nil && word.Go && word.ID == start.Words[words-1]
	})
	return start.Words
}

type late struct {
	client.Client
	reached, lands chan struct{}
}

func (l *late) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*appsv1.StatefulSet); ok {
		close(l.reached)
		select {
		case <-l.lands:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return l.Client.Patch(ctx, obj, patch, opts...)
}

func (n *tenant) anotherSendsTheRecord() (lands func()) {
	n.t.Helper()
	named := func(page *etcdpage.Page) bool { return page.State == etcdpage.StateRuns && page.Cluster != nil }
	n.untilThePage("the cluster is noted", named)
	n.kubelet.Crash(n.pod().UID)
	n.untilThePage("the cluster is noted before its etcd is ready", named)
	testenv.Eventually(n.t, func() error {
		answer, err := n.members.Etcd.Ask(n.t.Context(), "dev", n.set(), n.pod())
		if err == nil {
			err = answer.NotRead
		}
		return err
	})
	l := &late{Client: env.Client, reached: make(chan struct{}), lands: make(chan struct{})}
	another := &members.Reconciler{Client: l, Reader: env.Client, Clock: n.clock, Etcd: n.members.Etcd}
	passes := func() error {
		_, err := another.Reconcile(n.t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
		return err
	}
	if err := passes(); err != nil || !n.marked(0) {
		n.t.Fatalf("the pass before the record ends with %v, and the claim is marked: %t", err, n.marked(0))
	}
	ended := make(chan error, 1)
	go func() { ended <- passes() }()
	select {
	case <-l.reached:
	case err := <-ended:
		n.t.Fatalf("the pass that was to send the record ends with %v", err)
	}
	return func() {
		n.t.Helper()
		close(l.lands)
		if err := <-ended; err != nil {
			n.t.Fatal(err)
		}
	}
}

func TestAClusterWhoseRecordIsOnItsWayDoesNotBeginAgainOnceItsVolumeIsEmptied(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	first := n.untilToldToGoBy(1)[0]
	n.untilRuns()
	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	second := n.untilToldToGoBy(2)[1]
	letsIt := n.holdsBackTheNoteIn(n.kubelet.Volume(n.claim()))
	n.until("the note is waited for", func() bool { return strings.HasPrefix(n.waits(), unwritten) })
	n.kubelet.Crash(n.pod().UID)
	n.puts(first)
	letsIt()
	n.untilThePage("an etcd runs on the data of the second word", func(page *etcdpage.Page) bool {
		if page.State == etcdpage.StateFailed && n.word().ID == first {
			n.pass()
		}
		return page.State == etcdpage.StateRuns
	})
	lands := n.anotherSendsTheRecord()

	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	n.puts(second)
	n.untilThePage("the volume is empty", func(page *etcdpage.Page) bool {
		return page.Word == second && (page.State == etcdpage.StateTried || page.State == etcdpage.StateNoData)
	})
	n.pass()
	lands()
	n.bears()
	if started := n.records().Says.Started; started.Word == first || started.Word == second {
		t.Errorf("the etcd of the word %s serves, and the volume was emptied after its cluster %s had begun", started.Word, started.Cluster)
	}
}

func (n *tenant) untilGoIsOnRecord(words int) {
	n.t.Helper()
	n.until(fmt.Sprintf("the record says go for the word %d", words), func() bool {
		start := n.records().Seeding
		return start != nil && len(start.Words) == words && start.Go != ""
	})
}

func TestNoWordGetsItsGoWhereOnlyTheCacheShowsItsStart(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilGoIsOnRecord(1)
	shows := func(change func(*appsv1.StatefulSet, *etcd.Records)) client.Reader {
		set, records := n.set(), n.records()
		change(set, &records)
		if err := records.Write(set); err != nil {
			t.Fatal(err)
		}
		return &stale{Client: env.Client, shows: set}
	}
	fails := func(with error) client.Reader {
		return interceptor.NewClient(env.Client, interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return with
			},
		})
	}
	for name, live := range map[string]client.Reader{
		"another word is the newest":   shows(func(_ *appsv1.StatefulSet, r *etcd.Records) { r.Seeding.Words = append(r.Seeding.Words, "another") }),
		"another pod is told to go":    shows(func(_ *appsv1.StatefulSet, r *etcd.Records) { r.Seeding.Go = "another" }),
		"no pod is told to go":         shows(func(_ *appsv1.StatefulSet, r *etcd.Records) { r.Seeding.Go = "" }),
		"the start has ended":          shows(func(_ *appsv1.StatefulSet, r *etcd.Records) { r.Seeding = nil }),
		"the StatefulSet is another":   shows(func(set *appsv1.StatefulSet, _ *etcd.Records) { set.UID = "another" }),
		"the StatefulSet is not there": fails(apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "statefulsets"}, "dev-etcd")),
	} {
		n.members.Reader = live
		if result, sent := n.pass(); len(sent) != 0 || result.RequeueAfter != time.Second {
			t.Fatalf("%s: the pass sends %q and comes again after %s, and the word is %+v", name, sent, result.RequeueAfter, n.word())
		}
	}
	refused := errors.New("the API server is away")
	n.members.Reader = fails(refused)
	n.sent.Take()
	_, err := n.members.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
	if sent := n.sent.Take(); !errors.Is(err, refused) || len(sent) != 0 {
		t.Errorf("without an answer the pass sends %q and ends with %v", sent, err)
	}
	n.members.Reader = env.Client
	if _, sent := n.pass(); !slices.Equal(sent, []string{"patch Pod dev-etcd-0"}) || !n.word().Go {
		t.Errorf("while the start stands the pass sends %q, and the word is %+v", sent, n.word())
	}
}

func TestNoPodIsToldToGoWhereOnlyTheCacheShowsThatItsClaimStays(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.until("there is a claim", func() bool { return n.claim().UID != "" })
	shows := func(change func(*corev1.PersistentVolumeClaim)) client.Reader {
		claim := n.claim()
		change(claim)
		return &stale{Client: env.Client, shows: claim}
	}
	fails := func(with error) client.Reader {
		return interceptor.NewClient(env.Client, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.PersistentVolumeClaim); ok {
					return with
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
	}
	refused := errors.New("the API server is away")
	n.fails = func(err error) bool { return errors.Is(err, refused) }
	live := map[string]client.Reader{
		"it is marked for deletion": shows(func(claim *corev1.PersistentVolumeClaim) { claim.DeletionTimestamp = new(metav1.Now()) }),
		"it is another":             shows(func(claim *corev1.PersistentVolumeClaim) { claim.UID = "another" }),
		"it is not there":           fails(apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"}, "data-dev-etcd-0")),
		"it cannot be read":         fails(refused),
	}
	n.members.Reader = live["it is marked for deletion"]
	n.until("the word is tried", func() bool {
		page, err := n.members.Etcd.Page(t.Context(), n.pod())
		return err == nil && page.State == etcdpage.StateTried
	})
	for _, goes := range []string{"patch StatefulSet dev-etcd", "patch Pod dev-etcd-0"} {
		for name, reader := range live {
			n.members.Reader = reader
			if _, sent := n.pass(); len(sent) != 0 {
				t.Fatalf("before %q, where %s, the pass sends %q", goes, name, sent)
			}
		}
		n.members.Reader = env.Client
		if _, sent := n.pass(); !slices.Equal(sent, []string{goes}) {
			t.Fatalf("while the claim stays the pass sends %q, want %q", sent, goes)
		}
	}
	if !n.word().Go {
		t.Errorf("the word is %+v", n.word())
	}
}

func TestABirthWhoseClaimIsDeletedBeforeGoBeginsOnTheNextClaim(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilGoIsOnRecord(1)
	claim, pod := n.claim().UID, n.pod().UID
	n.marksTheClaim()
	sent := n.until("there is another claim and another pod", func() bool {
		return n.claim().UID != "" && n.claim().UID != claim && n.pod().UID != "" && n.pod().UID != pod
	})
	if deleted := slices.DeleteFunc(sent, func(request string) bool { return !strings.HasPrefix(request, "delete") }); !slices.Equal(deleted, []string{"delete Pod dev-etcd-0"}) {
		t.Errorf("it deletes %q, want the pod alone", deleted)
	}
	n.bears()
}

func TestTheClaimThatTheNewClusterCanBeOnIsDeletedByAPersonAlone(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	first := n.untilToldToGoBy(1)[0]
	n.untilRuns()
	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	n.readOnly(0)
	n.until("a person is awaited", func() bool { return strings.HasPrefix(n.waits(), "the new etcd cluster can be on the volume of") })
	claim := n.claim().UID
	n.after(time.Hour)
	if sent := n.passes(3); len(sent) != 0 || n.claim().UID != claim || n.claim().DeletionTimestamp != nil {
		t.Errorf("it sends %q, and the claim ends at %v", sent, n.claim().DeletionTimestamp)
	}
	n.marksTheClaim()
	n.bears()
	if started := n.records().Says.Started; n.claim().UID == claim || started.Word == first {
		t.Errorf("the cluster of the word %s is on record on the claim %s, after the deletion of %s", started.Word, n.claim().UID, claim)
	}
}

func TestAnOperatorWithAnOlderStartBeginsNoClusterBesideTheOneThatGoesOnRecord(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.untilToldToGoBy(1)
	n.untilRuns()
	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	n.untilGoIsOnRecord(2)
	before, words := n.set(), n.records().Seeding.Words
	n.puts(words[0])
	n.untilThePage("the first word has been obeyed", func(page *etcdpage.Page) bool {
		return page.State == etcdpage.StateNoData && page.Word == words[0]
	})
	n.untilToldToGoBy(3)
	lands := n.anotherSendsTheRecord()

	n.kubelet.Crash(n.pod().UID)
	n.wipe()
	n.puts(words[1])
	n.untilThePage("the second word is tried", func(page *etcdpage.Page) bool {
		return page.State == etcdpage.StateTried && page.Word == words[1]
	})
	behind := &members.Reconciler{Client: &stale{Client: env.Client, shows: before}, Reader: env.Client, Clock: n.clock, Etcd: n.members.Etcd}
	if _, err := behind.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)}); err != nil {
		t.Fatal(err)
	}
	lands()
	formed := n.records().Formed
	if formed == nil {
		t.Fatal("the record of the third word's cluster was refused")
	}
	n.until("the data is awaited", func() bool {
		if answers := n.records().Says.Cluster; answers != nil && *answers != formed.Cluster {
			t.Fatalf("the cluster %s is on record, and %s has begun: %s", formed.Cluster, answers, n.waits())
		}
		return strings.Contains(n.waits(), "holds no data of the etcd cluster "+formed.Cluster.String())
	})
}

func TestARollLeavesThePodOfAClaimThatIsMarkedForDeletion(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	pod := n.pod().UID
	n.marksTheClaim()
	n.passes(1)
	const marked = "PersistentVolumeClaim data-dev-etcd-0 is marked for deletion"
	if waits := n.waits(); !strings.Contains(waits, marked) {
		t.Errorf("under a member that serves it waits for %q", waits)
	}
	n.buildsANewerTemplate()
	n.passes(3)
	n.after(time.Hour)
	n.passes(3)
	if n.pod().UID != pod || !n.pod().DeletionTimestamp.IsZero() {
		t.Error("the pod is replaced")
	}
	if waits := n.waits(); !strings.Contains(waits, marked) {
		t.Errorf("under one of an older template it waits for %q", waits)
	}
}

func TestNothingIsWrittenForATenantThatIsLeftAlone(t *testing.T) {
	t.Parallel()
	for name, leave := range map[string]func(*tenant){
		"the ControlPlane is paused": func(n *tenant) {
			n.in.ControlPlane.Spec.Paused = new(true)
			if err := env.Client.Update(n.t.Context(), n.in.ControlPlane); err != nil {
				n.t.Fatal(err)
			}
		},
		"the ControlPlane is being deleted": func(n *tenant) {
			n.in.ControlPlane.Finalizers = []string{"example.com/keep"}
			if err := env.Client.Update(n.t.Context(), n.in.ControlPlane); err != nil {
				n.t.Fatal(err)
			}
			if err := env.Client.Delete(n.t.Context(), n.in.ControlPlane); err != nil {
				n.t.Fatal(err)
			}
		},
		"the StatefulSet is another's": func(n *tenant) {
			set := n.set()
			set.OwnerReferences[0].UID = "another"
			if err := env.Client.Update(n.t.Context(), set); err != nil {
				n.t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newTenant(t)
			leave(n)
			for range 3 {
				if result, sent := n.pass(); len(sent) != 0 || result.RequeueAfter != 0 {
					t.Errorf("a pass sends %q and comes again after %s", sent, result.RequeueAfter)
				}
			}
		})
	}
}

func TestAnEtcdThatNeverAnswersHoldsUpNothingButItsOwnStep(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	silent, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close() }()
	n.members.Etcd.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		if strings.HasSuffix(address, ":2379") {
			address = silent.Addr().String()
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
		return n.kubelet.Dial(ctx, network, address)
	}
	began := time.Now()
	n.pass()
	if took := time.Since(began); took > 20*time.Second {
		t.Errorf("the pass takes %s", took)
	}
	if member := n.member(); member.State != "Runs" || member.Serves || !strings.Contains(member.Says, "its etcd does not answer: ") {
		t.Errorf("of the member it says %+v", member)
	}
}

func TestAStatefulSetMadeAnewOverALivingClusterRecordsItAsFound(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	cluster := n.records().Formed.Cluster
	if err := env.Client.Delete(t.Context(), n.set()); err != nil {
		t.Fatal(err)
	}
	n.in.Claims = []corev1.PersistentVolumeClaim{*n.claim()}
	n.born, n.formed = "", ""
	n.build()
	n.replace()
	n.bears()
	if records := n.records(); records.Formed.Cluster != cluster || *records.Born != cluster || records.Formed.From != "found" || records.Says.Started != nil {
		t.Errorf("the record says %+v, first %s, and the start ended as %+v, want the cluster %s as found", records.Formed, records.Born, records.Says.Started, cluster)
	}
}

func TestAnotherClusterThanTheOneOnRecordChangesNothing(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.bears()
	answers := n.records().Formed.Cluster
	set, records := n.set(), n.records()
	records.Formed.Cluster++
	if err := records.Write(set); err != nil {
		t.Fatal(err)
	}
	if err := env.Client.Update(t.Context(), set); err != nil {
		t.Fatal(err)
	}
	n.formed = ""
	n.buildsANewerTemplate()
	n.passes(2)
	n.after(time.Hour)
	if sent := n.passes(5); len(sent) != 0 {
		t.Errorf("the controller sends %q", sent)
	}
	if waits := n.waits(); !strings.Contains(waits, answers.String()) || !strings.Contains(waits, records.Formed.Cluster.String()) {
		t.Errorf("it waits for %q, want %s and %s named", waits, answers, records.Formed.Cluster)
	}
}

type withoutPods struct {
	client.Client
	passes int
}

func (w *withoutPods) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, pod := obj.(*corev1.Pod); pod && key.Name == "dev-etcd-0" && w.passes > 0 {
		w.passes--
		return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, key.Name)
	}
	return w.Client.Get(ctx, key, obj, opts...)
}

func TestAPodThatTheCacheLacksIsWaitedFor(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	held := &withoutPods{Client: n.members.Client, passes: 5}
	n.members.Client = held
	n.until("the pod is missed", func() bool { return n.waits() == "StatefulSet dev-etcd has no Pod dev-etcd-0 yet" })
	n.passes(held.passes)
	if start := n.records().Seeding; start == nil || len(start.Words) != 1 {
		t.Errorf("without the pod the start is %+v", start)
	}
	n.bears()
}

func TestAPodOfAnotherUnderTheMembersNameIsLeftAlone(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	another := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-0", Namespace: n.in.ControlPlane.Namespace, Labels: etcd.PodLabels("dev")},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "registry.example/another:test"}}},
	}
	if err := env.Client.Create(t.Context(), another); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		n.pass()
		n.after(time.Hour)
	}
	pod := n.pod()
	if pod.ResourceVersion != another.ResourceVersion {
		t.Errorf("the pod of another became %+v", pod.ObjectMeta)
	}
	if waits := n.waits(); waits != "StatefulSet dev-etcd has no Pod dev-etcd-0 yet" {
		t.Errorf("it waits for %q", waits)
	}
}

func TestAPassWaitsForACacheThatIsBehind(t *testing.T) {
	t.Parallel()
	n := newTenant(t)
	n.members.Record = testenv.Behind(t, n.in.ControlPlane)
	if result, sent := n.pass(); result.RequeueAfter != 100*time.Millisecond || len(sent) != 0 {
		t.Errorf("the pass sends %q and comes again after %s", sent, result.RequeueAfter)
	}
}
