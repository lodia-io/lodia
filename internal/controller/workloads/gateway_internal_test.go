// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/objectwrite"
)

var at = time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := gatewayv1.Install(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func ranked(namespace, name string, created time.Duration, gateway, api, konnectivity, tunnel string) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID(namespace + "/" + name), CreationTimestamp: metav1.NewTime(at.Add(created))},
		Spec: lodiav1alpha1.ControlPlaneSpec{Endpoint: lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
			ParentRef: lodiav1alpha1.ParentReference{Namespace: "gateways", Name: gateway, SectionName: "tls"},
			Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: lodiav1alpha1.Hostname(api), Konnectivity: lodiav1alpha1.Hostname(konnectivity), Tunnel: lodiav1alpha1.Hostname(tunnel)},
		}}},
	}
}

func TestAHostnameBelongsToTheFirstByAgeNamespaceAndName(t *testing.T) {
	t.Parallel()
	cp := ranked("b", "dev", time.Second, "shared", "api.x", "konnectivity.x", "tunnel.x")
	deleting := ranked("a", "deleting", -time.Hour, "shared", "api.x", "konnectivity.x", "tunnel.x")
	deleting.DeletionTimestamp, deleting.Finalizers = new(metav1.NewTime(at)), []string{"lodia.io/datastore"}
	others := []*lodiav1alpha1.ControlPlane{
		ranked("z", "older", 0, "shared", "api.x", "other.a", "other.b"),
		ranked("z", "oldest", -time.Second, "shared", "other.c", "api.x", "other.d"),
		ranked("a", "same-second", time.Second, "shared", "other.e", "konnectivity.x", "other.f"),
		ranked("b", "cp", time.Second, "shared", "tunnel.x", "other.g", "other.h"),
		ranked("b", "zz", time.Second, "shared", "other.i", "other.j", "tunnel.x"),
		ranked("a", "younger", 2*time.Second, "shared", "konnectivity.x", "other.k", "other.l"),
		ranked("a", "elsewhere", -time.Hour, "other", "api.x", "konnectivity.x", "tunnel.x"),
		deleting,
	}
	builder := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(cp)
	for _, o := range others {
		builder = builder.WithObjects(o)
	}
	p := &Parts{Client: builder.Build()}
	owners, err := p.owners(t.Context(), cp)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for hostname, owner := range owners {
		got[hostname] = owner.Namespace + "/" + owner.Name
	}
	want := map[string]string{"api.x": "z/oldest", "konnectivity.x": "a/same-second", "tunnel.x": "b/cp"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("the owners are %v, want %v", got, want)
	}

	first := ranked("b", "cp", time.Second, "shared", "tunnel.x", "other.g", "other.h")
	p = &Parts{Client: fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(first, cp).Build()}
	if owners, err := p.owners(t.Context(), first); err != nil || len(owners) != 0 {
		t.Errorf("the first to name tunnel.x has the owners %v, %v", owners, err)
	}
}

func TestARouteHoldsTheNamesItsListenersIntersectAtThePort(t *testing.T) {
	t.Parallel()
	gw := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Namespace: "gateways", Name: "shared"},
		Spec: gatewayv1.GatewaySpec{Listeners: []gatewayv1.Listener{
			{Name: "wild", Port: 443, Hostname: new(gatewayv1.Hostname("*.zone"))},
			{Name: "api", Port: 443, Hostname: new(gatewayv1.Hostname("api.t.zone"))},
			{Name: "other", Port: 8443, Hostname: new(gatewayv1.Hostname("*.zone"))},
			{Name: "any", Port: 9443},
		}},
	}
	parent := func(change func(*gatewayv1.ParentReference)) gatewayv1.ParentReference {
		p := gatewayv1.ParentReference{Namespace: new(gatewayv1.Namespace("gateways")), Name: "shared"}
		change(&p)
		return p
	}
	section := func(name string) func(*gatewayv1.ParentReference) {
		return func(p *gatewayv1.ParentReference) { p.SectionName = new(gatewayv1.SectionName(name)) }
	}
	every := func(*gatewayv1.ParentReference) {}
	for _, c := range []struct {
		name      string
		namespace string
		parent    gatewayv1.ParentReference
		hostnames []gatewayv1.Hostname
		port      int32
		want      []string
	}{
		{"a name on the wildcard listener", "t", parent(section("wild")), []gatewayv1.Hostname{"api.t.zone"}, 443, []string{"api.t.zone"}},
		{"a name two labels under the wildcard", "t", parent(section("wild")), []gatewayv1.Hostname{"deep.api.t.zone"}, 443, []string{"deep.api.t.zone"}},
		{"a wildcard on the wildcard listener", "t", parent(section("wild")), []gatewayv1.Hostname{"*.zone"}, 443, nil},
		{"a wildcard on the exact listener", "t", parent(section("api")), []gatewayv1.Hostname{"*.zone"}, 443, []string{"api.t.zone"}},
		{"a wildcard on every listener of the port", "t", parent(every), []gatewayv1.Hostname{"*.zone"}, 443, []string{"api.t.zone"}},
		{"a wildcard by port", "t", parent(func(p *gatewayv1.ParentReference) { p.Port = new(gatewayv1.PortNumber(443)) }), []gatewayv1.Hostname{"*.zone"}, 443, []string{"api.t.zone"}},
		{"another port", "t", parent(func(p *gatewayv1.ParentReference) { p.Port = new(gatewayv1.PortNumber(8443)) }), []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
		{"a listener of another port", "t", parent(section("other")), []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
		{"no intersection", "t", parent(section("wild")), []gatewayv1.Hostname{"api.t.example.org"}, 443, nil},
		{"no hostnames on the exact listener", "t", parent(section("api")), nil, 443, []string{"api.t.zone"}},
		{"a listener without a hostname", "t", parent(section("any")), []gatewayv1.Hostname{"api.t.example.org"}, 9443, []string{"api.t.example.org"}},
		{"the route's own namespace", "gateways", gatewayv1.ParentReference{Name: "shared", SectionName: new(gatewayv1.SectionName("wild"))}, []gatewayv1.Hostname{"api.t.zone"}, 443, []string{"api.t.zone"}},
		{"another namespace by default", "t", gatewayv1.ParentReference{Name: "shared", SectionName: new(gatewayv1.SectionName("wild"))}, []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
		{"another Gateway", "t", parent(func(p *gatewayv1.ParentReference) { p.Name = "private" }), []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
		{"another kind", "t", parent(func(p *gatewayv1.ParentReference) { p.Kind = new(gatewayv1.Kind("Service")) }), []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
		{"another group", "t", parent(func(p *gatewayv1.ParentReference) { p.Group = new(gatewayv1.Group("example.com")) }), []gatewayv1.Hostname{"api.t.zone"}, 443, nil},
	} {
		route := &gatewayv1.TLSRoute{
			ObjectMeta: metav1.ObjectMeta{Namespace: c.namespace, Name: "r"},
			Spec:       gatewayv1.TLSRouteSpec{CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{c.parent}}, Hostnames: c.hostnames},
		}
		if got := held(route, gw, c.port); !slices.Equal(got, c.want) {
			t.Errorf("%s: the route holds %v, want %v", c.name, got, c.want)
		}
	}
}

func TestAGatewayEventPassesWhatTheListenerCheckReads(t *testing.T) {
	t.Parallel()
	base := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Generation: 1},
		Status: gatewayv1.GatewayStatus{Listeners: []gatewayv1.ListenerStatus{{
			Name:           "tls",
			SupportedKinds: []gatewayv1.RouteGroupKind{{Kind: "TLSRoute"}},
			AttachedRoutes: 3,
			Conditions:     []metav1.Condition{{Type: "Programmed", Status: metav1.ConditionTrue, Reason: "Programmed"}},
		}}},
	}
	for name, c := range map[string]struct {
		change func(*gatewayv1.Gateway)
		want   bool
	}{
		"a new generation":         {func(gw *gatewayv1.Gateway) { gw.Generation = 2 }, true},
		"a listener's condition":   {func(gw *gatewayv1.Gateway) { gw.Status.Listeners[0].Conditions[0].Status = metav1.ConditionFalse }, true},
		"a listener's kinds":       {func(gw *gatewayv1.Gateway) { gw.Status.Listeners[0].SupportedKinds = nil }, true},
		"another attachedRoutes":   {func(gw *gatewayv1.Gateway) { gw.Status.Listeners[0].AttachedRoutes = 4 }, false},
		"the Gateway's conditions": {func(gw *gatewayv1.Gateway) { gw.Status.Conditions = []metav1.Condition{{Type: "Programmed"}} }, false},
		"a label":                  {func(gw *gatewayv1.Gateway) { gw.Labels = map[string]string{"example.com/team": "a"} }, false},
	} {
		after := base.DeepCopy()
		c.change(after)
		if got := listenersChanged.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: after}); got != c.want {
			t.Errorf("%s: a pass %t, want %t", name, got, c.want)
		}
	}
}

func TestAWriteWaitsForItsHostnamesFenceUntilThePasssDeadlineAndForNoOther(t *testing.T) {
	t.Parallel()
	cp := ranked("t", "dev", 0, "shared", "api.x", "konnectivity.x", "tunnel.x")
	gw := &gatewayv1.Gateway{ObjectMeta: metav1.ObjectMeta{Namespace: "gateways", Name: "shared"}}
	var reads atomic.Int32
	read := errors.New("read")
	p := &Parts{Reader: interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme(t)).Build(), interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			reads.Add(1)
			return read
		},
	})}
	held := p.fences.Of("api.x")
	if held == p.fences.Of("konnectivity.x") {
		t.Fatal("api.x and konnectivity.x fall on one fence: take two names that do not")
	}
	if err := held.Acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	writes := (objectwrite.Writer{Memory: &objectwrite.Memory{}}).Pass(cp, false)
	written := func(timeout time.Duration, route *gatewayv1.TLSRoute) error {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		result, _ := p.write(ctx, cp, writes, gw, 443, route, objectwrite.Result{})
		return result.Failed
	}
	api, konnectivity := routes(cp)[0], routes(cp)[1]
	if err := written(100*time.Millisecond, api); !errors.Is(err, context.DeadlineExceeded) || reads.Load() != 0 {
		t.Errorf("a write while another holds its hostname's fence returned %v after %d reads, want the deadline before any", err, reads.Load())
	}
	if err := written(10*time.Second, konnectivity); !errors.Is(err, read) {
		t.Errorf("a write of another hostname on the Gateway meanwhile returned %v, want the read's error", err)
	}
	held.Release()
	if err := written(10*time.Second, api); !errors.Is(err, read) {
		t.Errorf("a write once its hostname's fence is free returned %v, want the read's error", err)
	}
}

func TestAPartThatCannotReadLeavesItsConditionUnderARefusalOfAnEarlierPass(t *testing.T) {
	t.Parallel()
	cp := ranked("t", "dev", 0, "shared", "api.x", "konnectivity.x", "tunnel.x")
	for _, conditionType := range []string{lodiav1alpha1.ConditionRoutesReady, lodiav1alpha1.ConditionAPIServerReady} {
		cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "it serves; a refusal"})
	}
	gw := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Namespace: "gateways", Name: "shared"},
		Spec: gatewayv1.GatewaySpec{Listeners: []gatewayv1.Listener{
			{Name: "tls", Port: 443, Protocol: gatewayv1.TLSProtocolType, TLS: &gatewayv1.ListenerTLSConfig{Mode: new(gatewayv1.TLSModePassthrough)}},
		}},
	}
	type laid interface {
		Lay(*lodiav1alpha1.ControlPlane, *objectwrite.Pass)
	}
	routed := func(p *Parts, writes *objectwrite.Pass) (laid, error) {
		out := &Exposed{}
		return out, p.gateway(t.Context(), cp, writes, out)
	}
	deployed := func(p *Parts, writes *objectwrite.Pass) (laid, error) {
		out := p.Deploy(t.Context(), cp, writes, &Memory{}, &Exposed{}, &pki.Answered{Answer: &pki.Answer{}}, true)
		return out, out.Err
	}
	unread := errors.New("injected: no read")
	for _, c := range []struct {
		name    string
		of      runtime.Object
		part    func(*Parts, *objectwrite.Pass) (laid, error)
		refused objectwrite.Object
	}{
		{"the Gateway", &gatewayv1.Gateway{}, routed, objectwrite.Object{Render: routes(cp)[0], Condition: lodiav1alpha1.ConditionRoutesReady}},
		{"the ControlPlanes that share it", &lodiav1alpha1.ControlPlaneList{}, routed, objectwrite.Object{Render: routes(cp)[0], Condition: lodiav1alpha1.ConditionRoutesReady}},
		{"a Deployment", &appsv1.Deployment{}, deployed, objectwrite.Object{Render: service(cp), Condition: lodiav1alpha1.ConditionAPIServerReady}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fails := func(obj runtime.Object) bool { return reflect.TypeOf(obj) == reflect.TypeOf(c.of) }
			reader := interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(gw).Build(), interceptor.Funcs{
				Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if fails(obj) {
						return unread
					}
					return w.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if fails(list) {
						return unread
					}
					return w.List(ctx, list, opts...)
				},
			})
			writes := (objectwrite.Writer{Client: reader, Memory: &objectwrite.Memory{}}).Pass(cp, false)
			writes.Judge(c.refused, objectwrite.Result{Name: "an object", Refused: errors.New("denied by a policy")})
			found, err := c.part(&Parts{Client: reader, GatewayAPI: true}, writes)
			if !errors.Is(err, unread) {
				t.Fatalf("the part returned %v, want the read's error", err)
			}
			next := cp.DeepCopy()
			found.Lay(next, writes)
			if !equality.Semantic.DeepEqual(next.Status.Conditions, cp.Status.Conditions) {
				t.Errorf("the conditions are\n%+v, want them left at\n%+v", next.Status.Conditions, cp.Status.Conditions)
			}
		})
	}
}

func TestANewLeaderSaysWhyTheListenerTakesNoRouteOverARefusalOnRecord(t *testing.T) {
	t.Parallel()
	cp := ranked("t", "dev", 0, "shared", "api.x", "konnectivity.x", "tunnel.x")
	cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionRoutesReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the API server refuses TLSRoute dev-tunnel"}}
	writes := (objectwrite.Writer{Memory: &objectwrite.Memory{}}).Pass(cp, false)
	out := &Exposed{}
	if err := (&Parts{}).gateway(t.Context(), cp, writes, out); err != nil {
		t.Fatal(err)
	}
	out.Lay(cp, writes)
	if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionRoutesReady); c.Reason != lodiav1alpha1.ReasonGatewayUnsupported {
		t.Errorf("RoutesReady is %+v, want GatewayUnsupported", c)
	}
}

func TestTheCacheGivesAWriteTheRoutesThatMayHoldItsHostnameAndNoOther(t *testing.T) {
	t.Parallel()
	route := func(name string, hostnames ...gatewayv1.Hostname) *gatewayv1.TLSRoute {
		return &gatewayv1.TLSRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name}, Spec: gatewayv1.TLSRouteSpec{Hostnames: hostnames}}
	}
	cache := fake.NewClientBuilder().WithScheme(scheme(t)).WithIndex(&gatewayv1.TLSRoute{}, hostnamesIndex, routeHostnames).WithObjects(
		route("exact", "api.dev.example.com"),
		route("parent", "*.dev.example.com"),
		route("grandparent", "*.example.com"),
		route("top", "*.com"),
		route("bare"),
		route("several", "other.example.org", "api.dev.example.com"),
		route("sibling", "konnectivity.dev.example.com"),
		route("deeper", "*.api.dev.example.com"),
		route("elsewhere", "*.example.org"),
	).Build()
	p := &Parts{Client: cache}
	got, err := p.mayHold(t.Context(), false, "api.dev.example.com")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, route := range got {
		names = append(names, route.Name)
	}
	slices.Sort(names)
	if want := []string{"bare", "exact", "grandparent", "parent", "several", "top"}; !slices.Equal(names, want) {
		t.Errorf("the cache gave %v, want %v", names, want)
	}
}
