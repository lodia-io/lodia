// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/statuswrite"
)

// gateway returns the refusals of its writes, too.
// Where a read fails it finds nothing, and RoutesReady stays as it is.
func (p *Parts) gateway(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, out *Exposed) error {
	var known *lodiav1alpha1.EndpointStatus
	if cp.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		known = &cp.Status.Endpoint
	}
	gw, listener, problem, err := p.listener(ctx, cp, known)
	if err != nil {
		return err
	}
	routed := &finding{conditionType: lodiav1alpha1.ConditionRoutesReady, found: statuswrite.Found{Counted: problem, Behind: p.Held(cp)}}
	if problem != nil {
		out.routes, out.Again = routed, time.Minute
		// No route is rendered for such a listener, so nothing stands against one any more.
		writes.Whole(routed.conditionType)
		if known == nil {
			ref := cp.Spec.Endpoint.Gateway.ParentRef
			out.awaited = new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint,
				fmt.Sprintf("no endpoint until listener %s of Gateway %s/%s can take the routes, which RoutesReady says", ref.SectionName, ref.Namespace, ref.Name)))
		}
		return nil
	}
	// A published endpoint never moves: the serving certificate names it, and every kubelet dials it.
	if known == nil {
		out.endpoint = gatewayEndpoint(cp, listener.Port)
	}
	owners, err := p.owners(ctx, cp)
	if err != nil {
		return err
	}
	out.routes = routed
	refusals, failed := p.attach(ctx, cp, writes, gw, listener.Port, owners, out)
	routed.found.Behind = routed.found.Behind || failed != nil
	return errors.Join(refusals, failed)
}

func gatewayEndpoint(cp *lodiav1alpha1.ControlPlane, port int32) *lodiav1alpha1.EndpointStatus {
	hostnames := cp.Spec.Endpoint.Gateway.Hostnames
	return &lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: string(hostnames.APIServer), Port: port},
		Konnectivity: lodiav1alpha1.HostPort{Host: string(hostnames.Konnectivity), Port: port},
		InCluster:    lodiav1alpha1.HostPort{Host: cp.Spec.AdvertiseAddress(), Port: kubernetesPort},
		Tunnel:       lodiav1alpha1.HostPort{Host: string(hostnames.Tunnel), Port: port},
	}
}

// listener does not check whether the listener admits the namespace: the Gateway answers that in the status of the routes.
func (p *Parts) listener(ctx context.Context, cp *lodiav1alpha1.ControlPlane, published *lodiav1alpha1.EndpointStatus) (*gatewayv1.Gateway, gatewayv1.Listener, *metav1.Condition, error) {
	ref := cp.Spec.Endpoint.Gateway.ParentRef
	if !p.GatewayAPI {
		return nil, gatewayv1.Listener{}, notServing(lodiav1alpha1.ReasonGatewayUnsupported,
			"the management cluster did not serve TLSRoute and Gateway at gateway.networking.k8s.io/v1 when the operator started, the only time it looks: restart the operator once they are served"), nil
	}
	gw := &gatewayv1.Gateway{}
	if err := p.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, gw); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, gatewayv1.Listener{}, notServing(lodiav1alpha1.ReasonGatewayNotFound, fmt.Sprintf("Gateway %s/%s does not exist", ref.Namespace, ref.Name)), nil
		}
		return nil, gatewayv1.Listener{}, nil, err
	}
	unsupported := func(format string, args ...any) (*gatewayv1.Gateway, gatewayv1.Listener, *metav1.Condition, error) {
		name := fmt.Sprintf("listener %s of Gateway %s/%s ", ref.SectionName, ref.Namespace, ref.Name)
		return nil, gatewayv1.Listener{}, notServing(lodiav1alpha1.ReasonGatewayUnsupported, name+fmt.Sprintf(format, args...)), nil
	}
	i := slices.IndexFunc(gw.Spec.Listeners, func(l gatewayv1.Listener) bool { return string(l.Name) == ref.SectionName })
	if i < 0 {
		return unsupported("does not exist")
	}
	listener := gw.Spec.Listeners[i]
	if listener.Protocol != gatewayv1.TLSProtocolType {
		return unsupported("has protocol %s, not TLS", listener.Protocol)
	}
	if listener.TLS == nil || ptr.Deref(listener.TLS.Mode, "") != gatewayv1.TLSModePassthrough {
		return unsupported("is not in Passthrough mode")
	}
	for _, hostname := range hostnames(cp) {
		if l := ptr.Deref(listener.Hostname, ""); l != "" && string(l) != hostname && !matches(string(l), hostname) {
			return unsupported("has the hostname %s, which does not cover %s", l, hostname)
		}
	}
	if status := slices.IndexFunc(gw.Status.Listeners, func(s gatewayv1.ListenerStatus) bool { return string(s.Name) == ref.SectionName }); status >= 0 {
		s := gw.Status.Listeners[status]
		if !slices.ContainsFunc(s.SupportedKinds, func(k gatewayv1.RouteGroupKind) bool {
			return ptr.Deref(k.Group, gatewayv1.GroupName) == gatewayv1.GroupName && k.Kind == "TLSRoute"
		}) {
			return unsupported("does not take TLSRoutes, by its status")
		}
		for _, t := range []gatewayv1.ListenerConditionType{gatewayv1.ListenerConditionAccepted, gatewayv1.ListenerConditionProgrammed} {
			if c := meta.FindStatusCondition(s.Conditions, string(t)); c != nil && c.Status == metav1.ConditionFalse {
				return unsupported("is not %s: %s", t, c.Reason)
			}
		}
	}
	if published != nil && listener.Port != published.APIServer.Port {
		return unsupported("is at port %d, and the endpoint, which never moves, was published at port %d", listener.Port, published.APIServer.Port)
	}
	return gw, listener, nil, nil
}

func hostnames(cp *lodiav1alpha1.ControlPlane) []string {
	h := cp.Spec.Endpoint.Gateway.Hostnames
	return []string{string(h.APIServer), string(h.Konnectivity), string(h.Tunnel)}
}

func gatewayOf(cp *lodiav1alpha1.ControlPlane) types.NamespacedName {
	ref := cp.Spec.Endpoint.Gateway.ParentRef
	return types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}
}

func notServing(reason, message string) *metav1.Condition {
	return &metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// attach takes all three routes away while another ControlPlane owns one of the hostnames
// (docs/decisions/api-exposure.md).
func (p *Parts) attach(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, gw *gatewayv1.Gateway, port int32, owners map[string]*lodiav1alpha1.ControlPlane, out *Exposed) (refusals, failed error) {
	routed := out.routes
	// Nothing tells when another owner lets go, and a Gateway that takes a route again says so in an event.
	defer func() {
		if routed.found.Counted == nil || routed.found.Counted.Status != metav1.ConditionTrue {
			out.Again = time.Minute
		}
	}()
	if len(owners) > 0 {
		for _, route := range routes(cp) {
			failed = errors.Join(failed, writes.Delete(ctx, route))
		}
		if p.BackendTrafficPolicy {
			failed = errors.Join(failed, writes.Delete(ctx, konnectivityPolicy(cp)))
		}
		writes.Whole(routed.conditionType)
		var named []string
		for _, hostname := range hostnames(cp) {
			if owner, ok := owners[hostname]; ok {
				named = append(named, fmt.Sprintf("%s by ControlPlane %s/%s (UID %s)", hostname, owner.Namespace, owner.Name, owner.UID))
			}
		}
		routed.found.Awaited = notServing(lodiav1alpha1.ReasonHostnameConflict,
			fmt.Sprintf("hostnames named first on Gateway %s/%s by another ControlPlane: %s; no route of this ControlPlane is applied until they are free", gw.Namespace, gw.Name, strings.Join(named, ", ")))
		return nil, failed
	}
	// absent are the reasons of what is not there, whose first comes first in the condition.
	var absent, unaccepted []string
	whole, ours := true, map[string]bool{}
	note := func(result objectwrite.Result) {
		refusals, failed = errors.Join(refusals, result.Refused), errors.Join(failed, result.Failed)
		whole = whole && result.Stored != nil
		switch {
		case result.Owner != nil:
			absent = append(absent, lodiav1alpha1.ReasonObjectsControlledElsewhere)
		case result.Refused != nil && result.Stored == nil:
			absent = append(absent, lodiav1alpha1.ReasonRefused)
		}
	}
	for _, desired := range routes(cp) {
		route := objectwrite.Object{Render: desired, Condition: routed.conditionType}
		result := writes.Look(ctx, route)[0]
		current, _ := result.Stored.(*gatewayv1.TLSRoute)
		switch {
		case result.Failed != nil || result.Owner != nil:
		// A route that is as rendered is not sent, so that a pass that changes nothing never takes the Gateway's fence.
		case current != nil && unchanged(current, desired):
			writes.Judge(route, objectwrite.Result{Name: result.Name, Applied: true})
		case current != nil && p.Held(cp):
			out.tries = append(out.tries, route)
		default:
			var conflict *metav1.Condition
			if result, conflict = p.write(ctx, cp, writes, gw, port, desired, result); conflict != nil {
				whole, absent = false, append(absent, conflict.Reason)
				routed.found.Refused = append(routed.found.Refused, *conflict)
				continue
			}
			writes.Judge(route, result)
			current, _ = result.Stored.(*gatewayv1.TLSRoute)
		}
		note(result)
		if current == nil {
			continue
		}
		ours[desired.Name] = true
		if message := notAccepted(current, cp.Spec.Endpoint.Gateway.ParentRef); message != "" {
			unaccepted = append(unaccepted, message)
		}
	}
	// It takes no fence: it claims no hostname, and once the cache held its write, the fence would take every route for cached.
	// Without this ControlPlane's own route it would be for another's.
	if policy := (objectwrite.Object{Render: konnectivityPolicy(cp), Condition: routed.conditionType}); p.BackendTrafficPolicy && ours[konnectivityRoute(cp.Name)] {
		note(writes.Apply(ctx, policy)[0])
		out.tries = append(out.tries, policy)
	}
	writes.Whole(routed.conditionType)
	if len(absent) > 0 {
		routed.first = slices.MinFunc(absent, func(a, b string) int { return cmp.Compare(rank(a), rank(b)) })
	}
	switch message := strings.Join(unaccepted, "; "); {
	case !whole:
		if message != "" {
			routed.found.Notes = []metav1.Condition{{Message: message}}
		}
	case message != "":
		routed.found.Counted = notServing(lodiav1alpha1.ReasonRouteNotAccepted, message)
	default:
		routed.found.Counted = &metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonAccepted, Message: fmt.Sprintf("every route is Accepted by Gateway %s/%s", gw.Namespace, gw.Name)}
	}
	return refusals, failed
}

// owners are, by hostname, the ControlPlanes that named one of cp's before it did.
func (p *Parts) owners(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]*lodiav1alpha1.ControlPlane, error) {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := p.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	mine := hostnames(cp)
	out := map[string]*lodiav1alpha1.ControlPlane{}
	for i := range list.Items {
		other := &list.Items[i]
		if other.UID == cp.UID || !other.DeletionTimestamp.IsZero() || other.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) || gatewayOf(other) != gatewayOf(cp) || !first(other, cp) {
			continue
		}
		for _, hostname := range hostnames(other) {
			if slices.Contains(mine, hostname) && (out[hostname] == nil || first(other, out[hostname])) {
				out[hostname] = other
			}
		}
	}
	return out, nil
}

func first(a, b *lodiav1alpha1.ControlPlane) bool {
	switch {
	case !a.CreationTimestamp.Equal(&b.CreationTimestamp):
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	case a.Namespace != b.Namespace:
		return a.Namespace < b.Namespace
	}
	return a.Name < b.Name
}

func unchanged(current, desired *gatewayv1.TLSRoute) bool {
	// The whole spec: one hostname more is a second SNI, and a weight of 0 stops the traffic.
	if !equality.Semantic.DeepEqual(current.Spec, desired.Spec) {
		return false
	}
	for key, value := range desired.Labels {
		if v, ok := current.Labels[key]; !ok || v != value {
			return false
		}
	}
	own := desired.OwnerReferences[0]
	i := slices.IndexFunc(current.OwnerReferences, func(ref metav1.OwnerReference) bool { return ref.UID == own.UID })
	return i >= 0 && equality.Semantic.DeepEqual(current.OwnerReferences[i], own)
}

// write checks and writes under the Gateway's fence, so that two ControlPlanes never both have a route for one hostname at one port, whatever the cache of routes holds.
// Their order still comes from the cache, so a younger one can be first, and then deletes its routes again.
// The condition is of a hostname that another route holds.
func (p *Parts) write(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, gw *gatewayv1.Gateway, port int32, route *gatewayv1.TLSRoute, result objectwrite.Result) (objectwrite.Result, *metav1.Condition) {
	writes := p.fence(client.ObjectKeyFromObject(gw))
	if result.Failed = writes.Acquire(ctx); result.Failed != nil {
		return result, nil
	}
	defer writes.Release()
	stored := &gatewayv1.TLSRoute{}
	switch err := p.Reader.Get(ctx, client.ObjectKeyFromObject(route), stored); {
	case apierrors.IsNotFound(err):
	case err != nil:
		result.Failed = err
		return result, nil
	default:
		if result.Owner = ownership.ControlledElsewhere(stored, cp); result.Owner != nil {
			result.Stored = nil
			return result, nil
		}
	}
	hostname := string(route.Spec.Hostnames[0])
	others, err := p.mayHold(ctx, writes.Cached(), hostname)
	if err != nil {
		result.Failed = err
		return result, nil
	}
	for i := range others {
		other := &others[i]
		if other.Namespace == route.Namespace && other.Name == route.Name {
			continue
		}
		if slices.Contains(held(other, gw, port), hostname) {
			return result, notServing(lodiav1alpha1.ReasonHostnameConflict,
				fmt.Sprintf("hostname %s is held by TLSRoute %s/%s on Gateway %s/%s, and gets a route here once that one is gone", hostname, other.Namespace, other.Name, gw.Namespace, gw.Name))
		}
	}
	written, err := pass.Send(ctx, route)
	switch {
	case err != nil:
		if err = writes.Wrote(ctx, p.Client, route, err); apistatus.Refused(err) {
			result.Refused = err
		} else {
			result.Failed = err
		}
		return result, nil
	// A route left at the version it was read at is nothing new for the cache.
	case written.GetResourceVersion() != stored.ResourceVersion:
		_ = writes.Wrote(ctx, p.Client, written, nil)
	}
	result.Stored, result.Applied = written, true
	return result, nil
}

func (p *Parts) mayHold(ctx context.Context, cached bool, hostname string) ([]gatewayv1.TLSRoute, error) {
	if !cached {
		list := &gatewayv1.TLSRouteList{}
		err := p.Reader.List(ctx, list)
		return list.Items, err
	}
	// held can find hostname in these routes alone.
	keys := []string{hostname, noHostnames}
	labels := strings.Split(hostname, ".")
	for i := 1; i < len(labels); i++ {
		keys = append(keys, "*."+strings.Join(labels[i:], "."))
	}
	var out []gatewayv1.TLSRoute
	for _, key := range keys {
		list := &gatewayv1.TLSRouteList{}
		if err := p.List(ctx, list, client.MatchingFields{hostnamesIndex: key}, client.UnsafeDisableDeepCopy); err != nil {
			return nil, err
		}
		out = append(out, list.Items...)
	}
	return out, nil
}

// noHostnames is the key of a route without hostnames, and no route can name it.
const (
	hostnamesIndex = "spec.hostnames"
	noHostnames    = "*"
)

func routeHostnames(obj client.Object) []string {
	route, ok := obj.(*gatewayv1.TLSRoute)
	if !ok {
		return nil
	}
	if len(route.Spec.Hostnames) == 0 {
		return []string{noHostnames}
	}
	out := make([]string, 0, len(route.Spec.Hostnames))
	for _, h := range route.Spec.Hostnames {
		out = append(out, string(h))
	}
	return out
}

func (p *Parts) fence(gateway types.NamespacedName) *fence.Fence {
	p.writes.Lock()
	defer p.writes.Unlock()
	if p.gateways == nil {
		p.gateways = map[types.NamespacedName]*fence.Fence{}
	}
	if _, ok := p.gateways[gateway]; !ok {
		p.gateways[gateway] = &fence.Fence{}
	}
	return p.gateways[gateway]
}

func notAccepted(route *gatewayv1.TLSRoute, ref lodiav1alpha1.ParentReference) string {
	gateway := ref.Namespace + "/" + ref.Name
	i := slices.IndexFunc(route.Status.Parents, func(p gatewayv1.RouteParentStatus) bool {
		return ptr.Deref(p.ParentRef.Group, gatewayv1.GroupName) == gatewayv1.GroupName && ptr.Deref(p.ParentRef.Kind, "Gateway") == "Gateway" &&
			string(ptr.Deref(p.ParentRef.Namespace, gatewayv1.Namespace(route.Namespace))) == ref.Namespace && string(p.ParentRef.Name) == ref.Name &&
			string(ptr.Deref(p.ParentRef.SectionName, "")) == ref.SectionName
	})
	if i < 0 {
		return fmt.Sprintf("TLSRoute %s has no status from Gateway %s yet", route.Name, gateway)
	}
	for _, t := range []gatewayv1.RouteConditionType{gatewayv1.RouteConditionAccepted, gatewayv1.RouteConditionResolvedRefs} {
		switch c := meta.FindStatusCondition(route.Status.Parents[i].Conditions, string(t)); {
		case c == nil:
			return fmt.Sprintf("TLSRoute %s has no %s from Gateway %s yet", route.Name, t, gateway)
		case c.Status != metav1.ConditionTrue && !noEndpoints(t, c):
			return fmt.Sprintf("TLSRoute %s is not %s by Gateway %s: %s", route.Name, t, gateway, c.Reason)
		case c.ObservedGeneration != route.Generation:
			return fmt.Sprintf("TLSRoute %s's %s from Gateway %s describes generation %d, not %d", route.Name, t, gateway, c.ObservedGeneration, route.Generation)
		}
	}
	return ""
}

// noEndpoints says that c counts as resolved.
// Envoy Gateway gives this reason
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/status/error.go#L34)
// while no API server pod has an address
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/route.go#L3119-L3125),
// and APIServerReady reports that already.
// @todo: remove once every Envoy Gateway release still supported upstream keeps a TLSRoute's ResolvedRefs True there, and the gateway gate pins one (todo.md).
func noEndpoints(t gatewayv1.RouteConditionType, c *metav1.Condition) bool {
	return t == gatewayv1.RouteConditionResolvedRefs && c.Status == metav1.ConditionFalse && c.Reason == "EndpointsNotFound"
}

// held are the names that route holds on gw at port, on any listener there, since the Gateway merges the listeners of a port into one.
// So that no holder is missed, it also counts a route that is not accepted, and a name that Envoy Gateway leaves to a listener with that exact name
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/helpers.go#L361-L381).
func held(route *gatewayv1.TLSRoute, gw *gatewayv1.Gateway, port int32) []string {
	var out []string
	for _, p := range route.Spec.ParentRefs {
		if ptr.Deref(p.Group, gatewayv1.GroupName) != gatewayv1.GroupName || ptr.Deref(p.Kind, "Gateway") != "Gateway" ||
			string(ptr.Deref(p.Namespace, gatewayv1.Namespace(route.Namespace))) != gw.Namespace || string(p.Name) != gw.Name {
			continue
		}
		for _, l := range gw.Spec.Listeners {
			if l.Port != port || p.SectionName != nil && *p.SectionName != l.Name || p.Port != nil && *p.Port != l.Port {
				continue
			}
			out = append(out, names(route.Spec.Hostnames, string(ptr.Deref(l.Hostname, "")))...)
		}
	}
	return out
}

// names are the exact names in the intersection of a route's hostnames with a listener's, as Envoy Gateway intersects them
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/helpers.go#L296-L359).
func names(route []gatewayv1.Hostname, listener string) []string {
	exact := listener != "" && !strings.HasPrefix(listener, "*")
	if len(route) == 0 && exact {
		return []string{listener}
	}
	var out []string
	for _, h := range route {
		hostname := string(h)
		switch {
		case !strings.HasPrefix(hostname, "*") && (listener == "" || listener == hostname || matches(listener, hostname)):
			out = append(out, hostname)
		case strings.HasPrefix(hostname, "*") && exact && matches(hostname, listener):
			out = append(out, listener)
		}
	}
	return out
}

// matches covers one label or more, as a wildcard of the Gateway API does.
func matches(wildcard, name string) bool {
	suffix, ok := strings.CutPrefix(wildcard, "*")
	return ok && strings.HasSuffix(name, suffix) && len(name) > len(suffix) && !strings.HasPrefix(name, "*")
}

// holders are the ControlPlanes whose hostname route holds, so that its deletion brings their pass.
func (p *Parts) holders(ctx context.Context, obj client.Object) []reconcile.Request {
	route, ok := obj.(*gatewayv1.TLSRoute)
	if !ok {
		return nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := p.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes whose hostname a TLSRoute may hold", "route", client.ObjectKeyFromObject(route))
		return nil
	}
	gateways := map[types.NamespacedName]*gatewayv1.Gateway{}
	var out []reconcile.Request
	for i := range list.Items {
		cp := &list.Items[i]
		if cp.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) {
			continue
		}
		key := gatewayOf(cp)
		gw, seen := gateways[key]
		if !seen {
			gw = &gatewayv1.Gateway{}
			if err := p.Get(ctx, key, gw); err != nil {
				if !apierrors.IsNotFound(err) {
					logf.FromContext(ctx).Error(err, "get the Gateway of a ControlPlane", "gateway", key)
				}
				gw = nil
			}
			gateways[key] = gw
		}
		if gw == nil {
			continue
		}
		section := cp.Spec.Endpoint.Gateway.ParentRef.SectionName
		l := slices.IndexFunc(gw.Spec.Listeners, func(l gatewayv1.Listener) bool { return string(l.Name) == section })
		if l < 0 {
			continue
		}
		if names := held(route, gw, gw.Spec.Listeners[l].Port); slices.ContainsFunc(hostnames(cp), func(h string) bool { return slices.Contains(names, h) }) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		}
	}
	return out
}

func (p *Parts) parented(ctx context.Context, gateway client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := p.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes on a Gateway", "gateway", client.ObjectKeyFromObject(gateway))
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if cp := &list.Items[i]; cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && gatewayOf(cp) == client.ObjectKeyFromObject(gateway) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		}
	}
	return out
}

// sharers are the ControlPlanes that name one of obj's hostnames, too: its creation or deletion may change who owns it.
func (p *Parts) sharers(ctx context.Context, obj client.Object) []reconcile.Request {
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok || cp.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) {
		return nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := p.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes that may share a hostname", "controlPlane", client.ObjectKeyFromObject(cp))
		return nil
	}
	mine := hostnames(cp)
	var out []reconcile.Request
	for i := range list.Items {
		other := &list.Items[i]
		if other.UID == cp.UID || other.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) || gatewayOf(other) != gatewayOf(cp) {
			continue
		}
		if slices.ContainsFunc(hostnames(other), func(h string) bool { return slices.Contains(mine, h) }) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(other)})
		}
	}
	return out
}

var createdOrDeleted = predicate.Funcs{
	UpdateFunc:  func(event.UpdateEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
}

// listenersChanged leaves out attachedRoutes, which changes with every route of every tenant.
var listenersChanged = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		before, okBefore := e.ObjectOld.(*gatewayv1.Gateway)
		after, okAfter := e.ObjectNew.(*gatewayv1.Gateway)
		return !okBefore || !okAfter || before.Generation != after.Generation || !equality.Semantic.DeepEqual(listenerStatus(before), listenerStatus(after))
	},
}

func listenerStatus(gw *gatewayv1.Gateway) []gatewayv1.ListenerStatus {
	out := make([]gatewayv1.ListenerStatus, 0, len(gw.Status.Listeners))
	for _, s := range gw.Status.Listeners {
		s.AttachedRoutes = 0
		out = append(out, s)
	}
	return out
}
