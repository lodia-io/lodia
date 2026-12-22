// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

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

func (r *Reconciler) gateway(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass) (*lodiav1alpha1.EndpointStatus, report, *attached, error) {
	known := published(cp)
	gw, listener, problem, err := r.listener(ctx, cp, known)
	if err != nil {
		return nil, nil, nil, err
	}
	if problem != nil {
		routes := detached(problem.reason, problem.message)
		if known != nil {
			return known, nil, routes, nil
		}
		ref := cp.Spec.Endpoint.Gateway.ParentRef
		return nil, says(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint,
			fmt.Sprintf("no endpoint until listener %s of Gateway %s/%s can take the routes, which RoutesReady says", ref.SectionName, ref.Namespace, ref.Name))), routes, nil
	}
	// A published endpoint never moves: the serving certificate names it, and every kubelet dials it.
	endpoint := known
	if endpoint == nil {
		endpoint = gatewayEndpoint(cp, listener.Port)
	}
	routes, err := r.attach(ctx, cp, pass, gw, listener.Port)
	return endpoint, nil, routes, err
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
func (r *Reconciler) listener(ctx context.Context, cp *lodiav1alpha1.ControlPlane, published *lodiav1alpha1.EndpointStatus) (*gatewayv1.Gateway, gatewayv1.Listener, *routeProblem, error) {
	ref := cp.Spec.Endpoint.Gateway.ParentRef
	if !r.GatewayAPI {
		return nil, gatewayv1.Listener{}, &routeProblem{lodiav1alpha1.ReasonGatewayUnsupported,
			"the management cluster did not serve TLSRoute and Gateway at gateway.networking.k8s.io/v1 when the operator started, the only time it looks: restart the operator once they are served"}, nil
	}
	gw := &gatewayv1.Gateway{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, gw); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, gatewayv1.Listener{}, &routeProblem{lodiav1alpha1.ReasonGatewayNotFound, fmt.Sprintf("Gateway %s/%s does not exist", ref.Namespace, ref.Name)}, nil
		}
		return nil, gatewayv1.Listener{}, nil, err
	}
	unsupported := func(format string, args ...any) (*gatewayv1.Gateway, gatewayv1.Listener, *routeProblem, error) {
		name := fmt.Sprintf("listener %s of Gateway %s/%s ", ref.SectionName, ref.Namespace, ref.Name)
		return nil, gatewayv1.Listener{}, &routeProblem{lodiav1alpha1.ReasonGatewayUnsupported, name + fmt.Sprintf(format, args...)}, nil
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

type routeProblem struct{ reason, message string }

// routeReasons are by weight: of several problems the first here is the reason of RoutesReady.
var routeReasons = []string{
	lodiav1alpha1.ReasonHostnameConflict, lodiav1alpha1.ReasonObjectsControlledElsewhere,
	lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonRouteNotAccepted,
}

// attached is what a pass has written of the routes.
type attached struct {
	// tries are what a held pass has yet to try.
	tries []objectwrite.Object
	// failed are writes without an answer, which stop no other.
	refusals, failed error
	// report gives RoutesReady, once the dry runs of tries are in.
	report func(tried *objectwrite.Trial) *metav1.Condition
}

func detached(reason, message string) *attached {
	return &attached{report: func(*objectwrite.Trial) *metav1.Condition {
		return routesCondition(metav1.ConditionFalse, reason, message)
	}}
}

// attach takes all three routes away while another ControlPlane owns one of the hostnames
// (docs/decisions/api-exposure.md).
func (r *Reconciler) attach(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, gw *gatewayv1.Gateway, port int32) (*attached, error) {
	owners, err := r.owners(ctx, cp)
	if err != nil {
		return nil, err
	}
	if len(owners) > 0 {
		for _, route := range routes(cp) {
			if err := pass.Delete(ctx, route); err != nil {
				return nil, err
			}
		}
		if r.BackendTrafficPolicy {
			if err := pass.Delete(ctx, konnectivityPolicy(cp)); err != nil {
				return nil, err
			}
		}
		var named []string
		for _, hostname := range hostnames(cp) {
			if owner, ok := owners[hostname]; ok {
				named = append(named, fmt.Sprintf("%s by ControlPlane %s/%s (UID %s)", hostname, owner.Namespace, owner.Name, owner.UID))
			}
		}
		return detached(lodiav1alpha1.ReasonHostnameConflict,
			fmt.Sprintf("hostnames named first on Gateway %s/%s by another ControlPlane: %s; no route of this ControlPlane is applied until they are free", gw.Namespace, gw.Name, strings.Join(named, ", "))), nil
	}
	out := &attached{}
	var problems, served []routeProblem
	for _, desired := range routes(cp) {
		current := &gatewayv1.TLSRoute{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(desired), current); err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, err
			}
			current = nil
		}
		if current != nil {
			if owner := ownership.ControlledElsewhere(current, cp); owner != nil {
				problems = append(problems, heldElsewhere("TLSRoute "+desired.Name, owner, "route"))
				continue
			}
		}
		// A route that is as rendered is not sent, so that a pass that changes nothing never takes the Gateway's fence.
		if current == nil || !r.held(cp) && !unchanged(current, desired) {
			written, problem, err := r.write(ctx, cp, pass, gw, port, desired)
			switch {
			case apistatus.Refused(err):
				out.refusals = errors.Join(out.refusals, err)
				if current == nil {
					problems = append(problems, refusedRoute("TLSRoute "+desired.Name))
					continue
				}
				served = append(served, refusedRoute("TLSRoute "+desired.Name))
			case err != nil:
				out.failed = errors.Join(out.failed, err)
				continue
			case problem != nil:
				problems = append(problems, *problem)
				continue
			default:
				current = written
			}
		} else if !unchanged(current, desired) {
			out.tries = append(out.tries, objectwrite.Object{Render: desired})
		}
		if message := notAccepted(current, cp.Spec.Endpoint.Gateway.ParentRef); message != "" {
			problems = append(problems, routeProblem{lodiav1alpha1.ReasonRouteNotAccepted, message})
		}
		if !r.BackendTrafficPolicy || desired.Name != konnectivityRoute(cp.Name) {
			continue
		}
		// It takes no fence: it claims no hostname, and once the cache held its write, the fence would take every route for cached.
		policy := objectwrite.Object{Render: konnectivityPolicy(cp)}
		written := pass.Apply(ctx, policy)[0]
		out.failed, out.refusals = errors.Join(out.failed, written.Failed), errors.Join(out.refusals, written.Refused)
		out.tries = append(out.tries, policy)
		switch {
		case written.Owner != nil:
			problems = append(problems, heldElsewhere(written.Name, written.Owner, "policy"))
		case written.Refused != nil && written.Stored != nil:
			served = append(served, refusedRoute(written.Name))
		case written.Refused != nil:
			problems = append(problems, refusedRoute(written.Name))
		}
	}
	out.report = func(tried *objectwrite.Trial) *metav1.Condition { return attachment(cp, gw, problems, served, tried) }
	return out, nil
}

func attachment(cp *lodiav1alpha1.ControlPlane, gw *gatewayv1.Gateway, problems, served []routeProblem, tried *objectwrite.Trial) *metav1.Condition {
	switch {
	case len(problems) == 0 && len(served) == 0 && tried.Silent():
		return routesCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted,
			fmt.Sprintf("every route is applied and Accepted by Gateway %s/%s", gw.Namespace, gw.Name))
	case len(problems) == 0:
		condition := *routesCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted,
			fmt.Sprintf("every route is Accepted by Gateway %s/%s", gw.Namespace, gw.Name))
		if len(served) > 0 {
			condition = statuswrite.Refusing(condition, metav1.Condition{Reason: lodiav1alpha1.ReasonRefused, Message: messages(served)})
		}
		condition = tried.On(condition)
		condition.ObservedGeneration = statuswrite.Described(cp, condition.Type)
		return &condition
	}
	problems = append(problems, served...)
	reason := routeReasons[slices.IndexFunc(routeReasons, func(reason string) bool {
		return slices.ContainsFunc(problems, func(p routeProblem) bool { return p.reason == reason })
	})]
	return new(tried.On(*routesCondition(metav1.ConditionFalse, reason, messages(problems))))
}

func messages(problems []routeProblem) string {
	messages := make([]string, 0, len(problems))
	for _, p := range problems {
		messages = append(messages, p.message)
	}
	return strings.Join(messages, "; ")
}

func refusedRoute(name string) routeProblem {
	return routeProblem{lodiav1alpha1.ReasonRefused, refuses + name + inTheLog}
}

func heldElsewhere(name string, owner *metav1.OwnerReference, what string) routeProblem {
	return routeProblem{lodiav1alpha1.ReasonObjectsControlledElsewhere,
		fmt.Sprintf("%s%s by %s %s (UID %s); Workloads writes no %s over it", keeps, name, owner.Kind, owner.Name, owner.UID, what)}
}

// owners are, by hostname, the ControlPlanes that named one of cp's before it did.
func (r *Reconciler) owners(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]*lodiav1alpha1.ControlPlane, error) {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list); err != nil {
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
func (r *Reconciler) write(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, gw *gatewayv1.Gateway, port int32, route *gatewayv1.TLSRoute) (*gatewayv1.TLSRoute, *routeProblem, error) {
	writes := r.fence(client.ObjectKeyFromObject(gw))
	if err := writes.Acquire(ctx); err != nil {
		return nil, nil, err
	}
	defer writes.Release()
	stored := &gatewayv1.TLSRoute{}
	switch err := r.Reader.Get(ctx, client.ObjectKeyFromObject(route), stored); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return nil, nil, err
	default:
		if owner := ownership.ControlledElsewhere(stored, cp); owner != nil {
			return nil, new(heldElsewhere("TLSRoute "+route.Name, owner, "route")), nil
		}
	}
	hostname := string(route.Spec.Hostnames[0])
	others, err := r.mayHold(ctx, writes.Cached(), hostname)
	if err != nil {
		return nil, nil, err
	}
	for i := range others {
		other := &others[i]
		if other.Namespace == route.Namespace && other.Name == route.Name {
			continue
		}
		if slices.Contains(held(other, gw, port), hostname) {
			return nil, &routeProblem{lodiav1alpha1.ReasonHostnameConflict,
				fmt.Sprintf("hostname %s is held by TLSRoute %s/%s on Gateway %s/%s; Workloads writes no route for it until that one is gone", hostname, other.Namespace, other.Name, gw.Namespace, gw.Name)}, nil
		}
	}
	written, err := pass.Send(ctx, route)
	if err != nil {
		return nil, nil, writes.Wrote(ctx, r.Client, route, err)
	}
	// A route left at the version it was read at is nothing new for the cache.
	if written.GetResourceVersion() != stored.ResourceVersion {
		_ = writes.Wrote(ctx, r.Client, written, nil)
	}
	return written.(*gatewayv1.TLSRoute), nil, nil
}

func (r *Reconciler) mayHold(ctx context.Context, cached bool, hostname string) ([]gatewayv1.TLSRoute, error) {
	if !cached {
		list := &gatewayv1.TLSRouteList{}
		err := r.Reader.List(ctx, list)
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
		if err := r.List(ctx, list, client.MatchingFields{hostnamesIndex: key}, client.UnsafeDisableDeepCopy); err != nil {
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

func (r *Reconciler) fence(gateway types.NamespacedName) *fence.Fence {
	r.writes.Lock()
	defer r.writes.Unlock()
	if r.gateways == nil {
		r.gateways = map[types.NamespacedName]*fence.Fence{}
	}
	if _, ok := r.gateways[gateway]; !ok {
		r.gateways[gateway] = &fence.Fence{}
	}
	return r.gateways[gateway]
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
func (r *Reconciler) holders(ctx context.Context, obj client.Object) []reconcile.Request {
	route, ok := obj.(*gatewayv1.TLSRoute)
	if !ok {
		return nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list); err != nil {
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
			if err := r.Get(ctx, key, gw); err != nil {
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

func (r *Reconciler) parented(ctx context.Context, gateway client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list); err != nil {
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
func (r *Reconciler) sharers(ctx context.Context, obj client.Object) []reconcile.Request {
	cp, ok := obj.(*lodiav1alpha1.ControlPlane)
	if !ok || cp.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) {
		return nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list); err != nil {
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
