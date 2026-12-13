// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	apiserverv1beta1 "k8s.io/apiserver/pkg/apis/apiserver/v1beta1"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/auditpolicy"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/goruntime"
	"go.lodia.io/lodia/internal/schedulerconfig"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/yamlsafe"
)

const (
	apiServer         = lodiav1alpha1.APIServerComponent
	controllerManager = lodiav1alpha1.ControllerManagerComponent
	scheduler         = lodiav1alpha1.SchedulerComponent

	kubernetesPort        = 6443
	konnectivityPort      = 8132
	konnectivityAdminPort = 8133
	tunnelPort            = 6444
	tunnelHealthPort      = 8135

	shutdownDelay     = 15 * time.Second
	watchGrace        = 10 * time.Second
	konnectivityGrace = 10 * time.Second
	// requestTimeout is kube-apiserver's default --request-timeout
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/config.go#L453).
	requestTimeout = time.Minute

	restartHashAnnotation = "lodia.io/restart-hash"
	signerSocket          = "/run/signer/signer.sock"
	konnectivitySocket    = "/run/konnectivity/konnectivity-server.socket"
	egressFile            = "egress-selector.yaml"
	authenticationFile    = "authentication-config.yaml"
	auditPolicyFile       = "audit-policy.json"
	schedulerConfigFile   = "scheduler-config.json"
	auditLogDir           = "/var/log/kube-apiserver"
	auditLogMaxSize       = "100"
	auditLogMaxBackup     = "4"
)

var components = []string{apiServer, controllerManager, scheduler}

// tenantsLogged are the containers whose log carries a string a tenant
// chooses raw, a newline and a forged klog line among them: kube-apiserver
// writes the error of a tenant's webhook
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go#L205-L217),
// kube-controller-manager the events of its endpointslice controller, whose
// messages hold the API server's errors
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/endpointslice/endpointslice_controller.go#L275,
// https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/tools/record/event.go#L380-L385),
// and konnectivity-server a Lease of the tenant's kube-public whole
// (https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.2/pkg/util/leases.go#L33).
// Each runs with the termination message policy File and writes no
// termination file, so the kubelet never turns its log into a message.
var tenantsLogged = []string{apiServer, controllerManager, "konnectivity-server"}

func messagePolicy(container string) corev1.TerminationMessagePolicy {
	if slices.Contains(tenantsLogged, container) {
		return corev1.TerminationMessageReadFile
	}
	return corev1.TerminationMessageFallbackToLogsOnError
}

// restartOnly are the PKI Secrets whose renewal rolls a component: what it
// reads once at start. The component reloads the rest.
var restartOnly = map[string][]lodiav1alpha1.Secret{
	apiServer:         {lodiav1alpha1.EtcdCASecret, lodiav1alpha1.KonnectivityServerSecret},
	controllerManager: {lodiav1alpha1.CABundleSecret},
}

// anonymousPaths are what kubeadm join reads before it has credentials, and
// the health paths.
var anonymousPaths = []string{"/healthz", "/livez", contract.APIServerReadyzPath, "/api/v1/namespaces/kube-public/configmaps/cluster-info"}

func deploymentName(cp, component string) string { return cp + "-" + component }

func podLabels(cp, component string) map[string]string {
	return map[string]string{lodiav1alpha1.ControlPlaneLabel: cp, lodiav1alpha1.ComponentLabel: component}
}

func objectMeta(cp *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       cp.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

func podService(cp *lodiav1alpha1.ControlPlane, name string, port corev1.ServicePort) *corev1.Service {
	svc := &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: objectMeta(cp, name),
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeNodePort,
			Selector: podLabels(cp.Name, apiServer),
			Ports:    []corev1.ServicePort{port},
		},
	}
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		svc.Spec.Type = corev1.ServiceTypeLoadBalancer
		if lb.LoadBalancerClass != "" {
			svc.Spec.LoadBalancerClass = new(lb.LoadBalancerClass)
		}
		for _, cidr := range lb.LoadBalancerSourceRanges {
			svc.Spec.LoadBalancerSourceRanges = append(svc.Spec.LoadBalancerSourceRanges, string(cidr))
		}
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		svc.Spec.Type = corev1.ServiceTypeClusterIP
	}
	return svc
}

func service(cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	svc := podService(cp, lodiav1alpha1.APIServerServiceName(cp.Name),
		corev1.ServicePort{Name: "https", Protocol: corev1.ProtocolTCP, Port: lodiav1alpha1.APIServerServicePort, TargetPort: intstr.FromString("https")})
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		svc.Annotations = lb.Annotations
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{Name: "tunnel", Protocol: corev1.ProtocolTCP, Port: tunnelPort, TargetPort: intstr.FromString("tunnel")})
	}
	return svc
}

// konnectivityService is konnectivity-server's Service over the API server's
// pods, which publishes a pod before it is ready, so that the agents reach a
// new pod's konnectivity-server while its kube-apiserver waits for them, and
// the API server's Service follows readiness alone.
func konnectivityService(cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	svc := podService(cp, lodiav1alpha1.KonnectivityServiceName(cp.Name),
		corev1.ServicePort{Name: "konnectivity", Protocol: corev1.ProtocolTCP, Port: konnectivityPort, TargetPort: intstr.FromString("konnectivity")})
	svc.Spec.PublishNotReadyAddresses = true
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil && lb.Konnectivity != nil {
		svc.Annotations = lb.Konnectivity.Annotations
	}
	return svc
}

// routes are a gateway ControlPlane's TLSRoutes, one per hostname, to its
// port of a Service: konnectivity's to konnectivity's own, the others to the
// API server's. The render spells out what the API server defaults, so that a
// route read back equals its render.
func routes(cp *lodiav1alpha1.ControlPlane) []*gatewayv1.TLSRoute {
	gateway := cp.Spec.Endpoint.Gateway
	var out []*gatewayv1.TLSRoute
	for _, route := range []struct {
		name     string
		hostname lodiav1alpha1.Hostname
		service  string
		port     int32
	}{
		{cp.Name + "-" + apiServer, gateway.Hostnames.APIServer, lodiav1alpha1.APIServerServiceName(cp.Name), lodiav1alpha1.APIServerServicePort},
		{konnectivityRoute(cp.Name), gateway.Hostnames.Konnectivity, lodiav1alpha1.KonnectivityServiceName(cp.Name), konnectivityPort},
		{cp.Name + "-tunnel", gateway.Hostnames.Tunnel, lodiav1alpha1.APIServerServiceName(cp.Name), tunnelPort},
	} {
		out = append(out, &gatewayv1.TLSRoute{
			TypeMeta:   metav1.TypeMeta{APIVersion: gatewayv1.GroupVersion.String(), Kind: "TLSRoute"},
			ObjectMeta: objectMeta(cp, route.name),
			Spec: gatewayv1.TLSRouteSpec{
				CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{
					Group:       new(gatewayv1.Group(gatewayv1.GroupName)),
					Kind:        new(gatewayv1.Kind("Gateway")),
					Namespace:   new(gatewayv1.Namespace(gateway.ParentRef.Namespace)),
					Name:        gatewayv1.ObjectName(gateway.ParentRef.Name),
					SectionName: new(gatewayv1.SectionName(gateway.ParentRef.SectionName)),
				}}},
				Hostnames: []gatewayv1.Hostname{gatewayv1.Hostname(route.hostname)},
				Rules: []gatewayv1.TLSRouteRule{{BackendRefs: []gatewayv1.BackendRef{{
					BackendObjectReference: gatewayv1.BackendObjectReference{
						Group: new(gatewayv1.Group("")),
						Kind:  new(gatewayv1.Kind("Service")),
						Name:  gatewayv1.ObjectName(route.service),
						Port:  new(route.port),
					},
					Weight: new(int32(1)),
				}}}},
			},
		})
	}
	return out
}

func konnectivityRoute(cp string) string { return cp + "-konnectivity" }

// konnectivityPolicy has Envoy Gateway send the konnectivity route's
// connections to its Service's cluster IP, where kube-proxy routes on the
// EndpointSlices' ready, which the Service sets for every API server pod:
// Envoy Gateway drains an endpoint that is not serving, the pod not ready,
// whatever its ready says
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/route.go#L3374-L3383,
// https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/backendtrafficpolicy_types.go#L149-L155).
// It is merged, so that a policy of the platform's on the Gateway stays in
// force for the route.
// @todo: remove, with its write and the kind's detection, once every Envoy Gateway release still supported upstream routes on ready (envoyproxy/gateway#10729) and the gateway gate pins one (todo.md).
func konnectivityPolicy(cp *lodiav1alpha1.ControlPlane) *envoygateway.BackendTrafficPolicy {
	name := konnectivityRoute(cp.Name)
	return &envoygateway.BackendTrafficPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: envoygateway.GroupVersion.String(), Kind: "BackendTrafficPolicy"},
		ObjectMeta: objectMeta(cp, name),
		Spec: envoygateway.BackendTrafficPolicySpec{
			TargetRefs:  []gatewayv1.LocalPolicyTargetReference{{Group: gatewayv1.GroupName, Kind: "TLSRoute", Name: gatewayv1.ObjectName(name)}},
			RoutingType: "Service",
			MergeType:   "StrategicMerge",
		},
	}
}

func egressSelector() ([]byte, error) {
	return yaml.Marshal(apiserverv1beta1.EgressSelectorConfiguration{
		TypeMeta: metav1.TypeMeta{APIVersion: apiserverv1beta1.SchemeGroupVersion.String(), Kind: "EgressSelectorConfiguration"},
		EgressSelections: []apiserverv1beta1.EgressSelection{{
			Name: "cluster",
			Connection: apiserverv1beta1.Connection{
				ProxyProtocol: apiserverv1beta1.ProtocolGRPC,
				Transport:     &apiserverv1beta1.Transport{UDS: &apiserverv1beta1.UDSTransport{UDSName: konnectivitySocket}},
			},
		}},
	})
}

// authentication is the authentication configuration's file, in JSON with the
// escapes of yamlsafe, which kube-apiserver reads as it reads YAML: a JWT
// authenticator's strings may hold runes an apply's reader refuses.
func authentication(jwt []apiserverv1.JWTAuthenticator) ([]byte, error) {
	anonymous := &apiserverv1.AnonymousAuthConfig{Enabled: true}
	for _, path := range anonymousPaths {
		anonymous.Conditions = append(anonymous.Conditions, apiserverv1.AnonymousAuthCondition{Path: path})
	}
	return yamlsafe.JSON(apiserverv1.AuthenticationConfiguration{
		TypeMeta:  metav1.TypeMeta{APIVersion: apiserverv1.SchemeGroupVersion.String(), Kind: "AuthenticationConfiguration"},
		JWT:       append([]apiserverv1.JWTAuthenticator{}, jwt...),
		Anonymous: anonymous,
	})
}

// jwtAuthenticators are the spec's JWT authenticators, each keeping its
// identities out of the names Kubernetes and Lodia own. One on controlplane is
// rendered with no type, which kube-apiserver dials directly as controlplane's
// Direct would, so that the egress file needs no controlplane selection and an
// authenticator moves between the two on a reload of this file alone.
func jwtAuthenticators(cp *lodiav1alpha1.ControlPlane) ([]apiserverv1.JWTAuthenticator, error) {
	settings := ptr.Deref(cp.Spec.APIServer, lodiav1alpha1.APIServer{})
	if settings.Authentication == nil {
		return nil, nil
	}
	jwt, err := authnconfig.Upstream(settings.Authentication.JWT)
	if err != nil {
		return nil, err
	}
	for i := range jwt {
		if jwt[i].Issuer.EgressSelectorType == apiserverv1.EgressSelectorControlPlane {
			jwt[i].Issuer.EgressSelectorType = ""
		} else {
			jwt[i].Issuer.EgressSelectorType = apiserverv1.EgressSelectorCluster
		}
		if !slices.ContainsFunc(jwt[i].UserValidationRules, func(r apiserverv1.UserValidationRule) bool { return r.Expression == reservedNames.Expression }) {
			jwt[i].UserValidationRules = append(jwt[i].UserValidationRules, reservedNames)
		}
	}
	return jwt, nil
}

// reservedNames keeps a token from being a node, a ServiceAccount, a member
// of system:masters or the user of a KubeconfigRequest's certificate.
var reservedNames = apiserverv1.UserValidationRule{
	Expression: "!user.username.startsWith('system:') && !user.username.startsWith('lodia:') && !user.groups.exists(g, g.startsWith('system:') || g.startsWith('lodia:'))",
	Message:    "system: and lodia: names are reserved",
}

// configMaps are the ConfigMaps of the API server and then the scheduler as
// Workloads writes them, and as their restart hashes read them: there the
// authentication configuration has no JWT authenticator, since kube-apiserver
// reloads them and never the anonymous section, and the audit policy and the
// scheduler's file, which each loads once at start, are as written.
func configMaps(cp *lodiav1alpha1.ControlPlane) (written, hashed []*corev1.ConfigMap, err error) {
	egress, err := egressSelector()
	if err != nil {
		return nil, nil, err
	}
	jwt, err := jwtAuthenticators(cp)
	if err != nil {
		return nil, nil, err
	}
	authn, err := authentication(jwt)
	if err != nil {
		return nil, nil, err
	}
	anonymous, err := authentication(nil)
	if err != nil {
		return nil, nil, err
	}
	written = []*corev1.ConfigMap{configMap(cp, "egress-selector", egressFile, egress), configMap(cp, "authentication-config", authenticationFile, authn)}
	hashed = []*corev1.ConfigMap{written[0], configMap(cp, "authentication-config", authenticationFile, anonymous)}
	if audited(cp) {
		policy, err := auditpolicy.File(cp.Spec.APIServer.Audit.Policy)
		if err != nil {
			return nil, nil, err
		}
		c := configMap(cp, "audit-policy", auditPolicyFile, policy)
		written, hashed = append(written, c), append(hashed, c)
	}
	file, err := schedulerconfig.File("/etc/lodia/kubeconfig/"+lodiav1alpha1.KubeconfigKey, ptr.Deref(cp.Spec.Scheduler, lodiav1alpha1.Scheduler{}).NodeResourcesFit)
	if err != nil {
		return nil, nil, err
	}
	c := configMap(cp, "scheduler-config", schedulerConfigFile, file)
	return append(written, c), append(hashed, c), nil
}

// mountedBy is the component whose pods mount c, one of cp's configMaps.
func mountedBy(cp string, c *corev1.ConfigMap) string {
	if c.Name == cp+"-scheduler-config" {
		return scheduler
	}
	return apiServer
}

// audited says whether cp's API server records its requests.
func audited(cp *lodiav1alpha1.ControlPlane) bool {
	return cp.Spec.APIServer != nil && len(cp.Spec.APIServer.Audit.Policy.Rules) > 0
}

// named is the ConfigMap of config named cp's name and suffix, nil while none
// is.
func named(config []*corev1.ConfigMap, cp *lodiav1alpha1.ControlPlane, suffix string) *corev1.ConfigMap {
	if i := slices.IndexFunc(config, func(c *corev1.ConfigMap) bool { return c.Name == cp.Name+"-"+suffix }); i >= 0 {
		return config[i]
	}
	return nil
}

func configMap(cp *lodiav1alpha1.ControlPlane, suffix, key string, content []byte) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: objectMeta(cp, cp.Name+"-"+suffix),
		Data:       map[string]string{key: string(content)},
	}
}

type rendering struct {
	cp          *lodiav1alpha1.ControlPlane
	images      versions.Images
	signerImage string
	tunnelImage string
	revision    string
	endpoint    *lodiav1alpha1.EndpointStatus
	etcd        []lodiav1alpha1.HostPort
	hashes      map[string]string
	network     egress.Network
	// defaults are the operator configuration's defaults.resources.
	defaults map[string]lodiav1alpha1.Resources
	// issuers are the ServiceAccount issuers the API server accepts, the one
	// it signs with first.
	issuers []string
	// held keeps a restored ControlPlane's controller manager at 0 replicas,
	// with the pod template it runs once released.
	held bool
	// reduction is the time of the last reduction of the client CA bundle's
	// trust that the API server restarts for.
	reduction *metav1.Time
}

func (r rendering) deployments() []*appsv1.Deployment {
	return []*appsv1.Deployment{r.apiServer(), r.controllerManager(), r.scheduler()}
}

func (r rendering) apiServer() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.APIServer, lodiav1alpha1.APIServer{})
	replicas := cmp.Or(settings.Replicas, defaultReplicas(cp))
	etcd := make([]string, 0, len(r.etcd))
	for _, e := range r.etcd {
		etcd = append(etcd, "https://"+net.JoinHostPort(e.Host, strconv.Itoa(int(e.Port))))
	}
	flags := map[string]string{
		"advertise-address":                           r.endpoint.InCluster.Host,
		"allow-privileged":                            "true",
		"api-audiences":                               defaultIssuer(cp),
		"authentication-config":                       "/etc/lodia/authentication/" + authenticationFile,
		"authorization-mode":                          "Node,RBAC",
		"client-ca-file":                              "/etc/lodia/client-ca/" + lodiav1alpha1.CACertKey,
		"egress-selector-config-file":                 "/etc/lodia/egress/" + egressFile,
		"enable-admission-plugins":                    "NodeRestriction",
		"enable-bootstrap-token-auth":                 "true",
		"encryption-provider-config":                  "/etc/lodia/encryption/" + lodiav1alpha1.EncryptionConfigKey,
		"encryption-provider-config-automatic-reload": "true",
		"endpoint-reconciler-type":                    "none",
		"etcd-cafile":                                 "/etc/lodia/etcd-ca/" + lodiav1alpha1.CACertKey,
		"etcd-certfile":                               "/etc/lodia/etcd-client/" + lodiav1alpha1.TLSCertKey,
		"etcd-keyfile":                                "/etc/lodia/etcd-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"etcd-servers":                                strings.Join(etcd, ","),
		"kubelet-client-certificate":                  "/etc/lodia/kubelet-client/" + lodiav1alpha1.TLSCertKey,
		"kubelet-client-key":                          "/etc/lodia/kubelet-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"kubelet-preferred-address-types":             "InternalIP,ExternalIP,Hostname",
		"profiling":                                   "false",
		"proxy-client-cert-file":                      "/etc/lodia/front-proxy-client/" + lodiav1alpha1.TLSCertKey,
		"proxy-client-key-file":                       "/etc/lodia/front-proxy-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"requestheader-allowed-names":                 contract.FrontProxyClientCommonName,
		"requestheader-client-ca-file":                "/etc/lodia/front-proxy-ca/" + lodiav1alpha1.CACertKey,
		"requestheader-extra-headers-prefix":          "X-Remote-Extra-",
		"requestheader-group-headers":                 "X-Remote-Group",
		"requestheader-username-headers":              "X-Remote-User",
		"secure-port":                                 strconv.Itoa(kubernetesPort),
		"service-account-jwks-uri":                    publicdiscovery.JWKSURI(r.issuers[0]),
		"service-account-signing-endpoint":            signerSocket,
		"service-cluster-ip-range":                    joined(cp.Spec.Networking.ServiceCIDRs),
		"shutdown-delay-duration":                     "0s",
		"shutdown-watch-termination-grace-period":     watchGrace.String(),
		"tls-cert-file":                               "/etc/lodia/serving/" + lodiav1alpha1.TLSCertKey,
		"tls-private-key-file":                        "/etc/lodia/serving/" + lodiav1alpha1.TLSPrivateKeyKey,
	}
	if replicas > 1 {
		flags["goaway-chance"] = "0.001"
	}
	if audited(cp) {
		maps.Copy(flags, map[string]string{
			"audit-policy-file":          "/etc/lodia/audit-policy/" + auditPolicyFile,
			"audit-log-path":             auditLogDir + "/audit.log",
			"audit-log-maxsize":          auditLogMaxSize,
			"audit-log-maxbackup":        auditLogMaxBackup,
			"audit-log-maxage":           "0",
			"audit-log-truncate-enabled": "true",
		})
	}
	container := corev1.Container{
		Name:                     apiServer,
		Image:                    r.images.APIServer,
		Command:                  command(apiServer, flags, map[string][]string{issuerFlag: r.issuers}, settings.ExtraArgs, settings.FeatureGates),
		Ports:                    []corev1.ContainerPort{{Name: "https", ContainerPort: kubernetesPort, Protocol: corev1.ProtocolTCP}},
		ReadinessProbe:           readinessProbe(contract.APIServerReadyzPath, intstr.FromString("https")),
		LivenessProbe:            livenessProbe("/livez", intstr.FromString("https")),
		StartupProbe:             startupProbe("/livez", intstr.FromString("https")),
		TerminationMessagePolicy: messagePolicy(apiServer),
		// @todo: kube-apiserver closes its signer connection on SIGTERM (kubernetes#142980), so the shutdown delay is a preStop sleep; undo with todo.md's signer item.
		Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: int64(shutdownDelay / time.Second)}}},
		Resources: r.resources(apiServer, settings.Resources),
		VolumeMounts: mounts(
			"serving", "client-ca", "kubelet-client", "front-proxy-ca", "front-proxy-client",
			"etcd-ca", "etcd-client", "encryption", "authentication", "egress",
		),
	}
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		container.ReadinessProbe.PeriodSeconds, container.ReadinessProbe.FailureThreshold = 2, 5
		container.LivenessProbe.HTTPGet.Path = "/livez?exclude=etcd"
	}
	container.VolumeMounts = append(container.VolumeMounts,
		corev1.VolumeMount{Name: "konnectivity-socket", MountPath: "/run/konnectivity"},
		corev1.VolumeMount{Name: "signer-socket", MountPath: "/run/signer"},
	)
	if audited(cp) {
		container.VolumeMounts = append(container.VolumeMounts, append(mounts("audit-policy"), corev1.VolumeMount{Name: "audit-log", MountPath: auditLogDir})...)
	}
	konnectivity := corev1.Container{
		Name:          "konnectivity-server",
		Image:         r.images.KonnectivityServer,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Command: command("/proxy-server", map[string]string{
			"uds-name":                  konnectivitySocket,
			"delete-existing-uds-file":  "true",
			"server-port":               "0",
			"mode":                      "grpc",
			"agent-port":                strconv.Itoa(konnectivityPort),
			"admin-port":                strconv.Itoa(konnectivityAdminPort),
			"health-port":               "8134",
			"cluster-cert":              "/etc/lodia/konnectivity-server/" + lodiav1alpha1.TLSCertKey,
			"cluster-key":               "/etc/lodia/konnectivity-server/" + lodiav1alpha1.TLSPrivateKeyKey,
			"kubeconfig":                "/etc/lodia/konnectivity-kubeconfig/" + lodiav1alpha1.KubeconfigKey,
			"agent-namespace":           "kube-system",
			"agent-service-account":     "konnectivity-agent",
			"authentication-audience":   "system:konnectivity-server",
			"proxy-strategies":          "destHost,default",
			"enable-lease-controller":   "true",
			"lease-namespace":           metav1.NamespacePublic,
			"graceful-shutdown-timeout": konnectivityGrace.String(),
			"keepalive-time":            "30s",
		}, nil, nil, nil),
		Ports: []corev1.ContainerPort{{Name: "konnectivity", ContainerPort: konnectivityPort, Protocol: corev1.ProtocolTCP}},
		StartupProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8134)}},
			PeriodSeconds:    1,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8134)}},
			InitialDelaySeconds: 10,
			PeriodSeconds:       10,
		},
		TerminationMessagePolicy: messagePolicy("konnectivity-server"),
		Resources:                r.resources("konnectivity-server", nil),
		VolumeMounts:             append(mounts("konnectivity-server", "konnectivity-kubeconfig"), corev1.VolumeMount{Name: "konnectivity-socket", MountPath: "/run/konnectivity"}),
	}
	signer := corev1.Container{
		Name:          "lodia-signer",
		Image:         r.signerImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args:          []string{"--socket=" + signerSocket, "--keys-dir=/keys"},
		StartupProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt32(8081)}},
			PeriodSeconds:    1,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8081)}},
			PeriodSeconds: 10,
		},
		TerminationMessagePolicy: messagePolicy("lodia-signer"),
		Resources:                r.resources("lodia-signer", nil),
		VolumeMounts: []corev1.VolumeMount{
			{Name: "signer-socket", MountPath: "/run/signer"},
			{Name: "sa-keys", MountPath: "/keys", ReadOnly: true},
		},
	}
	sidecars := []corev1.Container{konnectivity, signer}
	secrets := map[string]lodiav1alpha1.Secret{
		"serving":                 lodiav1alpha1.APIServerServingSecret,
		"client-ca":               lodiav1alpha1.ClientCASecret,
		"kubelet-client":          lodiav1alpha1.APIServerKubeletClientSecret,
		"front-proxy-ca":          lodiav1alpha1.FrontProxyCASecret,
		"front-proxy-client":      lodiav1alpha1.FrontProxyClientSecret,
		"etcd-ca":                 lodiav1alpha1.EtcdCASecret,
		"etcd-client":             lodiav1alpha1.APIServerEtcdClientSecret,
		"encryption":              lodiav1alpha1.EncryptionConfigSecret,
		"konnectivity-server":     lodiav1alpha1.KonnectivityServerSecret,
		"konnectivity-kubeconfig": lodiav1alpha1.KonnectivityKubeconfigSecret,
		"sa-keys":                 lodiav1alpha1.ServiceAccountKeysSecret,
	}
	if gateway := cp.Spec.Endpoint.Gateway; gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		sidecars = append(sidecars, r.tunnel(gateway))
		secrets["tunnel-serving"], secrets["tunnel-ca"] = lodiav1alpha1.TunnelServingSecret, lodiav1alpha1.TunnelCASecret
	}
	sidecars = append(sidecars, r.gate())
	volumes := append(secretVolumes(cp.Name, secrets),
		configMapVolume("authentication", cp.Name+"-authentication-config"),
		configMapVolume("egress", cp.Name+"-egress-selector"),
		corev1.Volume{Name: "konnectivity-socket", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "signer-socket", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)
	if audited(cp) {
		sidecars = append(sidecars, r.audit())
		volumes = append(volumes,
			configMapVolume("audit-policy", cp.Name+"-audit-policy"),
			corev1.Volume{Name: "audit-log", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		)
	}
	return r.deployment(apiServer, replicas, corev1.PodSpec{
		InitContainers:                sidecars,
		Containers:                    []corev1.Container{container},
		Volumes:                       volumes,
		TerminationGracePeriodSeconds: new(int64((shutdownDelay + requestTimeout + konnectivityGrace + 5*time.Second) / time.Second)),
		// Go's resolver waits 5 s for a lost DNS query, longer than the gate's
		// konnectivitygate.Silence.
		DNSConfig: &corev1.PodDNSConfig{Options: []corev1.PodDNSConfigOption{{Name: "timeout", Value: new("1")}, {Name: "attempts", Value: new("3")}}},
	})
}

// gate is lodia-tunnel gate, a regular init container after
// konnectivity-server, lodia-signer and, in gateway mode, the tunnel, which
// holds kube-apiserver's start until konnectivity-server holds the tenant's
// ready agents, or its bound has passed; it exits 0 on every path.
func (r rendering) gate() corev1.Container {
	return corev1.Container{
		Name:  "konnectivity-gate",
		Image: r.tunnelImage,
		Args: []string{
			"gate",
			"--kubeconfig=/etc/lodia/konnectivity-kubeconfig/" + lodiav1alpha1.KubeconfigKey,
			"--metrics=http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(konnectivityAdminPort)) + "/metrics",
		},
		TerminationMessagePolicy: messagePolicy("konnectivity-gate"),
		Resources:                r.resources("konnectivity-gate", nil),
		VolumeMounts:             mounts("konnectivity-kubeconfig"),
	}
}

// audit is lodia-tunnel audit, which copies kube-apiserver's audit log to its
// stdout, a native sidecar declared last, so that the kubelet, which stops the
// sidecars in reverse order once kube-apiserver has exited, stops it first
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kuberuntime/kuberuntime_termination_order.go#L69-L92).
// Its termination file holds the error it exits on, its log the tenant's
// events, and it has no probe: one that restarted it alone would cut the
// event being copied. The emptyDir has no sizeLimit: kube-apiserver bounds
// its files, and passing a limit would evict the API server.
func (r rendering) audit() corev1.Container {
	return corev1.Container{
		Name:                     lodiav1alpha1.AuditContainer,
		Image:                    r.tunnelImage,
		RestartPolicy:            new(corev1.ContainerRestartPolicyAlways),
		Args:                     []string{"audit", "--file=" + auditLogDir + "/audit.log", "--position=" + auditLogDir + "/position.json"},
		TerminationMessagePolicy: corev1.TerminationMessageReadFile,
		Resources:                r.resources(lodiav1alpha1.AuditContainer, nil),
		VolumeMounts:             []corev1.VolumeMount{{Name: "audit-log", MountPath: auditLogDir}},
	}
}

// tunnel is lodia-tunnel serve, the inner end of a gateway tenant's
// in-cluster path, which splices each session to the API server on loopback.
// It has no readiness probe: one pod-wide Ready would take the replica's API
// out of the Service with it.
func (r rendering) tunnel(gateway lodiav1alpha1.GatewayEndpoint) corev1.Container {
	health := corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(tunnelHealthPort)}}
	return corev1.Container{
		Name:          "lodia-tunnel",
		Image:         r.tunnelImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args: []string{
			"serve",
			"--listen=:" + strconv.Itoa(tunnelPort),
			"--hostname=" + string(gateway.Hostnames.Tunnel),
			"--cert-dir=/etc/lodia/tunnel-serving",
			"--client-ca=/etc/lodia/tunnel-ca",
			"--upstream=127.0.0.1:" + strconv.Itoa(kubernetesPort),
			"--health-probe-bind-address=:" + strconv.Itoa(tunnelHealthPort),
		},
		Ports:                    []corev1.ContainerPort{{Name: "tunnel", ContainerPort: tunnelPort, Protocol: corev1.ProtocolTCP}},
		StartupProbe:             &corev1.Probe{ProbeHandler: health, PeriodSeconds: 1, FailureThreshold: 30},
		LivenessProbe:            &corev1.Probe{ProbeHandler: *health.DeepCopy(), PeriodSeconds: 10},
		TerminationMessagePolicy: messagePolicy("lodia-tunnel"),
		Resources:                r.resources("lodia-tunnel", nil),
		VolumeMounts:             mounts("tunnel-serving", "tunnel-ca"),
	}
}

func (r rendering) controllerManager() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.ControllerManager, lodiav1alpha1.Component{})
	kubeconfig := "/etc/lodia/kubeconfig/" + lodiav1alpha1.KubeconfigKey
	flags := map[string]string{
		"allocate-node-cidrs":                      "true",
		"authentication-kubeconfig":                kubeconfig,
		"authorization-kubeconfig":                 kubeconfig,
		"bind-address":                             "0.0.0.0",
		"client-ca-file":                           "/etc/lodia/client-ca/" + lodiav1alpha1.CACertKey,
		"cluster-cidr":                             joined(cp.Spec.Networking.PodCIDRs),
		"cluster-name":                             cp.Name,
		"cluster-signing-kubelet-client-cert-file": "/etc/lodia/kubelet-signer/" + lodiav1alpha1.TLSCertKey,
		"cluster-signing-kubelet-client-key-file":  "/etc/lodia/kubelet-signer/" + lodiav1alpha1.TLSPrivateKeyKey,
		"controllers":                              "*,bootstrap-signer-controller,token-cleaner-controller",
		"kubeconfig":                               kubeconfig,
		"leader-elect":                             "true",
		"leader-elect-lease-duration":              contract.ControllerManagerLeaseDuration.String(),
		"leader-elect-renew-deadline":              contract.ControllerManagerRenewDeadline.String(),
		"leader-elect-resource-lock":               resourcelock.LeasesResourceLock,
		"leader-elect-resource-name":               contract.ControllerManagerLease,
		"leader-elect-resource-namespace":          contract.LeaderElectionNamespace,
		"leader-elect-retry-period":                contract.ControllerManagerRetryPeriod.String(),
		"node-monitor-grace-period":                strconv.Itoa(int(contract.NodeMonitorGracePeriod/time.Second)) + "s",
		"node-monitor-period":                      contract.NodeMonitorPeriod.String(),
		"requestheader-client-ca-file":             "/etc/lodia/front-proxy-ca/" + lodiav1alpha1.CACertKey,
		"root-ca-file":                             "/etc/lodia/ca-bundle/" + lodiav1alpha1.CACertKey,
		"service-cluster-ip-range":                 joined(cp.Spec.Networking.ServiceCIDRs),
		"use-service-account-credentials":          "true",
	}
	if !slices.ContainsFunc(settings.ExtraArgs, func(a lodiav1alpha1.Arg) bool { return a.Name == "cluster-signing-duration" }) {
		flags["cluster-signing-duration"] = certs.KubeletClientLifetime.String()
	}
	container := corev1.Container{
		Name:                     controllerManager,
		Image:                    r.images.ControllerManager,
		Command:                  command(controllerManager, flags, nil, settings.ExtraArgs, settings.FeatureGates),
		LivenessProbe:            livenessProbe("/healthz", intstr.FromInt32(10257)),
		StartupProbe:             startupProbe("/healthz", intstr.FromInt32(10257)),
		TerminationMessagePolicy: messagePolicy(controllerManager),
		Resources:                r.resources(controllerManager, settings.Resources),
		VolumeMounts:             mounts("kubeconfig", "client-ca", "front-proxy-ca", "kubelet-signer", "ca-bundle"),
	}
	d := r.deployment(controllerManager, defaultReplicas(cp), corev1.PodSpec{
		Containers: []corev1.Container{container},
		Volumes: secretVolumes(cp.Name, map[string]lodiav1alpha1.Secret{
			"kubeconfig":     lodiav1alpha1.ControllerManagerKubeconfigSecret,
			"client-ca":      lodiav1alpha1.ClientCASecret,
			"front-proxy-ca": lodiav1alpha1.FrontProxyCASecret,
			"kubelet-signer": lodiav1alpha1.KubeletSignerSecret,
			"ca-bundle":      lodiav1alpha1.CABundleSecret,
		}),
	})
	if r.held {
		d.Spec.Replicas = new(int32(0))
	}
	return d
}

func (r rendering) scheduler() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.Scheduler, lodiav1alpha1.Scheduler{})
	kubeconfig := "/etc/lodia/kubeconfig/" + lodiav1alpha1.KubeconfigKey
	flags := map[string]string{
		"authentication-kubeconfig":       kubeconfig,
		"authorization-kubeconfig":        kubeconfig,
		"bind-address":                    "0.0.0.0",
		"config":                          "/etc/lodia/config/" + schedulerConfigFile,
		"leader-elect":                    "true",
		"leader-elect-resource-lock":      resourcelock.LeasesResourceLock,
		"leader-elect-resource-name":      contract.SchedulerLease,
		"leader-elect-resource-namespace": contract.LeaderElectionNamespace,
	}
	container := corev1.Container{
		Name:                     scheduler,
		Image:                    r.images.Scheduler,
		Command:                  command(scheduler, flags, nil, settings.ExtraArgs, settings.FeatureGates),
		ReadinessProbe:           readinessProbe("/readyz", intstr.FromInt32(10259)),
		LivenessProbe:            livenessProbe("/livez", intstr.FromInt32(10259)),
		StartupProbe:             startupProbe("/livez", intstr.FromInt32(10259)),
		TerminationMessagePolicy: messagePolicy(scheduler),
		Resources:                r.resources(scheduler, settings.Resources),
		VolumeMounts:             mounts("kubeconfig", "config"),
	}
	return r.deployment(scheduler, defaultReplicas(cp), corev1.PodSpec{
		Containers: []corev1.Container{container},
		Volumes: append(secretVolumes(cp.Name, map[string]lodiav1alpha1.Secret{"kubeconfig": lodiav1alpha1.SchedulerKubeconfigSecret}),
			configMapVolume("config", cp.Name+"-scheduler-config")),
	})
}

// deployment mounts no ServiceAccount token: the components talk to the
// tenant's API server, never to the management cluster. The operator revision
// is stamped on the Deployment, never on its pod template, so that a revision
// that renders nothing new rolls no pod.
func (r rendering) deployment(component string, replicas int32, pod corev1.PodSpec) *appsv1.Deployment {
	cp := r.cp
	labels := podLabels(cp.Name, component)
	restricted(&pod)
	goRuntime(&pod, component)
	pod.AutomountServiceAccountToken = new(false)
	pod.EnableServiceLinks = new(false)
	if p := cp.Spec.Placement; p != nil {
		pod.NodeSelector, pod.Tolerations, pod.PriorityClassName = p.PodNodeSelector(), p.PodTolerations(), p.PriorityClassName
	}
	if ha := cp.Spec.HighAvailability; ha != (lodiav1alpha1.HighAvailability{}) {
		pod.TopologySpreadConstraints = spread(ha.FailureTolerance, labels, replicas)
	}
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: pod}
	if hash, ok := r.hashes[component]; ok {
		template.Annotations = map[string]string{restartHashAnnotation: hash}
	}
	// @todo: stop this roll for a member restored from snapshots once etcd-backup-restore restores with RevisionBump and MarkCompacted; a member that starts empty keeps it (todo.md).
	if detectionTime := rollsFor(cp, component); detectionTime != nil {
		if template.Annotations == nil {
			template.Annotations = map[string]string{}
		}
		template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation] = annotated(*detectionTime)
	}
	if component == apiServer && r.reduction != nil {
		if template.Annotations == nil {
			template.Annotations = map[string]string{}
		}
		template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] = annotated(*r.reduction)
	}
	d := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
		Spec: appsv1.DeploymentSpec{
			Replicas: new(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: template,
			Strategy: appsv1.DeploymentStrategy{
				Type:          appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: new(intstr.FromString("100%")), MaxUnavailable: new(intstr.FromInt32(0))},
			},
		},
	}
	maps.Copy(d.Labels, map[string]string{lodiav1alpha1.ComponentLabel: component})
	d.Annotations = map[string]string{lodiav1alpha1.OperatorRevisionAnnotation: r.revision}
	return d
}

// restricted runs every container of pod under the restricted Pod Security
// profile as user and group 65532 on a read-only root. kube-apiserver keeps
// NET_BIND_SERVICE in its bounding set: its binary carries that file
// capability, and the kernel refuses to exec it without
// (https://github.com/torvalds/linux/blob/v7.3/security/commoncap.c#L620-L657).
func restricted(pod *corev1.PodSpec) {
	pod.SecurityContext = &corev1.PodSecurityContext{
		RunAsUser:      new(int64(65532)),
		RunAsGroup:     new(int64(65532)),
		RunAsNonRoot:   new(true),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			security := &corev1.SecurityContext{
				AllowPrivilegeEscalation: new(false),
				ReadOnlyRootFilesystem:   new(true),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			}
			if containers[i].Name == apiServer {
				// @todo: drop the added capability once every minor Lodia runs ships kube-apiserver without its file capability (kubernetes#143393, todo.md).
				security.Capabilities.Add = []corev1.Capability{"NET_BIND_SERVICE"}
			}
			containers[i].SecurityContext = security
		}
	}
}

// goRuntime sets the Go runtime of every container of pod, each a Go
// program, from its memory limit, with GOGC=50 on the component's own.
func goRuntime(pod *corev1.PodSpec, component string) {
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			containers[i].Env = goruntime.Env(containers[i].Resources, containers[i].Name == component)
		}
	}
}

// rollsFor is the memberRestore.detectionTime the component's template carries:
// the API server's is the record's, and the controller manager's and the
// scheduler's the value every API server replica runs, as they run at its
// version, so that they roll once it has rolled and never again for a later
// rollout of the API server. Both come from the read at the top of the pass,
// since a render from a cache behind the record would roll the API server
// back and forth.
func rollsFor(cp *lodiav1alpha1.ControlPlane, component string) *metav1.Time {
	if component == apiServer {
		if record := cp.Status.MemberRestore; record != (lodiav1alpha1.MemberRestoreStatus{}) {
			return &record.DetectionTime
		}
		return nil
	}
	if c := cp.Status.Components; c != nil {
		return c.APIServer.MemberRestoreDetectionTime
	}
	return nil
}

func annotated(t metav1.Time) string { return t.UTC().Format(time.RFC3339) }

func defaultReplicas(cp *lodiav1alpha1.ControlPlane) int32 {
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		return 2
	}
	return 1
}

// spread requires as many nodes as a component has replicas, and as many
// zones, at most three: minDomains keeps a replica Pending rather than beside
// another while too few exist. A rollout's new pods spread among themselves.
func spread(tolerance lodiav1alpha1.FailureTolerance, labels map[string]string, replicas int32) []corev1.TopologySpreadConstraint {
	domains := map[string]int32{corev1.LabelHostname: replicas}
	if tolerance == "Zone" {
		domains[corev1.LabelTopologyZone] = min(replicas, 3)
	}
	var out []corev1.TopologySpreadConstraint
	for _, key := range slices.Sorted(maps.Keys(domains)) {
		out = append(out, corev1.TopologySpreadConstraint{
			MaxSkew:           1,
			TopologyKey:       key,
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: labels},
			MinDomains:        new(domains[key]),
			NodeTaintsPolicy:  new(corev1.NodeInclusionPolicyHonor),
			MatchLabelKeys:    []string{appsv1.DefaultDeploymentUniqueLabelKey},
		})
	}
	return out
}

func podDisruptionBudgets(cp *lodiav1alpha1.ControlPlane) []*policyv1.PodDisruptionBudget {
	if cp.Spec.HighAvailability == (lodiav1alpha1.HighAvailability{}) {
		return nil
	}
	var out []*policyv1.PodDisruptionBudget
	for _, component := range components {
		out = append(out, &policyv1.PodDisruptionBudget{
			TypeMeta:   metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
			ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
			Spec: policyv1.PodDisruptionBudgetSpec{
				MaxUnavailable:             new(intstr.FromInt32(1)),
				Selector:                   &metav1.LabelSelector{MatchLabels: podLabels(cp.Name, component)},
				UnhealthyPodEvictionPolicy: new(policyv1.AlwaysAllow),
			},
		})
	}
	return out
}

// networkPolicies admit to each component's pods their ingress, the API
// server's two ports, and the tunnel's in gateway mode, being the public
// endpoint, and the controllers taking nothing; the kubelet's probes come
// from the node, which a NetworkPolicy does not block
// (https://kubernetes.io/docs/concepts/services-networking/network-policies/).
// Each pod's whole egress is in its component's policy, since a second policy
// with the Egress type would cut the pods to its own rules wherever this one
// is not written yet: DNS and the API server's pods for every component, and
// for the API server its etcd, public networks and the platform's rules.
// konnectivity-server's and the tunnel's ports go by number: implementations
// such as kube-network-policies, which kind's kindnetd runs, resolve a named
// port in the main containers alone, not in a native sidecar
// (https://github.com/kubernetes-sigs/kube-network-policies/blob/f67f0fb35e2b/pkg/api/helper.go#L17-L26).
// The API server's ingress port goes by name, which also admits the node port
// a pod of an older render listens on.
func networkPolicies(cp *lodiav1alpha1.ControlPlane, network egress.Network) []*networkingv1.NetworkPolicy {
	var out []*networkingv1.NetworkPolicy
	for _, component := range components {
		p := &networkingv1.NetworkPolicy{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
			ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: podLabels(cp.Name, component)},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
				Egress:      append(network.DNS(), apiServersEgress(cp)),
			},
		}
		if component == apiServer {
			var ports []networkingv1.NetworkPolicyPort
			numbers := []intstr.IntOrString{intstr.FromString("https"), intstr.FromInt32(konnectivityPort)}
			if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
				numbers = append(numbers, intstr.FromInt32(tunnelPort))
			}
			for _, port := range numbers {
				ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(port)})
			}
			p.Spec.Ingress = []networkingv1.NetworkPolicyIngressRule{{Ports: ports}}
			p.Spec.Egress = append(p.Spec.Egress, etcddruid.ClientEgress(cp))
			p.Spec.Egress = append(p.Spec.Egress, network.Public()...)
			for i := range network.APIServerEgress {
				p.Spec.Egress = append(p.Spec.Egress, *network.APIServerEgress[i].DeepCopy())
			}
		}
		out = append(out, p)
	}
	return out
}

// apiServersEgress admits the API server's pods on its port by the API
// Service's selector, so that an engine that checks a rule before the
// Service's address is rewritten, as the AWS network policy controller does,
// admits that address too.
func apiServersEgress(cp *lodiav1alpha1.ControlPlane) networkingv1.NetworkPolicyEgressRule {
	return networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: service(cp).Spec.Selector}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(kubernetesPort))}},
	}
}

// merged are the list flags whose tenant entries follow Lodia's rather than
// replace them; the schema refuses the tenant every other flag Lodia sets.
var merged = []string{"enable-admission-plugins", "controllers", "api-audiences"}

// command puts the flags Lodia sets, those it repeats, each value in its
// order, and the tenant's extra ones in a fixed order, so an unchanged
// ControlPlane renders the same pod template. An extra entry under the name
// of a flag Lodia sets never replaces it: one the schema refused only after
// it was stored stays valid until it changes.
func command(binary string, flags map[string]string, repeated map[string][]string, extra []lodiav1alpha1.Arg, gates map[string]bool) []string {
	all := maps.Clone(flags)
	for _, arg := range extra {
		name, value := arg.Name, string(ptr.Deref(arg.Value, ""))
		own, set := flags[name]
		switch {
		case set && slices.Contains(merged, name):
			entries := strings.Split(own, ",")
			for entry := range strings.SplitSeq(value, ",") {
				if entry != "" && !slices.Contains(entries, entry) {
					entries = append(entries, entry)
				}
			}
			value = strings.Join(entries, ",")
		case set:
			continue
		}
		all[name] = value
	}
	if len(gates) > 0 {
		var pairs []string
		for _, gate := range slices.Sorted(maps.Keys(gates)) {
			pairs = append(pairs, gate+"="+strconv.FormatBool(gates[gate]))
		}
		all["feature-gates"] = strings.Join(pairs, ",")
	}
	values := map[string][]string{}
	for name, value := range all {
		values[name] = []string{value}
	}
	maps.Copy(values, repeated)
	out := []string{binary}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		for _, value := range values[name] {
			out = append(out, "--"+name+"="+value)
		}
	}
	return out
}

// The probes are kubeadm's
// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/cmd/kubeadm/app/util/staticpod/utils.go#L255-L296,
// https://github.com/kubernetes/kubernetes/blob/v1.37.1/cmd/kubeadm/app/phases/controlplane/manifests.go#L67-L107):
// the startup probe's 24 failures are its default four minutes for a
// component to come up, ten seconds apart.
func livenessProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 10, 15, 8, 10)
}

func readinessProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 0, 15, 3, 1)
}

func startupProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 10, 15, 24, 10)
}

func httpsProbe(path string, port intstr.IntOrString, initialDelay, timeout, failures, period int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Scheme: corev1.URISchemeHTTPS, Path: path, Port: port}},
		InitialDelaySeconds: initialDelay,
		TimeoutSeconds:      timeout,
		FailureThreshold:    failures,
		PeriodSeconds:       period,
	}
}

// resources are override merged over the operator's defaults for the
// container named.
func (r rendering) resources(container string, override *lodiav1alpha1.Resources) corev1.ResourceRequirements {
	return override.Requirements(r.defaults[container])
}

func mounts(names ...string) []corev1.VolumeMount {
	out := make([]corev1.VolumeMount, 0, len(names))
	for _, name := range names {
		out = append(out, corev1.VolumeMount{Name: name, MountPath: "/etc/lodia/" + name, ReadOnly: true})
	}
	return out
}

func secretVolumes(cp string, byVolume map[string]lodiav1alpha1.Secret) []corev1.Volume {
	out := make([]corev1.Volume, 0, len(byVolume))
	for _, name := range slices.Sorted(maps.Keys(byVolume)) {
		out = append(out, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: byVolume[name].Name(cp)}}})
	}
	return out
}

func configMapVolume(name, configMap string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: configMap},
	}}}
}

func joined(cidrs []lodiav1alpha1.CIDR) string {
	out := make([]string, 0, len(cidrs))
	for _, cidr := range cidrs {
		out = append(out, string(cidr))
	}
	return strings.Join(out, ",")
}
