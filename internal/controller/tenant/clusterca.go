// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/tenantclient"
)

const clusterInfoKey = "kubeconfig"

func rootCAEntry() entry {
	return entry{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "kube-root-ca.crt"}
}

func serverOf(endpoint lodiav1alpha1.EndpointStatus) string {
	return "https://" + net.JoinHostPort(endpoint.APIServer.Host, strconv.Itoa(int(endpoint.APIServer.Port)))
}

// clusterInfo is what kubeadm join reads, the whole ConfigMap for both of its writers, render and shareClusterCA.
// They share a field manager, so that an apply without a field would remove it.
func clusterInfo(server string, clusterCA []byte) (*unstructured.Unstructured, error) {
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{Clusters: map[string]*clientcmdapi.Cluster{"": {Server: server, CertificateAuthorityData: clusterCA}}})
	if err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "cluster-info",
			"namespace": metav1.NamespacePublic,
			"labels":    map[string]any{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy},
		},
		"data": map[string]any{clusterInfoKey: string(kubeconfig)},
	}}, nil
}

// shareClusterCA brings a new CA into the cluster-info of a held tenant, since a node that joins before the grant has to know it.
// The failure is a refusal, over which the ConfigMap stands as it was, and the error of a request without an answer.
func (r *Reconciler) shareClusterCA(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, tenant tenantAPI, bundle *corev1.Secret) (*failure, error) {
	stamp, signed, err := clusterCATime(ctx, cp, tenant, bundle)
	if err != nil || !signed {
		return nil, err
	}
	shared, err := tenant.replaceClusterCA(ctx, cp, bundle.Data[lodiav1alpha1.CACertKey])
	if f, ok := errors.AsType[*failure](err); ok && f.verdict != "" {
		return f, nil
	}
	if err != nil || !shared || stamp == nil {
		return nil, err
	}
	return nil, r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{ClusterCATime: stamp})
}

// clusterInfoOf returns the kubeconfig of a stored cluster-info and whether it leads to server.
func clusterInfoOf(body []byte, server string) (file string, leads bool) {
	stored, err := tenantclient.Decode(body, nil, fileOf(clusterInfoKey))
	if err != nil {
		return "", false
	}
	return *stored, strings.Contains(*stored, "server: "+server+"\n")
}

// keepClusterInfo has info repeat the kubeconfig that the tenant has, if that leads to server.
func (a tenantAPI) keepClusterInfo(ctx context.Context, info *unstructured.Unstructured, server string) error {
	body, err := a.read(ctx, entryOf(info))
	if err != nil {
		return failed(entryOf(info), err)
	}
	if body == nil {
		return nil
	}
	if file, leads := clusterInfoOf(body, server); leads {
		return unstructured.SetNestedField(info.Object, file, "data", clusterInfoKey)
	}
	return nil
}

// replaceClusterCA changes the CA of cluster-info alone, since a moved endpoint waits for the grant, and says whether the tenant has it.
// One that does not lead to status.endpoint gets status.addons.endpoint, which follows a move once every add-on has it, and status.endpoint while that is empty.
// Its own server is never written back, since a person may have edited it.
// One that is missing the rest of the held pass makes again, and one of another owner stays.
func (a tenantAPI) replaceClusterCA(ctx context.Context, cp *lodiav1alpha1.ControlPlane, clusterCA []byte) (bool, error) {
	e := entry{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespacePublic, Name: "cluster-info"}
	body, err := a.read(ctx, e)
	if err != nil {
		return false, failed(e, err)
	}
	if body == nil {
		return false, nil
	}
	endpoint := cp.Status.Endpoint
	file, leads := clusterInfoOf(body, serverOf(endpoint))
	if addons := cp.Status.Addons; !leads && addons != nil && addons.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		endpoint = addons.Endpoint
	}
	info, err := clusterInfo(serverOf(endpoint), clusterCA)
	if err != nil {
		return false, err
	}
	existing, err := tenantclient.Decode(body, nil, objectOf(e.Kind, info.Object))
	if err != nil {
		return false, failed(e, err)
	}
	if !existing.applied {
		return false, nil
	}
	if wanted, _, _ := unstructured.NestedString(info.Object, "data", clusterInfoKey); file == wanted {
		return true, nil
	}
	// The rest of the pass compares the object with its own render, which may have a newer endpoint.
	a.seen = map[entry]*object{e.id(): existing}
	err = a.apply(ctx, info, true)
	return err == nil, err
}

// clusterCATime says whether cluster-info may hold bundle: before the first controller manager is at work, and once one is that has read it.
// It returns the stamp of bundle for status, unless that has it.
// A controller manager reads the bundle only when it starts, and writes it into kube-root-ca.crt
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-controller-manager/app/certificates.go#L266-L283).
// It signs cluster-info for each token, and kubeadm join fails at once by the signature of another kubeconfig
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubeadm/app/discovery/token/token.go#L183-L185).
func clusterCATime(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, bundle *corev1.Secret) (stamp *metav1.Time, signed bool, err error) {
	stamp = &metav1.Time{Time: contract.RestartTime(bundle.Annotations)}
	if addons := cp.Status.Addons; addons != nil && stamp.Equal(addons.ClusterCATime) {
		return nil, true, nil
	}
	components := cp.Status.Components
	if components == nil || components.ControllerManager.RestartTime == nil {
		return nil, true, nil
	}
	if components.ControllerManager.RestartTime.Before(stamp) {
		return nil, false, nil
	}
	body, err := tenant.read(ctx, rootCAEntry())
	if err != nil {
		return nil, false, failed(rootCAEntry(), err)
	}
	if body == nil {
		return nil, false, nil
	}
	if file, err := tenantclient.Decode(body, nil, fileOf(corev1.ServiceAccountRootCAKey)); err == nil && *file == string(bundle.Data[lodiav1alpha1.CACertKey]) {
		return stamp, true, nil
	}
	return nil, false, nil
}
