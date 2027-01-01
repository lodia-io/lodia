// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	callTime = 7 * time.Second
	// longestPage is far above what a helper says.
	longestPage = 1 << 20
)

// Client asks a member of a tenant's etcd, and its helper, by the address and the name of the member's pod.
// It keeps no connection, and ignores the environment's proxy, which the object store may need.
type Client struct {
	Secrets client.Reader
	// Dial is nil for a plain one.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
}

// Answer is what a member says of its etcd.
type Answer struct {
	Cluster, Member etcdpage.ID
	// Version is of the etcd that runs, such as 3.7.5.
	Version string
	Learner bool
	// Alarms are the types of those that any member has armed, by etcd's own names, such as NOSPACE.
	Alarms []string
	// Voters are those that the member lists, and NotListed says why there are none.
	Voters    []Voter
	NotListed error
	// NotRead says why a read through the quorum failed, and is nil for a member that serves.
	NotRead error
}

// PeerURL is the address from which etcd reckons the member's ID, as the render has the member advertise it.
func PeerURL(namespace, cp, pod string) string {
	return "https://" + net.JoinHostPort(contract.EtcdMemberHost(namespace, cp, pod), strconv.Itoa(etcdpage.PortPeers))
}

// Page is what the helper in pod says, and an error where another pod has the address by now.
func (c *Client) Page(ctx context.Context, pod *corev1.Pod) (*etcdpage.Page, error) {
	address, err := addressOf(pod, etcdpage.PortHelper)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+etcdpage.StartPath, http.NoBody)
	if err != nil {
		return nil, err
	}
	dial := c.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	// The transport would let a dial go on after its request has ended
	// (https://github.com/golang/go/blob/go1.27.5/src/net/http/transport.go#L1591-L1596).
	untilTheEnd := func(_ context.Context, network, address string) (net.Conn, error) { return dial(ctx, network, address) }
	response, err := (&http.Transport{DialContext: untilTheEnd, DisableKeepAlives: true}).RoundTrip(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP status %s", response.Status)
	}
	page := &etcdpage.Page{}
	if err := json.UnmarshalRead(io.LimitReader(response.Body, longestPage), page); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("it is not a helper's page")
	}
	if page.Pod != string(pod.UID) {
		return nil, fmt.Errorf("the page is of the pod with the UID %q, and not of this one", page.Pod)
	}
	return page, nil
}

// Ask changes nothing in etcd.
// Its error says why the member has not even given its status, and with one there is no Answer.
func (c *Client) Ask(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) (*Answer, error) {
	etcd, err := c.connect(ctx, cp, set, pod, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = etcd.Close() }()
	said, err := within(ctx, func(ctx context.Context) (*clientv3.StatusResponse, error) {
		return etcd.Status(ctx, etcd.Endpoints()[0])
	})
	if err != nil {
		return nil, err
	}
	answer := &Answer{
		Cluster: etcdpage.ID(said.Header.GetClusterId()), Member: etcdpage.ID(said.Header.GetMemberId()),
		Version: said.Version, Learner: said.IsLearner, Alarms: alarms(said),
	}
	// By its own state alone, so that a member that has lost the quorum still lists the others.
	list, err := within(ctx, func(ctx context.Context) (*clientv3.MemberListResponse, error) {
		return etcd.MemberList(ctx, clientv3.WithSerializable())
	})
	if err != nil {
		answer.NotListed = err
	} else {
		for _, member := range list.Members {
			if !member.GetIsLearner() {
				answer.Voters = append(answer.Voters, Voter{Name: member.GetName(), ID: etcdpage.ID(member.GetID())})
			}
		}
	}
	_, answer.NotRead = within(ctx, func(ctx context.Context) (*clientv3.GetResponse, error) { return etcd.Get(ctx, "health") })
	return answer, nil
}

// alarms reads them from what the member knows, where a request for their list would write an entry into etcd's log
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/v3_server.go#L805-L811).
// Each stands there among the errors, as memberID:<ID> alarm:<type>
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/maintenance.go#L292-L294).
func alarms(said *clientv3.StatusResponse) []string {
	var armed []string
	for of, name := range etcdserverpb.AlarmType_name {
		if etcdserverpb.AlarmType(of) != etcdserverpb.AlarmType_NONE &&
			slices.ContainsFunc(said.Errors, func(e string) bool { return strings.HasSuffix(e, "alarm:"+name) }) {
			armed = append(armed, name)
		}
	}
	slices.Sort(armed)
	return armed
}

func within[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	return call(ctx)
}

// Connect gives etcd's own client to the member in pod alone.
// It signs in with the client's certificate of the generation that set's template names.
func (c *Client) Connect(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) (*clientv3.Client, error) {
	return c.connect(ctx, cp, set, pod, false)
}

func (c *Client) connect(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod, once bool) (*clientv3.Client, error) {
	address, err := addressOf(pod, etcdpage.PortClients)
	if err != nil {
		return nil, err
	}
	credentials, err := c.credentials(ctx, cp, set)
	if err != nil {
		return nil, err
	}
	options := []grpc.DialOption{
		// The credentials' own server name gives way to the address
		// (grpc@v1.86.0 credentials/tls.go, ClientHandshake).
		grpc.WithAuthority(contract.EtcdMemberHost(pod.Namespace, cp, pod.Name)),
	}
	if c.Dial != nil {
		options = append(options, grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) { return c.Dial(ctx, "tcp", address) }))
	}
	var tries uint
	if once {
		// Else the client waits for a member that refuses connections, and tries it 100 times, while whoever asks comes again
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/client/v3/options.go#L24-L46).
		tries, options = 1, append(options, grpc.WithChainUnaryInterceptor(failingFast))
	}
	return open(ctx, "https://"+address, credentials, tries, options...)
}

// Connect gives etcd's own client to one endpoint, for a program that holds its credentials as files.
func Connect(ctx context.Context, endpoint string, credentials *tls.Config) (*clientv3.Client, error) {
	return open(ctx, endpoint, credentials, 0)
}

// open makes a client that writes no log of its own, since its errors hold the cause.
// It pings a member that keeps a call waiting, as kube-apiserver's client does: without that only the kernel finds that a node is gone, after hours
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L61-L65,
// grpc@v1.86.0 internal/tcp_keepalive_unix.go#L30-L54).
// etcd answers a ping while it compacts or defragments, too, and refuses only one within five seconds of the last (etcd@v3.7.5 server/embed/config.go#L69).
func open(ctx context.Context, endpoint string, credentials *tls.Config, tries uint, options ...grpc.DialOption) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Context:              ctx,
		Endpoints:            []string{endpoint},
		DialTimeout:          5 * time.Second,
		DialKeepAliveTime:    30 * time.Second,
		DialKeepAliveTimeout: 10 * time.Second,
		MaxUnaryRetries:      tries,
		TLS:                  credentials,
		Logger:               zap.NewNop(),
		DialOptions:          append(options, grpc.WithNoProxy(), grpc.WithChainUnaryInterceptor(withCause)),
	})
}

func (c *Client) credentials(ctx context.Context, cp string, set *appsv1.StatefulSet) (*tls.Config, error) {
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	generation := CertificateGeneration(cp, set)
	read := func(role contract.EtcdCertificateRole) (*corev1.Secret, error) {
		secret := &corev1.Secret{}
		name := contract.EtcdCertificateSecretName(cp, role, generation)
		if err := c.Secrets.Get(ctx, client.ObjectKey{Namespace: set.Namespace, Name: name}, secret); err != nil {
			return nil, fmt.Errorf("read Secret %s: %w", name, err)
		}
		return secret, nil
	}
	leaf, err := read(contract.EtcdClientRole)
	if err != nil {
		return nil, err
	}
	certificate, err := tls.X509KeyPair(leaf.Data[lodiav1alpha1.TLSCertKey], leaf.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		return nil, fmt.Errorf("read the key pair in Secret %s: %w", leaf.Name, err)
	}
	ca, err := read(contract.EtcdCARole)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca.Data[lodiav1alpha1.CACertKey]) {
		return nil, fmt.Errorf("no CA certificate in Secret %s", ca.Name)
	}
	return &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: roots, MinVersion: tls.VersionTLS12}, nil
}

func addressOf(pod *corev1.Pod, port int) (string, error) {
	if pod.Status.PodIP == "" {
		return "", errors.New("the pod has no address")
	}
	return net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(port)), nil
}

func failingFast(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return invoke(ctx, method, req, reply, conn, append(opts, grpc.WaitForReady(false))...)
}

// withCause names what kept a call from a connection until its time was over.
// The client writes that into its log alone and returns the error of the context
// (etcd@v3.7.5 client/v3/client.go#L604-L627, grpc@v1.86.0 picker_wrapper.go#L122-L135).
func withCause(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoke(ctx, method, req, reply, conn, opts...)
	if cause, unconnected := strings.CutPrefix(status.Convert(err).Message(), "latest balancer error: "); unconnected {
		return fmt.Errorf("%s: %w", cause, ctx.Err())
	}
	return err
}
