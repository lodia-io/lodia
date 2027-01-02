// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"cmp"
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

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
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
	// longestPage is far above what a helper says, and what etcd counts.
	longestPage = 4 << 20
	metricsPath = "/metrics"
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
	// Leader is 0 where the member knows none.
	Leader etcdpage.ID
	// Version is of the etcd that runs, such as 3.7.5.
	Version string
	Learner bool
	// Alarms are those that any member has armed.
	Alarms []Alarm
	// NotRead says why the member gave no list of the members or no read through the quorum, and is nil for one that serves.
	// Members and Revision are the quorum's, and empty beside it.
	NotRead  error
	Members  []Listed
	Revision int64
	// Connected are the members to which this one holds a connection, and Sends those to which it is sending a whole database.
	// Both are of a member that serves beside others, and Unmeasured says why they are not known.
	Connected, Sends []etcdpage.ID
	Unmeasured       error
}

// Alarm has etcd's own name for its type, such as NOSPACE.
type Alarm struct {
	Member etcdpage.ID
	Type   string
}

// Listed is a member as etcd's list has it, without a Name as long as it has never run.
type Listed struct {
	ID       etcdpage.ID
	Name     string
	PeerURLs []string
	Learner  bool
}

// PeerURL is the address from which etcd reckons the member's ID, as the render has the member advertise it.
func PeerURL(namespace, cp, pod string) string {
	return "https://" + net.JoinHostPort(contract.EtcdMemberHost(namespace, cp, pod), strconv.Itoa(etcdpage.PortPeers))
}

// Page is what the helper in pod says, and an error where another pod has the address by now.
func (c *Client) Page(ctx context.Context, pod *corev1.Pod) (*etcdpage.Page, error) {
	page := &etcdpage.Page{}
	if err := c.get(ctx, pod, etcdpage.StartPath, func(body io.Reader) error {
		if json.UnmarshalRead(body, page) != nil {
			return errors.New("it is not a helper's page")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if page.Pod != string(pod.UID) {
		return nil, fmt.Errorf("the page is of the pod with the UID %q, and not of this one", page.Pod)
	}
	return page, nil
}

func (c *Client) get(ctx context.Context, pod *corev1.Pod, path string, read func(io.Reader) error) error {
	address, err := addressOf(pod, etcdpage.PortHelper)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+path, http.NoBody)
	if err != nil {
		return err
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
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP status %s", response.Status)
	}
	if err := read(io.LimitReader(response.Body, longestPage)); err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	return nil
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
		Cluster: etcdpage.ID(said.Header.GetClusterId()), Member: etcdpage.ID(said.Header.GetMemberId()), Leader: etcdpage.ID(said.Leader),
		Version: said.Version, Learner: said.IsLearner, Alarms: alarms(said),
	}
	// A member that lags behind the quorum, or that was removed from it, gives none
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L1675-L1680).
	list, err := within(ctx, func(ctx context.Context) (*clientv3.MemberListResponse, error) { return etcd.MemberList(ctx) })
	if err != nil {
		answer.NotRead = err
		return answer, nil
	}
	read, err := within(ctx, func(ctx context.Context) (*clientv3.GetResponse, error) { return etcd.Get(ctx, noKey) })
	if err != nil {
		answer.NotRead = err
		return answer, nil
	}
	if err := answer.sameAs(read.Header); err != nil {
		return nil, err
	}
	answer.Revision = read.Header.GetRevision()
	for _, member := range list.Members {
		answer.Members = append(answer.Members, Listed{
			ID: etcdpage.ID(member.GetID()), Name: member.GetName(), PeerURLs: member.GetPeerURLs(), Learner: member.GetIsLearner(),
		})
	}
	if len(answer.Members) > 1 {
		answer.Unmeasured = c.measure(ctx, pod, answer)
	}
	return answer, nil
}

// sameAs is an error for a later answer that another member gave.
// Each question may dial anew, and another etcd may have the pod's address by then, or run in the same pod on new data
// (https://github.com/etcd-io/etcd/blob/v3.7.5/client/v3/maintenance.go#L204-L215).
func (a *Answer) sameAs(later *etcdserverpb.ResponseHeader) error {
	if cluster, member := etcdpage.ID(later.GetClusterId()), etcdpage.ID(later.GetMemberId()); cluster != a.Cluster || member != a.Member {
		return fmt.Errorf("the member %s of the cluster %s answered first, and the member %s of the cluster %s after it", a.Member, a.Cluster, member, cluster)
	}
	return nil
}

// noKey is asked for where only the answer counts.
const noKey = "health"

// Held is the revision that the member which gave this answer has by itself, and a learner gives no other.
func (c *Client) Held(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod, asked *Answer) (int64, error) {
	etcd, err := c.connect(ctx, cp, set, pod, true)
	if err != nil {
		return 0, err
	}
	defer func() { _ = etcd.Close() }()
	read, err := within(ctx, func(ctx context.Context) (*clientv3.GetResponse, error) {
		return etcd.Get(ctx, noKey, clientv3.WithSerializable())
	})
	if err == nil {
		err = asked.sameAs(read.Header)
	}
	if err != nil {
		return 0, err
	}
	return read.Header.GetRevision(), nil
}

// ListAlarms has etcd write an entry into its log, as each list of the alarms does
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/v3_server.go#L805-L811).
func (c *Client) ListAlarms(ctx context.Context, cp string, set *appsv1.StatefulSet, pod *corev1.Pod) error {
	etcd, err := c.connect(ctx, cp, set, pod, true)
	if err != nil {
		return err
	}
	defer func() { _ = etcd.Close() }()
	_, err = within(ctx, etcd.AlarmList)
	return err
}

// measure reads from the member's metrics whom it is connected to and whom it sends a database
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/rafthttp/metrics.go#L20-L98).
func (c *Client) measure(ctx context.Context, pod *corev1.Pod, answer *Answer) error {
	return c.get(ctx, pod, metricsPath, func(body io.Reader) error {
		parser := expfmt.NewTextParser(model.UTF8Validation)
		families, err := parser.TextToMetricFamilies(body)
		if err != nil {
			return errors.New("they are not etcd's metrics")
		}
		peers := func(metric, label string) (of []etcdpage.ID, err error) {
			for _, m := range families[metric].GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "Local" && l.GetValue() != strconv.FormatUint(uint64(answer.Member), 16) {
						return nil, fmt.Errorf("they are of the member %s", l.GetValue())
					}
					if l.GetName() != label || m.GetGauge().GetValue() <= 0 {
						continue
					}
					// etcd leaves out the leading zeros that an ID of the page has.
					id, err := strconv.ParseUint(l.GetValue(), 16, 64)
					if err != nil {
						return nil, fmt.Errorf("read the label %s of the metric %s: %w", label, metric, err)
					}
					of = append(of, etcdpage.ID(id))
				}
			}
			return of, nil
		}
		connected, err := peers("etcd_network_active_peers", "Remote")
		if err != nil {
			return err
		}
		sends, err := peers("etcd_network_snapshot_send_inflights_total", "To")
		if err != nil {
			return err
		}
		answer.Connected, answer.Sends = connected, sends
		return nil
	})
}

// alarms reads them from what the member knows, where a request for their list would write an entry into etcd's log
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/v3_server.go#L805-L811).
// Each stands there among the errors, as memberID:<ID> alarm:<type> with the ID in decimal digits, and with one space or two between them
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/maintenance.go#L292-L294,
// google.golang.org/protobuf@v1.36.12 internal/encoding/text/encode.go).
func alarms(said *clientv3.StatusResponse) []Alarm {
	var armed []Alarm
	for _, e := range said.Errors {
		fields := strings.Fields(e)
		if len(fields) != 2 {
			continue
		}
		of, member := strings.CutPrefix(fields[0], "memberID:")
		kind, alarm := strings.CutPrefix(fields[1], "alarm:")
		_, known := etcdserverpb.AlarmType_value[kind]
		if id, err := strconv.ParseUint(of, 10, 64); member && alarm && known && err == nil {
			armed = append(armed, Alarm{Member: etcdpage.ID(id), Type: kind})
		}
	}
	slices.SortFunc(armed, func(a, b Alarm) int { return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.Member, b.Member)) })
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
