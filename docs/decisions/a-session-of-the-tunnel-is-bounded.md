# What a session of the tunnel takes has a bound

Decided 2027-01-01.

## Decision

Anybody who reaches the Gateway can open a session of the [tunnel](apiserver-proxy.md), so neither end leaves its memory or its time to the client:

- **`serve` counts 576 KiB for a session**, and takes as many as its memory limit holds.
  The buffers of its sockets have a fixed size.
- **The API server's pod sets `net.ipv4.tcp_wmem`**, by which no socket keeps more than some 512 KiB of what its client does not read.
  It does so behind a Gateway alone.
- **A session ends once its client takes nothing for a minute** while an answer waits for it: `serve` gives each write to its client that long.
  Its place is free 30 seconds later.

## Why

- The kernel's buffers [grow to megabytes](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L1160-L1166): 130 clients that read nothing filled the 512Mi that `serve` had.
- What a client does not read stays with kube-apiserver, which sets [no buffer and no deadline](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/server/secure_serving.go#L172-L180) for a write.
  The kernel [sizes that socket](https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp_input.c#L440-L470) by how much `serve` takes at once, and stops only at `tcp_wmem`.
  With it a session leaves some 0.7 MiB, and without it up to 2.7.
- The bound is the pod's, since `serve` can set nothing for the other end of its connection.
- It slows only a client near the Envoy: one 1 ms away gets 111 MiB a second at `api`, not 157, and one 20 ms away 61, not 65.
  The long way is Envoy's own socket.
- Without a Gateway a distant client dials the pod itself, and would be three to four times slower.
- A client can leave while its requests are on the way.
  Envoy then [flushes them](https://github.com/envoyproxy/envoy/blob/v1.39.5/source/common/tcp_proxy/upstream.cc#L130-L137) and reads no answer, `serve` cannot pass them on, and the API server cannot answer: each waits for the next.
  Without the minute Envoy counts that connection among its 1,024 until its [idle timeout](https://github.com/envoyproxy/envoy/blob/v1.40.2/api/envoy/extensions/filters/network/tcp_proxy/v3/tcp_proxy.proto#L276-L284), an hour by default.
  405 seconds after 1,100 such clients had vanished, a new one was still refused.
- A quiet session, such as a watch, is not meant: `serve` writes nothing to it, so no time runs.

## Rejected

- **A network's segment, announced on `serve`'s dial:** it makes the API server's socket smaller and bounds nothing, and 1.7 MiB stayed in one.
- **`net.ipv4.tcp_notsent_lowat` in the pod:** a session left as much as without it, and Pod Security [allows it](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/pod-security-admission/policy/check_sysctls.go#L112-L115) only from Kubernetes 1.37 on.
- **`TCP_USER_TIMEOUT` on the socket to the client:** it ends clients that read on.
  The kernel notes when a window closes, and forgets it only once [all of the next segment fits](https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp_input.c#L3424-L3446).
  A receiver that takes little at a time may never have room for it.
  Go's own HTTP server has [a time for each write](https://github.com/golang/go/blob/go1.27.5/src/net/http/http.go#L309-L312), too.

## Consequences

- The API server's memory limit has to hold [what a full tunnel leaves](../reference/configuration.md#memory-and-cpu).
- A client that leaves an answer unread for a minute, such as a stopped process, loses its connection.
  One that was fast and then takes less than some 20 KiB a second can lose it, too: Envoy takes more from `serve` only once [a third of its own full socket is free](https://github.com/torvalds/linux/blob/v6.17/include/net/sock.h#L1390-L1394), up to 1.3 MiB.
- A flood that is quiet, reads slowly or has no more to ask keeps its places at the Envoy, as at `api` and `konnectivity`.
- At `api` nothing ends a session so: 56 seconds after such clients had left an Envoy 1.39, it still held their 1,024 connections.
- A namespace whose Pod Security is pinned to a version before 1.32 [refuses the pod](https://github.com/kubernetes/kubernetes/blob/v1.35.0/staging/src/k8s.io/pod-security-admission/policy/check_sysctls.go#L75-L106).

## Code

- `internal/tunnel/server.go` — `sessionMemory`, the buffers and `UnreadTimeout`.
- `internal/controller/workloads/render.go` — `apiServer`, the pod's bound.
- `test/e2e/gateway_nightly_test.go` — `TestGatewayClusterCARotation`, a flood that reads nothing.
