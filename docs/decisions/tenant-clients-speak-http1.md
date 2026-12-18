# Lodia's clients of a tenant speak HTTP/1.1, uncompressed, and follow no redirect

Decided 2026-11-14.

## Decision

- **A client of a tenant's API server speaks HTTP/1.1**, whatever the server offers.
- **It opens no more connections than its controller sends requests at once:** seven where Health lists seven kinds side by side, ten by default for `ComponentCredential`s, and one everywhere else.
  A tenant's credentials share one client, and each of their ten workers may be at one of them.
  net/http's own `MaxConnsPerHost` holds the cap.
- **It asks for no compression and follows no redirect.**

## Why

- Over HTTP/2 the server decides how many connections the client keeps.
  net/http pools those apart from its cap ([http2.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/http2.go#L354-L364)).
  A server that allows one stream and answers none makes the client dial again for every request that times out.
- Over HTTP/1.1 the cap counts a connection from its dial to its close ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L218-L223)), whatever the server does.
- HTTP/2 would bring nothing: these clients watch nothing and send few requests at once.
- A redirect could lead the client, with its certificate, to any host that the tenant's administrator chose, and the cap counts each host by itself.
- net/http keeps a gzip reader in a pool after the answer ([transport.go](https://github.com/golang/go/blob/go1.27.4/src/net/http/transport.go#L3336-L3342)), and that memory escapes the figures by which Lodia is sized.

## Rejected

- **A cap in a dialer of Lodia's own, over HTTP/2:** seven honest requests opened up to 20 connections.
  A cap that stops a hostile tenant would stop an honest one, too.
- **HTTP/2 with `StrictMaxConcurrentStreams`:** requests would wait for a limit that the server sets.
- **A pool of Lodia's own on `Transport.NewClientConn`:** worth its code once a client watches a tenant.

## Consequences

- Answers cross the management network uncompressed.
  For a tenant of 5,000 nodes the list of them is 37.5 MB, every 30 seconds.
- A connection stays with the API server replica that it reached until it closes, since `--goaway-chance` moves only HTTP/2 clients ([goaway.go](https://github.com/kubernetes/apiserver/blob/v0.37.1/pkg/server/filters/goaway.go#L67)).
- A tenant that is restored and not yet released costs Health six new connections in every pass, since only one stays open between passes.

## Code

- `internal/tenantclient/client.go`, `bounded.go` — the transport, with the reason at each setting.
- `internal/controller/health/cap_internal_test.go` — HTTP/1 against a server that offers HTTP/2 first, and the cap.
- `internal/controller/health/settings_internal_test.go` — the compression, the redirect and the handshake.
