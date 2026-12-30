# Configure one ACE node

The [fusionnet package](native/fusionnet) accepts endpoint settings at construction time. Create one selector per trusted node and local network. The application supplies the approved IP addresses, socket openers and a fresh ticket from the [issuer](SELFHOST.md). The library starts no listeners and performs no endpoint discovery.

## Client

This example takes a preapproved IPv4 address and a TCP opener. Replace the example DNS names with the names on your certificates. The address determines where to connect. The DNS name determines which certificate to accept.

```go
func dialNode(ctx context.Context, ip netip.Addr, open fusionnet.OpenTCP, ticket string) (*fusionnet.Client, error) {
    cfg := fusionnet.EndpointConfig{
        ServerName: "node.example.org",
        FirstPort:  24430,
    }
    selector, err := fusionnet.NewSelector(cfg)
    if err != nil {
        return nil, err
    }
    offer := fusionnet.Candidate{
        Network: "tcp4",
        Address: netip.AddrPortFrom(ip, uint16(cfg.FirstPort)),
        OpenTCP: open,
    }
    client, _, err := selector.Dial(ctx, []fusionnet.Candidate{offer}, "tcp4", ticket, 1)
    return client, err
}
```

Use `github.com/ace3559798514-stack/ace-tunnel/native/fusionnet` with the standard `context` and `net/netip` packages. In a long-running application keep the selector between dials. `Reset` cancels pending selection and clears network hints while retaining the original node and trust settings. Changing the configuration requires a new selector. Keep the dial context alive for the session lifetime and close the client when done.

* `ServerName` and `FirstPort` are required. Names are dot-separated ASCII DNS labels, with no trailing dot, wildcard, IP literal, port or URL syntax. Use A-labels for internationalized names. Names are converted to lowercase. The final label must start with a letter.
* The first port must be in 1–65533. All direct offers use this base port. TCP uses one port. UDP slots 0, 1 and 2 use the base port plus their slot index. The example uses TCP 24430 and UDP 24430–24432.
* Supply at most one candidate per network. Use `OpenTCP` for `tcp4` or `tcp6` and `OpenUDP` for `udp4` or `udp6`. Each opener must honor the requested family and address, bind the authorized physical network and return a fresh socket. TCP openers must honor context cancellation. UDP openers must return promptly. Private direct node addresses and loopback are supported. Exit destination policy is separate.
* `auto` selects only among the supplied candidates. An explicit network restricts selection to that family and transport. Admission follows peer verification and the return-path challenge. Use a fresh one-use ticket after any failed or uncertain attempt. A single admission, lease and accounting policy cover all selected slots.

## Server

Use the same node name, first port and optional website settings on the server. Supply the authorization callback from the issuer, including its lease, exit policy, accounting callback and release function.

```go
acceptor, err := fusionnet.NewAcceptorForEndpoint(ctx, provider.Authorize, fusion.Hooks{}, cfg)
if err != nil {
    return err
}
defer acceptor.Close()
tcpConfig, err := acceptor.TCPServerConfig(nodeCert)
if err != nil {
    return err
}
udpConfig, err := acceptor.ServerConfig(nodeCert)
if err != nil {
    return err
}
```

Import `fusion` from `github.com/ace3559798514-stack/ace-tunnel/loopback/fusion`. Use the returned configurations with `crypto/tls` and the repository's `deps/pion-dtls` package. The application owns the listening sockets, bounded handshakes, connection limits and shutdown. After successful handshake pass each TCP connection to `acceptor.AcceptTCP(conn)` and each DTLS connection to `acceptor.Accept(conn, slot)`. Calculate the zero-based slot from the physical UDP listening port. Keep both listeners on the same acceptor. A successful handoff transfers ownership to the acceptor.

The configuration builders check the node certificate's DNS name and require the matching SNI during handshake. Clients independently verify the chain, validity and hostname. TCP uses TLS 1.3 and the ACE TCP application protocol. UDP uses certificate-authenticated DTLS with the ACE datagram protocol. The server operator must provision a matching private key, chain and valid certificate.

## Optional website

Before constructing either side, set `WebsiteHost` and `WebsitePath` together. Omitting both disables website ingress on configured instances. `WebsitePort` defaults to 443 and can be set to 1–65535. The path must start with a slash and contain 1–255 additional ASCII characters. Use segments containing letters, digits, hyphens, periods, underscores or tildes. Empty segments, dot segments, percent escapes, fragments and query strings are rejected.

```go
cfg.WebsiteHost = "edge.example.org"
cfg.WebsitePort = 9443
cfg.WebsitePath = "/public/v1/transport"
```

Construct a candidate with `selector.WebsiteTCP4(approvedIPv4, open)`. It occupies the `tcp4` slot. Use `selector.WithWebsiteBackup(offer, secondIPv4, open)` for one other public IPv4 address of that same site. Use the returned candidate unchanged with its original selector. Both addresses must be approved by the application. The HTTP client pins the opener to the selected address, uses no proxy and rejects redirects.

Mount `acceptor.WebsiteHandler(nodeCert)` behind the configured HTTPS origin, checking the returned error first. Preserve HTTP/1.1 WebSocket upgrades, the exact request path, and the authority including any nondefault port. The example requires `Host: edge.example.org:9443`. Only expose the HTTP backend through its intended HTTPS origin. There is no need for a path rewrite. The website transports an inner TLS 1.3 connection whose peer is still `ServerName`. The ticket is sent only inside that connection.

## Trust and compatibility

Each nil trust pool uses system roots. A non-nil `RootCAs` selects an explicit trust pool for the node. `WebsiteRootCAs` independently controls the outer HTTPS connection. Each supplied pool is cloned when the selector is constructed and replaces the default roots for that layer. Provision these settings over a trusted channel. Neither layer accepts unverified peers. The website cannot issue tickets or change node identity through this transport.

The zero-value `Selector`, `NewAcceptor` and package-level dial and certificate helpers retain the legacy example defaults. Use the instance methods for configured deployments. The optional legacy `WithPacketMask` wrapper assumes the example port range. It is outside the custom-port API. No `fusionlab` tag is needed for configured selectors.

Run `go test -mod=readonly -run '^TestEndpoint' ./native/fusionnet` from the repository root. Tests use temporary local certificates, in-memory pipes and ephemeral loopback listeners. They exercise custom names and ports, independent trust pools, invalid configuration, rejected identities, website backup and single admission with accounting. They do not establish if any deployed node is reachable.
