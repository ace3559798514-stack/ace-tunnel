# Self-hosted admission

The [selfhost package](selfhost) lets a host application issue tickets for one principal on one node. The HTTPS handler and every native acceptor for that principal must share the same in-memory provider. The package starts no listeners and opens no relay connections.

## Provisioning

Generate a unique secret once with `selfhost.GenerateToken()`. Provision it through protected storage on the server and the authorized client. The `ace1_` prefix distinguishes this long-lived credential from the 43-character admission ticket. The suffix encodes 32 random bytes using unpadded base64url. Format checks cannot establish entropy. Never use a password or a fixed test value.

Treat possession of the credential as permission to request new tickets until revocation. Keep credentials, headers, bodies and tickets out of logs, URLs and command-line arguments. Use separate credentials for independent principals and nodes.

## Bind the server

Supply `exit` as a `fusionnet.Exit` with concurrency-safe callbacks. Check destinations in `TCP` and on **every** datagram sent through `UDP`. Enforce shared byte limits in `Pay`. If a protocol is disabled, supply a callback that returns an error. The constructor rejects missing callbacks.

```go
provider, err := selfhost.NewProvider(ctx, selfhost.Config{
    Token: secret, TicketTTL: 30 * time.Second, LeaseTTL: 15 * time.Minute,
    MaxPending: 4, MaxActive: 2, Exit: exit,
})
if err != nil {
    return err
}
defer provider.Revoke() // At the end of the service lifetime.
acceptor := fusionnet.NewAcceptor(ctx, provider.Authorize, fusion.Hooks{})
defer acceptor.Close()
```

Use the provider as an HTTPS handler on a dedicated TLS 1.3 endpoint. Set finite server timeouts, header limits and request rate limits. Route authenticated native connections to the acceptor with the node's independently configured certificate and transport settings. The HTTPS server and the native listener serve different protocols. Terminating TLS before the handler causes rejection.

## Request one ticket per dial

```go
issuer, err := selfhost.NewClient("https://issuer.example.invalid/v1/ticket", secret, roots)
if err != nil {
    return err
}
ticket, err := issuer.Ticket(ctx)
if err != nil {
    return err
}
// Pass ticket once to selector.Dial(ctx, offers, mode, ticket, demand).
```

Replace the example endpoint with the trusted issuer for the configured node. The client verifies the HTTPS hostname and certificate chain using system roots when `roots` is nil, or a clone of the specified CA pool. It uses a direct connection, disallows redirects and has a ten-second timeout. Keep control traffic on an authorized route that can reach the issuer before tunnel setup. Select native candidates and verify the node identity separately. The issuer cannot supply new candidates or override native certificate checks.

The wire request is an empty `POST /v1/ticket` with one `Authorization: Bearer <secret>` header. A 200 response carries exactly 43 ASCII bytes without a newline and sets `Cache-Control: no-store`. Denial returns 403. Capacity exhaustion returns 429. Never reuse a ticket after a failed or uncertain dial.

## Bind a downstream sing-box outbound

Use the [tag binding helper](adapter/README.md#self-hosted-tag-bindings) to connect the issuer to the native selector. Each static tag names one profile approved by the host. Only the host can pick the credential, issuer, node certificate identity, socket openers and candidate addresses. An unrecognized tag fails before any HTTPS request.

## Lifetime and limits

* A ticket can be claimed once by a complete connection group within `TicketTTL` (up to one minute). A claim at the active limit also consumes it. Unclaimed tickets expire automatically and issuance prunes expired entries.
* The lease starts at admission and ends on release, `LeaseTTL` (up to 24 hours), provider revocation or parent cancellation. All paths in a group share the lease. The acceptor calls the idempotent release callback even on partial activation. Both configured counts must be between 1 and 1,024. Native transport limits apply separately.
* Call `Revoke()` to invalidate this provider's pending tickets and cancel its active leases. Remove the old credential from persistent configuration before restarting. Provision a fresh secret and replace the provider and its bindings for rotation. Restarting loses all in-memory tickets. Separate processes have independent state.

## Local verification

```sh
go test -mod=readonly ./selfhost
go test -mod=readonly -tags fusionlab -run '^TestTicketToSelector$' ./selfhost
```

The tests use ephemeral loopback HTTPS servers and restrictive stub exits. They check authorization, expiry, single-use claims, cancellation, capacity and certificate handling. The second command also connects the issuer and the native TLS acceptor through an in-memory fixture, checks replay rejection, and verifies closure on revocation. The fixture flag is only for isolated tests. Production routing, accounting and relay policies require deployment-specific validation.
