# ACE outbound for a downstream sing-box build

This separate Go module targets the sing-box v1.14.3 `adapter.Outbound` interface. An embedding application must supply an authorized client. The module has no global initializer, account flow, built-in node or default dialer. It makes no claim of upstream acceptance.

## Bind during host setup

```go
package integration

import (
    ace "github.com/ace3559798514-stack/ace-tunnel/adapter"
    "github.com/sagernet/sing-box/adapter/outbound"
)

func Bind(registry *outbound.Registry, authorized ace.Provider) error {
    return ace.Register(registry, authorized)
}
```

Call this once before parsing configurations with that registry. `Register` rejects a nil provider or an existing registration. The host must check each tag against its own authorization and transfer a dedicated `*fusionnet.Client` to the adapter. Bind the underlying node sockets using host routing policy. Keep tickets, account data, DNS permissions and node trust settings out of the outbound configuration.

The host callback receives a session context and the configured tag. Concurrent callers share the first acquisition. A rejection remains in effect until an explicit reset. Canceling one dial abandons its pending stream and closes a late result. A successful connection outlives its dial context. The provider must honor cancellation, including when all waiters abandon acquisition. `Reset` and the sing-box network update hook retire the session. The next flow needs a fresh authorized client. `Close`, host cancellation and sing-box scope cleanup permanently retire the outbound.

## Flow behavior

* Public IPv4 uses baseline operations 1 and 2 by default. IPv6 and ASCII DNS names select 3 and 4. The node must opt into the relevant families and supply its own resolver. Use plain `tcp` or `udp` for names because the wire has no family hint for a DNS lookup.
* An empty or IPv4 packet hint opens a baseline association. Set `extended_udp` to true for a mixed association on an enabled peer. A later incompatible target on a baseline association returns `ErrExtendedUDP`. No operation is silently retried.
* `WriteTo` accepts a sing `metadata.Socksaddr` or numeric `*net.UDPAddr`. Payload sizes are 1 to 2,048 bytes. A successful write confirms stream submission only. A remote refusal can close the association. `ReadFrom` returns a numeric source and reports truncation as `io.ErrShortBuffer`. The host exit must restrict replies to authorized flows.

## Build and test

Run from the repository root with Go 1.25.5 or newer. The adapter is a separate module, so a root-level `go test ./...` skips it. Its only replacement points to the ACE source in the same checkout. Public dependencies, including sing-box v1.14.3, are pinned by the module files.

```sh
cd adapter
export GOWORK=off
go build -mod=readonly ./...
go test -mod=readonly -count=1 ./...
go vet -mod=readonly ./...
go mod verify
```

The first build may fetch public Go dependencies. With those cached, set `GOPROXY=off` for offline tests. The registry, admission, TLS, multiplexing and metering run in process. All test transports use memory pipes and test exits. No test requires external DNS, a node or a real account. A separate host module must resolve the ACE parent module itself because Go does not inherit dependency replacements.
