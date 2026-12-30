# Third-party components

Thank you to the maintainers and contributors of these projects. This inventory distinguishes code in the source tree, libraries imported by the transport, and software used by the integration and benchmark tools.

## Hysteria 2 and ACE pacing

We thank Toby and the [Hysteria 2 (HY2) contributors](https://github.com/HyNetworks/hysteria) for their congestion-control work and for the Go implementation used in our comparisons.

* **Pacing lineage.** We developed three controls in a modified HY2 research build called v43s. We ported them into [`transport/hy2_model.go`](transport/hy2_model.go). `v43Peak` responds to queue pressure and loss, `v43Burst` adjusts the permitted burst duration, and `v43Shape` pairs a bandwidth probe with a lower sending rate. The fallback gain cycle follows the BBR probe cycle used in [HY2's BBR sender](https://github.com/HyNetworks/hysteria/blob/9e099131c474a699d2c310bab676d0d717c497f0/core/internal/congestion/bbr/bbr_sender.go#L45-L51). [ACE's feedback loop](transport/fusion.go) applies these controls to ACE delivery and acknowledgment measurements. It does not start an inner HY2 or QUIC connection.
* **Direct use of upstream code.** The [Windows comparator](comparator/main.go) imports the stock Hysteria client and server from [`github.com/apernet/hysteria/core/v2 v2.14.1`](comparator/go.mod). It creates the reference endpoints with `client.NewClient` and `server.NewServer`. Its QUIC dependency comes through the comparator's module graph. Neither the [ACE core](go.mod) nor the [outbound adapter](adapter/go.mod) imports Hysteria. See the [HY2 core MIT notice](notices/hysteria-core-v2.14.1.txt) (Copyright 2023 Toby) and [benchmark scope](benchmarks/README.md).

## Runtime and integration credits

| Upstream project | Where ACE uses it | Source or notice |
|---|---|---|
| [Pion Logging](https://github.com/pion/logging) v0.2.4 | Logging interfaces for the embedded Pion implementation | [DTLS configuration](deps/pion-dtls/config.go) · [Notice](notices/pion-logging-v0.2.4.txt) |
| [smux by xtaci](https://github.com/xtaci/smux), through [SagerNet's fork](https://github.com/SagerNet/smux) v1.5.50-sing-box-mod.1 | Multiplexing logical streams on a connection | [Flow layer](native/fusionnet/flow.go) · [Notice](notices/smux-v1.5.50-sing-box-mod.1.txt) |
| [Coder WebSocket](https://github.com/coder/websocket) v1.8.14 | Optional WebSocket transport | [WebSocket gateway](native/fusionnet/gateway.go) · [Notice](notices/coder-websocket-v1.8.14.txt) |
| [anet](https://github.com/wlynxg/anet) v0.0.5 | Network interface enumeration in Pion Transport | [Network interface code](deps/pion-transport/stdnet/net.go) · [Notice](notices/anet-v0.0.5.txt) |
| [Go](https://go.dev/) and [Go network packages](https://pkg.go.dev/golang.org/x/net) | Standard library including TCP/TLS, and the `x/crypto`, `x/net`, `x/sys` and `x/time` packages | [TCP transport](native/fusionnet/tcp.go) · [Module versions](go.mod) |
| [SagerNet sing](https://github.com/SagerNet/sing) and [sing-box](https://github.com/SagerNet/sing-box) v1.14.3 | The separate downstream adapter uses sing networking types and the sing-box outbound API. The core also has an indirect dependency on sing through smux. | [Adapter code](adapter/outbound.go) · [Version pins](adapter/go.mod) |

The notices linked above reproduce the corresponding modules' license files. The embedded Pion source and its file-level notices are detailed below. The module manifests and checksums list additional transitive dependencies.

ACE includes selected source files from two Pion projects. The [root module](go.mod) builds these packages under `github.com/ace3559798514-stack/ace-tunnel/deps/`. Their imports use repository-local paths, so consuming the core does not require a global replacement of either upstream Pion module.

## Embedded source and notices

| Source | Upstream reference | Files in this tree | Notices |
|---|---|---:|---|
| [Pion DTLS](https://github.com/pion/dtls/tree/v3.1.14) | `github.com/pion/dtls/v3 v3.1.14` | 136 | [License](deps/pion-dtls/LICENSE) · [License texts](deps/pion-dtls/LICENSES) |
| [Pion Transport](https://github.com/pion/transport/tree/v5.0.0) | `github.com/pion/transport/v5 v5.0.0` | 51 | [License](deps/pion-transport/LICENSE) · [License texts](deps/pion-transport/LICENSES) |

Both projects retain their file-level copyright and license notices. The top-level licenses in both embedded directories are MIT. The accompanying license directories also contain the applicable CC0 or BSD text.

### Comparison baseline

An offline comparison used the cached upstream Go module archives and verified their module content hashes against the recorded Go checksums. It compared the embedded sources at ACE revision `f93d96efed7ed5f0069f0db81e5c620d99daef72` after normalizing CRLF to LF. The counts below describe that revision **before** consolidation into the root module.

| Reference | Upstream files | Embedded then | Identical | Modified | Added locally | Omitted upstream files |
|---|---:|---:|---:|---:|---:|---:|
| DTLS v3.1.14 | 474 | 138 | 129 | 7 | 2 | 338 |
| Transport v5.0.0 | 115 | 53 | 50 | 1 | 2 | 64 |

The current tree removes each embedded module's `go.mod` and `go.sum` and rewrites internal import paths. The historical identical-file counts therefore apply only to the comparison baseline. The upstream module hashes identify the original archives.

```text
github.com/pion/dtls/v3 v3.1.14 h1:GYLEMc4IKGL29lWRJux6zUf0XwwPxlsZ7RUlGk8DLsI=
github.com/pion/transport/v5 v5.0.0 h1:XWdfCnG6oLaTp07Sr4lbyWVs+MXuaD3eggUsSn6LK90=
```

### Local changes

* DTLS adds [bounded application writes](deps/pion-dtls/ace_application_batch.go) and [reusable receive buffers](deps/pion-dtls/ace_application_read.go). [Configuration](deps/pion-dtls/config.go) and [connection handling](deps/pion-dtls/conn.go) expose and use the batch read path and a configurable encrypted-record limit per epoch.
* The [ECDHE-ECDSA AES-128-GCM-SHA256 implementation](deps/pion-dtls/internal/ciphersuite/tls_ecdhe_ecdsa_with_aes_128_gcm_sha256.go), [GCM wrapper](deps/pion-dtls/pkg/crypto/ciphersuite/gcm.go) and [AEAD helper](deps/pion-dtls/pkg/crypto/ciphersuite/ciphersuite.go) include a path for writing output into a supplied buffer. [Record headers](deps/pion-dtls/pkg/protocol/recordlayer/header.go) and [datagram unpacking](deps/pion-dtls/pkg/protocol/recordlayer/recordlayer.go) support reusable storage.
* Transport adds [context-aware packet batches](deps/pion-transport/netctx/ace_packet_batch.go) and a [reader bound to a context](deps/pion-transport/netctx/bound_reader.go). The [packet connection](deps/pion-transport/netctx/packetconn.go) uses cancellation callbacks and synchronizes deadline restoration with each read or write.

The [native DTLS configuration](native/fusionnet/paths.go) selects certificate-based ECDHE suites with ECDSA or RSA authentication and AES-128-GCM-SHA256. TCP uses Go's `crypto/tls`. The comparison documents file provenance and implementation changes. Its scope excludes security auditing, cryptographic equivalence and compatibility testing with an unmodified Pion checkout.

## Go versions and dependency pins

The core and the downstream adapter declare Go 1.25.5. The reference comparator uses Go 1.26.0 to match the [Hysteria core release](https://github.com/HyNetworks/hysteria/tree/9e099131c474a699d2c310bab676d0d717c497f0/core). It never enters the core or adapter build.

The adapter targets the tagged sing-box v1.14.3 release. Its `github.com/sagernet/sing` pseudo-version and the `smux` fork tag match the [upstream module manifest](https://github.com/SagerNet/sing-box/blob/v1.14.3/go.mod). The comparator retains Hysteria's exact `github.com/apernet/quic-go` pseudo-version. These dependency pins keep the builds aligned with the released integrations. No build fetches a moving branch.

## Other Go dependencies

* The [core manifest](go.mod) and [checksums](go.sum) cover external dependencies including WebSocket, smux, Pion logging and Go extension packages.
* The independent [adapter manifest](adapter/go.mod) and [checksums](adapter/go.sum) describe the downstream sing-box integration example. See its [build instructions](adapter/README.md) for the target version and source requirements.
* The [Windows comparator](comparator/go.mod) uses `github.com/apernet/hysteria/core/v2 v2.14.1` as the reference peer. [Comparator checksums](comparator/go.sum) are separate. The core has no Hysteria dependency.

Each nested module uses its own local replacement for the ACE parent during development. A consuming application must resolve the parent module in its own build. Each dependency retains its own license and copyright notices. The [GPL-3.0-or-later grant](README.md#license) applies to original ACE code.
