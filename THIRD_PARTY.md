# Third-party components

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

The core and the downstream adapter declare Go 1.25.5. The reference comparator uses Go 1.26.0 to match the [Hysteria core release](https://github.com/apernet/hysteria/tree/core/v2.14.1/core). It never enters the core or adapter build.

The adapter targets the tagged sing-box v1.14.3 release. Its `github.com/sagernet/sing` pseudo-version and the `smux` fork tag match the [upstream module manifest](https://github.com/SagerNet/sing-box/blob/v1.14.3/go.mod). The comparator retains Hysteria's exact `github.com/apernet/quic-go` pseudo-version. These dependency pins keep the builds aligned with the released integrations. No build fetches a moving branch.

## Other Go dependencies

* The [core manifest](go.mod) and [checksums](go.sum) cover external dependencies including WebSocket, smux, Pion logging and Go extension packages.
* The independent [adapter manifest](adapter/go.mod) and [checksums](adapter/go.sum) describe the downstream sing-box integration example. See its [build instructions](adapter/README.md) for the target version and source requirements.
* The [Windows comparator](comparator/go.mod) uses `github.com/apernet/hysteria/core/v2 v2.14.1` as the reference peer. [Comparator checksums](comparator/go.sum) are separate. The core has no Hysteria dependency.

Each nested module uses its own local replacement for the ACE parent during development. A consuming application must resolve the parent module in its own build. Each dependency retains its own license and copyright notices. The [GPL-3.0-or-later grant](README.md#license) applies to original ACE code.
