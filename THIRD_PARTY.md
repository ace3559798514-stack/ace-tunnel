# Third-party components

The source tree includes local copies of selected files from two Pion projects for the ACE link and transport adapter. The Go modules use relative `replace` directives to build these copies. Local changes are included.

| Source | Module version referenced by the build | Notices |
|---|---|---|
| [Pion DTLS](https://github.com/pion/dtls) | `github.com/pion/dtls/v3 v3.1.14` | [License](deps/pion-dtls/LICENSE) · [License texts](deps/pion-dtls/LICENSES) |
| [Pion Transport](https://github.com/pion/transport) | `github.com/pion/transport/v5 v5.0.0` | [License](deps/pion-transport/LICENSE) · [License texts](deps/pion-transport/LICENSES) |

The [native module](native/go.mod) references external packages including WebSocket, sing and smux. The [comparison module](comparator/go.mod) imports the Hysteria 2 client and server via `github.com/apernet/hysteria/core/v2 v2.14.1`. That dependency supplies only the comparison peer. The historical local module name `acevpn.local/hy2` resolves to [native](native), which implements the ACE side.

The Go manifests and checksums identify the other module dependencies. Each dependency retains its own license and copyright notices. The [GPL-3.0-or-later grant](README.md#license) applies to original ACE source code.
