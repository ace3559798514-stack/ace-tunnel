# ACE transport profile v106

This overview follows the [native Go implementation](native/fusionnet). It covers session selection, admission and application framing. A complete interoperable implementation also needs the link, recovery and multiplexing behavior in the source.

## Endpoint and trust

The default build selects the adaptive v106 profile. Both peers must agree on the profile. Application release numbers, the link's wire version and the stream multiplexer version are independent.

| Path to the node | Handshake | Application protocol |
|---|---|---|
| Direct UDP over IPv4 or IPv6 | Certificate-authenticated DTLS | `ace-fusion-v106` |
| Direct TCP over IPv4 or IPv6 | TLS 1.3 | `ace-fusion-v106-tcp` |
| Website over IPv4 | HTTPS and a binary WebSocket carrying an inner TLS 1.3 connection | HTTP/1.1 upgrade outside, `ace-fusion-v106-tcp` inside |

The [endpoint configuration](ENDPOINTS.md) binds the selector to a node DNS name, a base port and a trust pool. The host supplies eligible IP addresses and socket openers. TCP uses the base port. UDP slot `i` uses the base port plus `i`, where `i` is 0, 1 or 2. Node address family and relay destination family are separate choices.

Website ingress takes the `tcp4` candidate slot. Its host, path, port and trust roots are configured independently of the inner node. The client verifies both certificates, refuses redirects and sends the admission ticket only inside the inner session. A second approved website address may be tried during setup. The selected group stays on one address.

## Selection and admission

The [selector](native/fusionnet/automatic.go) accepts at most one candidate for each of `udp4`, `udp6`, `tcp4` and `tcp6`. Automatic mode considers them in that order. A forced mode limits selection to the requested candidate.

1. Verify the peer identity and negotiated application protocol. Send a random 64-byte challenge over each candidate connection. A UDP candidate must also return a 1,152-byte challenge. Losing probes receive no admission ticket.
2. Select a group on one node and transport. When the optional [return-repair layer](native/fusionnet/return_repair.go) supplies a loss estimate, the [UDP selector](native/fusionnet/udp_selection.go) removes impaired slots if healthier slots exist. If all usable slots report at least 60% loss, automatic selection can hold that group in reserve while checking other eligible candidates. An unavailable loss estimate leaves normal preference in effect.
3. Join the chosen slots with a common group identifier, membership mask and one-use ticket. The acceptor checks the complete set before invoking `Authorize`. A certificate rejection or explicit website refusal terminates selection. Once admission begins, failure ends the attempt. Obtain a new ticket for another dial.
4. The authorizer returns a lease context, a `fusionnet.Exit` and a release callback. The server confirms the slots only after authorization. The client exposes a joined group after every selected slot confirms. Expiry, cancellation or session shutdown ends its lifetime.

The join request in [paths.go](native/fusionnet/paths.go) and [tcp.go](native/fusionnet/tcp.go) is 61 bytes. The first byte is `0xa0` ORed with a nonempty three-bit slot mask. A one-byte slot index follows, then a 16-byte group identifier and a 43-byte ASCII ticket. Each confirmation is `0xac` followed by the slot index. Surviving UDP slots retain their physical indices. A repeated UDP join during startup can receive another confirmation for the same authorized group.

The [self-hosted provider](SELFHOST.md) is one implementation of the authorization contract. One in-process provider serves a single principal on one node. The HTTPS ticket endpoint issues a short-lived ticket. A successful claim starts a bounded lease. Revoking the provider cancels active leases and invalidates pending tickets. The host supplies credential storage and rotation, its exit policy and persistent accounting. The native ticket exchange never carries the long-lived issuer credential.

## Multiplexing and lifetime

Each selected connection has its own stream multiplexer. On UDP the [link layer](loopback/fusion) and [transport](transport) implement ordered delivery and recovery. TCP supplies an ordered byte stream directly. The server shares a limit of 160 active flows across the group. The same lease and accounting callbacks apply to all slots.

[Flow assignment](native/fusionnet/group.go) tracks active flows and delays in opening new streams. It can steer new work away from a slow slot. Existing flows stay on their original slot. There is no cross-node migration or automatic replay of an interrupted stream. `Selector.Reset` clears selection hints and cancels a pending selection. Close the returned `Client` to retire an established session.

## Flows and destinations

Each multiplexed flow opens with one operation byte and the fields below. Multi-byte integers use network byte order. The node replies with the single byte `0x01` on success. Unsupported or refused openings close the stream. TCP then carries a byte stream in both directions.

| Operation | Go client call | Opening fields after the operation | Datagram address format |
|---|---|---|---|
| 1 | `Client.TCP` | IPv4 address (4 bytes), port (2 bytes) | — |
| 2 | `Client.Packets` | Six zero bytes | IPv4 address (4 bytes), port (2 bytes) |
| 3 | `Client.TCPExtended` | One extended destination | — |
| 4 | `Client.PacketsExtended` | Six zero bytes | One extended destination |

Each datagram contains its address, a two-byte payload length and 1–2,048 payload bytes. Replies carry numeric source addresses. A successful local write establishes only that the frame was submitted. A rejected destination or failed resolution at the server can close the association.

An [extended destination](native/fusionnet/destination.go) contains a one-byte type, a one-byte host length, that many host bytes and a two-byte nonzero port. Type 1 contains four IPv4 bytes, type 3 a canonical lowercase ASCII DNS name of up to 253 bytes, and type 4 sixteen IPv6 bytes. Use IDNA A-labels for internationalized names. Operations 3 and 4 use the same v106 handshake. There is no automatic retry with operations 1 or 2.

### Exit policy

* Operations 1 and 2 use the baseline public IPv4 checks in [flow.go](native/fusionnet/flow.go). A nil `Exit.Destinations` refuses operations 3 and 4.
* A non-nil `DestinationPolicy` enables the extended operations for permitted IPv4 destinations. Set `IPv6` to allow the supported public IPv6 ranges. Configure `Resolver` separately to permit DNS destinations.
* The node queries the absolute DNS name, validates every returned address under the policy and passes the first approved numeric address to the exit. Any disallowed answer rejects the lookup. UDP pins up to 64 distinct names per association and rejects additional uncached names.
* The host must enforce destination rules for TCP and each UDP datagram, match replies to authorized flows and enforce byte limits with `Exit.Pay`. The library provides no default relay dialer.

## Downstream integration

The separate [adapter module](adapter/README.md) demonstrates an outbound for a downstream sing-box host. It binds a host-supplied provider to the host's registry. The provider authorizes the configured tag and returns a dedicated ACE client. The host owns routing and credentials. Adapter reset retires the current session and requires fresh acquisition on the next use. This example is maintained independently of the official sing-box distribution.
