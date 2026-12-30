# ACE transport scope for a sing-box proposal

This is an implementation overview of the adaptive profile. It is not a complete interoperable specification.

## Ownership and version

The application supplies eligible, authenticated node routes and a short-lived ticket. It controls enrollment, renewal, quota, pause and revocation. The wire profile is `ace-fusion-v106`. Application and experiment version numbers are independent of the profile. The development snapshot uses non-routable example names. There is no connection to an ACE service in this package.

## Setup and lifetime

The selector considers only eligible address families and transports. Automatic preference is UDP over IPv4, UDP over IPv6, TCP over IPv4, then TCP over IPv6. Forced selections filter the candidates. UDP uses DTLS and TCP uses TLS. A supported deployment can also carry an inner TLS connection over a WebSocket. Certificate validation and terminal authorization failures must remain authoritative. The selector can use measured return loss in addition to successful probes before admission.

A session can join a subset of up to three physical slots on one node. The server validates the group and claims a ticket once. The authorization callback returns a lifetime, an exit and a release callback. Accepted flows share the lease. Cancellation tears down the group. Alternate paths are not an independent account, quota or authorization. The implementation keeps existing flows on their assigned connection. Cross-node migration and transparent replay of an active stream are outside this contract.

## Flow framing and upstream work

The multiplexed stream starts with a one-byte operation and a six-byte IPv4 address and port field. TCP uses operation 1. Datagram associations use operation 2 with an initially empty address. An accepted opening gets byte 1. Each datagram carries its IPv4 address, port and a two-byte length in network byte order, followed by 1 to 2,048 payload bytes. The current exit rejects private and disallowed IP ranges. IPv6 transport to a node does not imply IPv6 support for relay destinations.

Potential upstream integration would use a registered Go outbound with context-aware dial, packet, deadline and shutdown semantics. Its maintenance boundary should exclude the app-specific account system. The exact policy for domain resolution, portable server credentials, error reporting, test vectors, key and certificate lifecycle, version negotiation and a self-hosted reference service remain open for upstream discussion. No official client currently ships this implementation.
