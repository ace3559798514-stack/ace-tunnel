# ACE Tunnel by AceXia

ACE Tunnel is a Go transport for TCP streams and UDP datagrams on lossy networks. A node can complete a handshake and still struggle to return application data. ACE checks the return path before sending a one-use ticket, then distributes new flows across up to three verified connections on the same node. Each established flow stays on its original connection.

Visit the [ACE Tunnel website](https://vpn.acexia.xyz/) for interactive route selection examples and benchmark charts in English and Simplified Chinese.

**[Core v0.106.1](CHANGELOG.md#v01061)** improves recovery after an increase in UDP latency and gives short requests more opportunities to send during large uploads. The wire profile remains v106. Update both endpoints to get recovery in both directions.

[Configure a node](ENDPOINTS.md) · [Issue tickets](SELFHOST.md) · [Protocol overview](PROTOCOL.md) · [Public network loss measurements](benchmarks/path-loss.md) · [Windows benchmark](benchmarks/README.md)

## How ACE connects

1. The host supplies approved node addresses and socket openers. The selector can try UDP or TCP over IPv4 or IPv6. An optional HTTPS website can carry the inner TLS stream over a WebSocket.
2. The client verifies the peer and checks that challenges return. UDP checks two packet sizes. When the transport supplies return-loss measurements, ACE can prefer a healthier candidate even if the first one answered.
3. The server authorizes the selected group once. Its connections share one lease, a flow limit and the host's accounting policy. New streams can avoid a connection that is slow to open another stream. ACE keeps existing streams in place.

The library provides the client and server transport. The embedding application owns the listeners, routing, certificate provisioning, access rules and quota enforcement. The examples contain no production accounts or node profiles.

## Choose an integration

| Goal | Start here |
|---|---|
| Use the transport in Go | [Configure a node](ENDPOINTS.md). Call `fusionnet.NewSelector` on the client and `fusionnet.NewAcceptorForEndpoint` on the server. |
| Run a small private issuer | [Self-hosted admission](SELFHOST.md). Share one in-memory provider between the HTTPS ticket handler and the acceptor for one principal on one node. |
| Relay IPv4, IPv6 or DNS destinations | [Flow framing and destination policy](PROTOCOL.md#flows-and-destinations). Baseline flows use public IPv4. Extended operations require the server's explicit policy. |
| Integrate a downstream sing-box build | Register the [independent outbound adapter](adapter/README.md) with your own provider or a [static tag binding](adapter/README.md#self-hosted-tag-bindings). The adapter targets sing-box v1.14.3. Official client builds do not include it. |

Import the native API as `github.com/ace3559798514-stack/ace-tunnel/native/fusionnet`. The [selector](native/fusionnet/automatic.go) chooses the connection group. [Flow assignment](native/fusionnet/group.go) places new streams, and [forwarding](native/fusionnet/flow.go) invokes the service's exit callbacks. The [link layer](loopback/fusion) and [transport](transport) implement delivery, pacing, acknowledgments and loss recovery for the datagram path.

## Build the core

The [root module](go.mod) declares Go 1.25.5. It includes the native API, link layer, transport, self-hosted issuer and the local Pion packages. The default build selects `ace-fusion-v106` without profile tags.

From the repository root in a POSIX shell, run

```sh
export GOWORK=off
go build -mod=readonly ./native/fusionnet ./selfhost
go test -mod=readonly -count=1 -timeout=4m ./...
```

A first build may download dependencies. The [adapter](adapter/README.md) uses the same Go 1.25.5 minimum as the core. The isolated [Windows comparator](benchmarks/README.md#run-on-windows) needs Go 1.26.0 because the reference Hysteria module requires it. The root commands exclude these two nested modules. Reserve the `fusionlab` build tag for isolated tests and the comparator.

## Measurements

### Public network paths

In one [public Internet UDP echo sample](benchmarks/path-loss.md), the client matched **175 of 200** replies from Singapore and **26 of 200** from Hong Kong within the collection window. Each node saw all 200 requests and captured 200 outgoing replies. The sample shows how often replies reached the client in time. It cannot locate the missing replies or predict tunnel throughput.

### Windows single-stream comparison

The [historical v106 comparison](benchmarks/README.md#which-code-produced-the-comparison) used a Windows 11 PC with 4 physical cores and 8 logical processors. Separate client and server processes ran over IPv6 loopback with `GOMAXPROCS=1` each. Each transport completed two unpaced 128 MiB transfers using one connection, one stream and an in-memory source. The transfer timer started after connection setup.

> **Selected local comparison · Two runs per protocol**
> Both peers ran on the same Windows PC. These results do not establish a general performance advantage across networks, machines or workloads.

| Pooled result | Stock Hysteria 2 core v2.14.1 | ACE |
|---|---:|---:|
| Payload throughput | 330.10 Mbps | 363.44 Mbps |
| Server CPU seconds per GiB | 24.0000 | 21.5625 |
| Server CPU usage as a share of one logical processor | 92.23% | 91.23% |

In these four transfers, ACE delivered **10.10% more throughput** and used **10.16% less server CPU time per GiB**. The results varied across workloads. The table covers two runs per transport from the earlier multi-module snapshot. Measuring the current checkout requires a fresh run.

The separate Singapore deployment used a Debian x86-64 KVM VPS with **1 vCPU and 512 MiB of RAM**. All four transfers stayed on the Windows PC. The 91.23% figure describes the local ACE server process alone.

Recalculate the table with `python benchmarks/recalculate.py` using the [four trial records](benchmarks/windows-single.csv). See the [hardware and CPU accounting](benchmarks/README.md#test-host-and-singapore-vps) and [Windows harness](comparator/main.go) for the method.

## Acknowledgments

Thank you to the maintainers and contributors of the projects behind ACE Tunnel.

* **[Hysteria 2 (HY2)](https://github.com/HyNetworks/hysteria)** provided the starting point for our pacing experiments. We ported three controls developed for our modified HY2 build into [ACE's sender](transport/hy2_model.go). Only the [Windows benchmark](comparator/main.go) imports the stock HY2 client and server (core v2.14.1). The ACE core and outbound adapter run without HY2.
* **[Pion DTLS](https://github.com/pion/dtls) and [Pion Transport](https://github.com/pion/transport)** supply the source we adapted for the UDP path. **[Pion Logging](https://github.com/pion/logging)** provides the logging interfaces.
* **[smux](https://github.com/xtaci/smux)**, through [SagerNet's fork](https://github.com/SagerNet/smux), multiplexes streams. **[Coder WebSocket](https://github.com/coder/websocket)** carries the optional WebSocket path. The separate [outbound adapter](adapter/README.md) uses **[sing](https://github.com/SagerNet/sing)** and **[sing-box](https://github.com/SagerNet/sing-box)**.

We also thank the **[Go](https://go.dev/)** community and the maintainers of the supporting libraries. [Code origins, versions, changes and license notices](THIRD_PARTY.md) describe each use in more detail.

## Project identity

ACE Tunnel by AceXia is an independent open-source project. Hysteria, sing-box and GitHub are not affiliated with this project and do not endorse it. Third-party names and logos belong to their respective owners.

## License

The original ACE source code is distributed under the [GNU General Public License](LICENSE), version 3 or, at your option, any later version (`GPL-3.0-or-later`), without warranty. [Third-party components and local changes](THIRD_PARTY.md) retain their own licenses and notices.
