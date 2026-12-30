# ACE Tunnel

A Go transport for networks where a successful handshake can still lead to a stalled download. ACE checks the return path during setup, can select UDP or TCP over IPv4 or IPv6, and assigns new flows to independent connections on one node. Established flows stay on their original connection.

[Design notes](PROTOCOL.md) · [Client and server API](native/fusionnet) · [Benchmark method](benchmarks/README.md) · [Trial data](benchmarks/windows-single.csv)

## Single-stream result against stock Hysteria 2

On Windows IPv6 loopback, ACE delivered **10.10% more throughput** and used **10.16% less server CPU time per GiB** in an unpaced, single-connection transfer.

| Metric | Stock Hysteria 2 core v2.14.1 | ACE |
|---|---:|---:|
| Payload throughput | 330.10 Mbps | **363.44 Mbps** |
| Server CPU seconds per GiB | 24.0000 | **21.5625** |
| Server CPU use, one core equivalent | 92.23% | **91.23%** |

Each side completed two 128 MiB transfers on the same PC. This selected workload measures local transport overhead. Results vary with concurrency and pacing. These figures do not predict internet throughput, whole-machine load or battery life.

**Check the numbers** with `python benchmarks/recalculate.py`. The [Windows harness](comparator/main.go) runs both implementations locally without an account or a live node.

## Where to start

| Component | What to inspect |
|---|---|
| [Path selection](native/fusionnet/automatic.go) | Candidate validation, return-path checks and connection setup |
| [Flow assignment](native/fusionnet/group.go) | How new flows are placed and connection slots are released |
| [Forwarding](native/fusionnet/flow.go) | TCP streams, UDP associations, DNS and the exit interface |
| [Link layer](loopback/fusion) | Scheduling and delivery across the selected connections |
| [Transport](transport) | Pacing, acknowledgments, loss recovery and receive buffers |

The adaptive profile is `ace-fusion-v106`. The host application supplies authorized routes, socket openers and a short-lived ticket. The server supplies certificate handling, authorization and an exit policy. Node names use inert examples. Relay destinations currently require public IPv4 addresses even when the path to the node uses IPv6.

## Run the tests

Use Go 1.26.0. The root, link layer and native API have separate modules with local replacements. From the repository root in a POSIX shell:

```sh
export GOWORK=off
tags=compactpayload,nativecover,splitflows,adaptivepaths
go test -mod=readonly -tags "$tags" ./transport
(cd loopback && go test -mod=readonly -tags "$tags" ./fusion)
(cd native && go test -mod=readonly -tags "$tags" ./fusionnet)
```

[PowerShell instructions](benchmarks/README.md#run-on-windows) include the optional comparator. The first build may download pinned dependencies. Keep the test-only `fusionlab` tag out of application builds.

## Project status

This is an independent transport implementation for review. The repository does not include an account service, production profiles or a client installer. Official sing-box clients would need an integration in the core.

## License

The original ACE source code in this repository is licensed under the [GNU General Public License](LICENSE), version 3 or, at your option, any later version (`GPL-3.0-or-later`). It is provided without warranty.

[Third-party components](THIRD_PARTY.md) retain their own licenses and copyright notices.
