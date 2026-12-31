# ACE Tunnel release notes

## v0.106.1

2026-12-31 · Core library · Wire profile `ace-fusion-v106`

A tunnel could stay connected while large messages stopped moving. In a controlled UDP test, the sender kept comparing a slower path with its best historical round-trip time. Its send window stayed small even after the delay had settled. A busy upload could then hold up short requests on the same path.

### What changed

- **Delay recovery.** An independent UDP path with a small send window can learn a higher baseline from repeated, stable first-transmission samples. The controller rejects rising queues, host pressure and ambiguous retry timings. Two late acknowledgments can temporarily extend the wait for a fresh sample.
- **Upload scheduling.** The client queues fewer records in advance. When a write stalls and the queue backs up, large uploads take shorter turns. Concurrent writes to one stream stay ordered.
- **New connections.** When another path is available, new streams and DNS requests can avoid a busy UDP path or a stalled underlying TCP write. Existing streams stay on their original path. The selector does not replay application data.

### Updating

Update the library on both the client and the node. Each endpoint controls its own sender. A mixed pair handled small requests in the lab, but the old sender could still miss a heartbeat during a two-way transfer. Single-path sessions have no alternate path for new streams. This release keeps the wire format, ticket handling and lease rules unchanged.

### Regression checks

Run these focused tests from the repository root with the [supported Go toolchain](README.md#build-the-core).

```sh
go test -mod=readonly -count=1 ./transport -run 'Test(SparsePathStep|PathFloorGuards|LateACKCanOnlyExtendFirstWait)$'
go test -mod=readonly -count=1 ./loopback/fusion ./native/fusionnet -run 'Test(ClientUploadQueueBound|ClientUploadPressure|AdaptiveUploadTurns|AdaptiveConcurrentWrites|BlockedWriteSteersNewOpensOnly)$'
```

An additional Windows loopback test used two IPv6 UDP paths, a local HTTPS server and synthetic data. Each direction started with 35 ms of added delay per path. The table compares one run of [the previous revision](https://github.com/ace3559798514-stack/ace-tunnel/commit/17fbcd9aafcaba88ede08b61582947ac8d0bae7e) with one run of v0.106.1 under the same settings.

| Scenario | Previous revision | v0.106.1 |
| --- | --- | --- |
| Add 20 ms upstream, upload 1,714,513 bytes per path and send six small HTTPS requests | Upload timed out at about 25 s. No small request completed. | Upload completed in 3.02 s. All six requests completed. |
| Add 20 ms upstream and 15 ms downstream. Drop every 33rd upstream and 44th downstream packet during the impaired phase. Send repeated WebSocket messages alongside HTTPS. | The first batch timed out. Seven small HTTPS requests still succeeded. | Five batches completed in 95 s with 37 heartbeats and 26 completed HTTPS requests. |

In a separate 321-second run with v0.106.1, the added uplink and downlink delays rose again to 50 ms and 32 ms after two WebSocket batches. All 17 batches matched byte for byte, with 125 successful heartbeats and 91 completed HTTPS requests. The slowest heartbeat took 6.35 s under the 10 s test deadline.

These figures describe the separate loopback experiment. The focused tests above check component behavior. Public networks, other applications and devices can give different results.

### 中文摘要

核心库 v0.106.1 修复了模拟线路延迟升高并稳定后，UDP 发送窗口可能一直过小的问题。大块上传遇到积压时会分段让出发送机会。有其他可用通道时，新连接和 DNS 请求可以避开写入受阻的通道，原有连接保持原路。

建议客户端和节点一起更新。协议仍为 v106，票据和续期规则不变。表格是一次本机模拟对照，不能据此推断公网速度或特定应用的稳定性。
