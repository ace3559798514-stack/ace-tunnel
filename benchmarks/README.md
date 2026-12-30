# Benchmark methods and results

This page compares server CPU time and payload throughput for one stream over Windows IPv6 loopback. The [public Internet UDP echo sample](path-loss.md) measures how often replies returned on two paths. The two experiments used different workloads and cannot be combined into a performance estimate.

## Which code produced the comparison?

The [four recorded trials](windows-single.csv) first appeared in [revision `676f16c`](https://github.com/ace3559798514-stack/ace-tunnel/tree/676f16c8d7d965fae57ff0b3c052afdf702b412f). That snapshot used the `ace-fusion-v106` adaptive profile and the stock [Hysteria 2 Go core](https://github.com/apernet/hysteria) pinned to `github.com/apernet/hysteria/core/v2 v2.14.1` in the [historical comparator module](https://github.com/ace3559798514-stack/ace-tunnel/blob/676f16c8d7d965fae57ff0b3c052afdf702b412f/comparator/go.mod).

Those numbers describe the original multi-module snapshot. The current checkout builds the transport, link layer and native API together. Running its [comparator](../comparator/main.go) produces a new measurement of the local checkout, even if the profile name and Hysteria version are unchanged.

## Test host and Singapore VPS

The client and server ran in separate processes on the same Windows 11 host with four physical cores and eight logical processors. Both used `GOMAXPROCS=1`. The Singapore VPS (1 vCPU, 512 MiB RAM) was outside the loopback benchmark.

The percentages use one logical processor as the denominator. For ACE, 5.390625 server CPU seconds divided by 5.908827 elapsed seconds gives **91.23% of one logical CPU**. Only the local server process contributed to that counter. The test measured neither total PC load nor VPS utilization.

## Trial data

Each trial used one connection, one stream and the same unpaced memory source. The order reversed halfway through to reduce ordering effects.

| Order | Transport | MiB | Elapsed seconds | Server CPU seconds |
|---:|---|---:|---:|---:|
| 1 | Stock HY2 | 128 | 3.054433 | 2.890625 |
| 2 | ACE | 128 | 2.665537 | 2.500000 |
| 3 | ACE | 128 | 3.243290 | 2.890625 |
| 4 | Stock HY2 | 128 | 3.451197 | 3.109375 |

> **Selected local comparison · Two runs per protocol**
> Both peers ran on the same Windows PC. These results do not establish a general performance advantage across networks, machines or workloads.

| Pooled metric | Stock Hysteria 2 | ACE | ACE change |
|---|---:|---:|---:|
| Payload throughput | 330.10 Mbps | 363.44 Mbps | +10.10% |
| Server CPU seconds per GiB | 24.0000 | 21.5625 | −10.16% |
| Server process, share of one logical CPU | 92.23% | 91.23% | −1.00 percentage point |

The client opened the connection and stream before starting the timer. The timed work included requesting the payload and verifying every 64 KiB block. The server used Windows `GetProcessTimes` to count user and kernel time, including the memory source. Each side exchanged data only over loopback.

This is one selected case. The CSV retains all four timed transfers in this case. A short smoke test, paced transfers and multi-connection runs are separate experiments. The single-stream advantage did not hold across every setup. The desktop was in normal use. Two runs per transport do not establish statistical significance.

## Recalculate without a network

From the repository root, run `python benchmarks/recalculate.py` with Python 3.8 or later. It reads the [trial CSV](windows-single.csv) using the standard library.

- Pool all bytes and elapsed seconds for each transport before calculating throughput in decimal Mbps.
- Divide total server CPU seconds by total payload in GiB for CPU cost. One GiB is 1,073,741,824 bytes.
- Divide server CPU seconds by elapsed seconds and multiply by 100 for average usage as a fraction of one CPU core. This is a different metric from CPU cost per GiB.
- Calculate change as 100 × (ACE ÷ stock HY2 − 1) before rounding.

## Run on Windows

Use PowerShell from the repository root. The main module requires Go 1.25.5 or later. The Windows comparator requires Go 1.26.0 or later and IPv6 loopback. The first build may download dependencies.

### Build the current checkout

The default profile needs no build tags. The root module includes `transport`, `loopback/fusion`, `native/fusionnet` and `selfhost`. The comparator and adapter are separate modules.

```powershell
$env:GOWORK = "off"
go build -mod=readonly ./...
go test -mod=readonly -count=1 -timeout=4m ./...
```

### Compare the current checkout

The [comparator module](../comparator/go.mod) resolves ACE to the parent directory. The `fusionlab` tag enables trust hooks for a temporary local peer. Keep it out of application builds. The following settings select the historical workload and trial order.

```powershell
$env:GOWORK = "off"
$env:ACE_LOOPBACK_UNPACED = "1"
$env:ACE_LOOPBACK_DUAL = "0"
$env:ACE_LOOPBACK_REVERSE = "0"
go -C comparator run -mod=readonly -tags fusionlab .
```

Use `go -C comparator build -mod=readonly -tags fusionlab .` for a compile-only check. To compare two connections with four streams, set `ACE_LOOPBACK_DUAL=1` and leave `ACE_LOOPBACK_UNPACED=1`. To swap the protocol order, set `ACE_LOOPBACK_REVERSE=1`. Report the revision, settings and individual trials for each run separately.

### Run the original snapshot

In a separate checkout of `676f16c`, keep the same environment variables and run the following command from that checkout's root. The older code selected its adaptive profile through build tags.

```powershell
go -C comparator run -mod=readonly -tags "compactpayload,nativecover,splitflows,adaptivepaths,fusionlab" .
```

The historical CSV contains the original observations. Repeating the workload on another system can yield different timings.
