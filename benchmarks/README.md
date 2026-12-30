# Windows single-stream benchmark

The question for this test was how much server CPU time each transport needed to deliver the same number of bytes over one unpaced connection. The reference is the stock [Hysteria 2 Go core](https://github.com/apernet/hysteria) pinned to v2.14.1 in [go.mod](../comparator/go.mod).

## Test host and Singapore VPS

| Environment | Hardware and OS | Role |
|---|---|---|
| Benchmark PC | Windows 11, 4 physical cores, 8 logical processors | Ran the client and server as separate processes over IPv6 loopback |
| Singapore VPS | Debian x86-64 on KVM, 1 vCPU, 512 MiB RAM | Separate ACE deployment, outside the benchmark |

On 30 December 2026 the VPS reported an Intel Xeon E-2236 at 3.40 GHz. This guest-visible model does not establish dedicated access to a physical core. Linux reported 512 MiB of online memory through `lsmem` and about 457 MiB of usable RAM through `MemTotal`.

The percentages use one logical processor as the denominator. For ACE, 5.390625 server CPU seconds divided by 5.908827 elapsed seconds gives **91.23% of one logical CPU**. Only the local server process contributed to that counter. The test measured neither total PC load nor VPS utilization.

## Trial data

On 30 December 2026, each protocol used one connection, one stream and the same synthetic memory source. The order reversed halfway through to reduce ordering effects.

| Order | Transport | MiB | Elapsed seconds | Server CPU seconds |
|---:|---|---:|---:|---:|
| 1 | Stock HY2 | 128 | 3.054433 | 2.890625 |
| 2 | ACE | 128 | 2.665537 | 2.500000 |
| 3 | ACE | 128 | 3.243290 | 2.890625 |
| 4 | Stock HY2 | 128 | 3.451197 | 3.109375 |

ACE delivered 256 MiB in **5.908827 seconds** using **5.390625 CPU seconds** on the server side. The stock core delivered the same payload in 6.505630 seconds using 6.000000 CPU seconds. The difference was 0.609375 server CPU seconds per 256 MiB, equivalent to 2.4375 CPU seconds per GiB.

Both processes set `GOMAXPROCS=1`. The client opened the connection before starting the transfer timer and verified every received block. The server ran in a separate process. Its counter measures kernel plus user time via Windows `GetProcessTimes` and includes the memory source. The numeric destination in the harness is a label for that source. The test does not dial a remote endpoint.

This is one selected case. The CSV retains all four timed transfers in this case. A short smoke test, paced transfers and multi-connection runs are separate experiments. The single-stream advantage did not hold across every setup. The desktop was in normal use. Two runs per transport do not establish statistical significance.

## Recalculate without a network

From the repository root, run `python benchmarks/recalculate.py` with Python 3.8 or later. It reads the [trial CSV](windows-single.csv) using the standard library.

- Pool all bytes and elapsed seconds for each transport before calculating throughput in decimal Mbps.
- Divide total server CPU seconds by total payload in GiB for CPU cost. One GiB is 1,073,741,824 bytes.
- Divide server CPU seconds by elapsed seconds and multiply by 100 for average usage as a fraction of one CPU core. This is a different metric from CPU cost per GiB.
- Calculate change as 100 × (ACE ÷ stock HY2 − 1) before rounding.

## Run on Windows

Use PowerShell with Go 1.26.0 and IPv6 loopback available. From the repository root:

```powershell
$env:GOWORK = "off"
$tags = "compactpayload,nativecover,splitflows,adaptivepaths"
go test -mod=readonly -tags $tags ./transport
Push-Location loopback
go test -mod=readonly -tags $tags ./fusion
Pop-Location
Push-Location native
go test -mod=readonly -tags $tags ./fusionnet
Pop-Location
```

To run the same unpaced workload, use the following in the same shell. It starts a local server process with temporary credentials. The `fusionlab` build flag exposes test-only trust hooks.

```powershell
$env:ACE_LOOPBACK_UNPACED = "1"
$env:ACE_LOOPBACK_DUAL = "0"
$env:ACE_LOOPBACK_REVERSE = "0"
Push-Location comparator
go run -mod=readonly -tags "$tags,fusionlab" .
Pop-Location
```

The harness also supports two connections with four streams by setting `ACE_LOOPBACK_DUAL=1` while leaving `ACE_LOOPBACK_UNPACED=1`. Set `ACE_LOOPBACK_REVERSE=1` to swap the order of the two protocols. Report each configuration separately.
