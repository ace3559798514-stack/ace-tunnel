# Public Internet UDP echo measurements

In one sampling round, the client received **175 of 200** matching replies from Singapore and **26 of 200** from Hong Kong. Both nodes recorded all 200 requests and each host captured 200 outgoing replies. The client observed a large difference in how often those replies returned within the collection window.

| Destination region | Requests sent | Seen at node | Outgoing replies captured | Matched at client | Unmatched at client | Longest run of misses |
|---|---:|---:|---:|---:|---:|---:|
| Singapore | 200 | 200 | 200 | 175 (87.5%) | 25 (12.5%) | 2 |
| Hong Kong | 200 | 200 | 200 | 26 (13.0%) | 174 (87.0%) | 24 |

These are direct UDP echo counts. They cannot measure ACE or Hysteria throughput, establish an exact one-way loss rate, or identify where a reply disappeared. The [Windows transport comparison](README.md) ran separately over loopback.

## Results by UDP payload size

Each row covers 40 requests per region. RTT is the round-trip time of matched replies only. The medians and maxima are in milliseconds.

| Payload bytes | Singapore echoes | Singapore RTT median / max | Hong Kong echoes | Hong Kong RTT median / max |
|---:|---:|---:|---:|---:|
| 96 | 35/40 | 78 / 188 | 5/40 | 32 / 47 |
| 1,100 | 33/40 | 78 / 203 | 5/40 | 46 / 47 |
| 1,280 | 32/40 | 78 / 234 | 7/40 | 31 / 47 |
| 1,344 | 35/40 | 78 / 235 | 6/40 | 32 / 47 |
| 1,413 | 40/40 | 78 / 172 | 3/40 | 32 / 47 |

The lower Hong Kong RTTs describe a small subset of requests. For example, the 1,413-byte median comes from just three replies. This sample cannot establish a preferred packet size or a lasting ranking of the two paths.

## Method and interpretation

1. The same client sampled the two destinations in succession over IPv6. Each run cycled through five UDP payload sizes 40 times. The byte counts exclude UDP and IPv6 headers.
2. Each datagram carried a marker, a sequence number and random padding. The node checked the marker, sequence and expected length, then echoed the first valid copy of each request. An outbound capture recorded the reply count for the run. Both captures reported zero capture drops.
3. The client checked the full returned payload and counted at most one match per sequence number. It collected replies throughout the run and for another 900 ms after the final probe's normal receive interval. A reply that arrived after collection ended counts as a miss.
4. The unmatched fraction equals `(requests sent − matched echoes) / requests sent`. The longest run counts consecutive unmatched sequence numbers across the interleaved sizes. The [per-size CSV](path-loss.csv) supports recalculating the match fractions. It contains aggregate counts and RTT summaries, so it cannot reconstruct the sequence or a pooled RTT distribution.

An outgoing capture shows what reached the host's capture point. Later drops, scheduling delays and receiver-side effects can all affect the client count. A single short round cannot separate those causes.
