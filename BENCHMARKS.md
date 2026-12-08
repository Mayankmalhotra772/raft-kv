# Benchmark record

Environment: Apple Silicon Mac (macOS), Python 3.14.3, grpcio 1.84.0, 3 nodes on loopback,
one process per node, `fsync` disabled, 32 concurrent clients, 5 s per workload.
Reproduce with `make test`, `make bench`, `make failover`.

## 2026-09-16 — reference run

Correctness (`make test`):

```
.venv/bin/pytest -q tests
....                                                                     [100%]
4 passed in 8.35s
```

Throughput and latency (`make bench`):

```
writes (3 nodes, 32 clients): 43436 ops in 5.00s = 8,682 ops/s
  p50 3.43 ms   p95 5.00 ms   p99 12.01 ms   max 21.05 ms

reads (3 nodes, 32 clients): 50134 ops in 5.00s = 10,021 ops/s
  p50 3.18 ms   p95 3.58 ms   p99 3.85 ms   max 9.14 ms
```

| Workload | Throughput | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Writes, quorum-committed | 8,682 ops/s | 3.43 ms | 5.00 ms | 12.01 ms | 21.05 ms |
| Linearizable reads, ReadIndex | 10,021 ops/s | 3.18 ms | 3.58 ms | 3.85 ms | 9.14 ms |

Leader failover (`make failover`), election timeout 300-600 ms:

```
leader n1; killing it
new leader n3 elected in 378 ms; first write served 688 ms after kill; read back x=2
```

Earlier run on the same machine: elected in 384 ms, first write served 591 ms.

## 2026-09-16 — scaling sweep (3 vs 5 nodes, concurrency ladder, fsync)

Write throughput, quorum-committed (ops/s):

| Clients | 3 nodes | 5 nodes |
|---|---|---|
| 1 | 1,449 | 1,283 |
| 8 | 6,811 | 5,492 |
| 32 | 8,615 | 7,043 |
| 128 | 8,759 | 6,712 |

Write latency p50 / p99 (ms):

| Clients | 3 nodes | 5 nodes |
|---|---|---|
| 1 | 0.68 / 0.85 | 0.76 / 1.00 |
| 8 | 1.11 / 4.40 | 1.37 / 3.81 |
| 32 | 3.46 / 11.23 | 4.11 / 11.21 |
| 128 | 13.84 / 28.85 | 17.00 / 47.33 |

Linearizable read throughput (ops/s): 3 nodes 1,499 / 7,811 / 9,701 / 9,633 and
5 nodes 1,343 / 6,030 / 7,463 / 7,557 at 1 / 8 / 32 / 128 clients.

Durability cost, 3 nodes at 32 clients, `--fsync` (fsync on every log append):

| Mode | Write throughput | p50 | p99 |
|---|---|---|---|
| fsync off | 8,615 ops/s | 3.46 ms | 11.23 ms |
| fsync on | 6,962 ops/s | 4.08 ms | 13.57 ms |

Failover, three consecutive runs: leader elected in 327 ms, 367 ms, 486 ms; first write served
534 ms, 571 ms, 693 ms after the kill; no committed data lost in any run.

### Reading the sweep

- A single client is latency-bound at roughly 1.4K ops/s: every write is one disk append plus a
  replication round trip, with no batching to amortize.
- Throughput saturates near 32 clients. Past that, added concurrency only inflates latency
  (128 clients raise write p50 to 13.8 ms for no extra throughput), the classic queueing knee.
- Widening the cluster from 3 to 5 nodes costs about 18% of write throughput, since a quorum is
  3 acknowledgements instead of 2 while the same machine runs more node processes.
- fsync on every append costs about 19% of write throughput here, the price of surviving an OS
  or machine crash rather than only a process crash.

<details>
<summary>Raw sweep output</summary>

```
writes (3 nodes, 1 clients): 7247 ops in 5.00s = 1,449 ops/s
  p50 0.68 ms   p95 0.73 ms   p99 0.85 ms   max 2.91 ms

reads (3 nodes, 1 clients): 7498 ops in 5.00s = 1,499 ops/s
  p50 0.66 ms   p95 0.70 ms   p99 0.78 ms   max 2.83 ms

writes (3 nodes, 8 clients): 34060 ops in 5.00s = 6,811 ops/s
  p50 1.11 ms   p95 1.52 ms   p99 4.40 ms   max 10.08 ms

reads (3 nodes, 8 clients): 39063 ops in 5.00s = 7,811 ops/s
  p50 1.03 ms   p95 1.30 ms   p99 1.52 ms   max 2.41 ms

writes (3 nodes, 32 clients): 43106 ops in 5.00s = 8,615 ops/s
  p50 3.46 ms   p95 5.13 ms   p99 11.23 ms   max 20.95 ms

reads (3 nodes, 32 clients): 48531 ops in 5.00s = 9,701 ops/s
  p50 3.25 ms   p95 3.86 ms   p99 4.27 ms   max 11.44 ms

writes (3 nodes, 128 clients): 43901 ops in 5.01s = 8,759 ops/s
  p50 13.84 ms   p95 21.81 ms   p99 28.85 ms   max 134.64 ms

reads (3 nodes, 128 clients): 48284 ops in 5.01s = 9,633 ops/s
  p50 12.97 ms   p95 14.04 ms   p99 15.30 ms   max 128.17 ms

writes (5 nodes, 1 clients): 6418 ops in 5.00s = 1,283 ops/s
  p50 0.76 ms   p95 0.85 ms   p99 1.00 ms   max 6.50 ms

reads (5 nodes, 1 clients): 6717 ops in 5.00s = 1,343 ops/s
  p50 0.73 ms   p95 0.81 ms   p99 0.93 ms   max 6.19 ms

writes (5 nodes, 8 clients): 27466 ops in 5.00s = 5,492 ops/s
  p50 1.37 ms   p95 1.95 ms   p99 3.81 ms   max 105.28 ms

reads (5 nodes, 8 clients): 30155 ops in 5.00s = 6,030 ops/s
  p50 1.29 ms   p95 1.74 ms   p99 2.09 ms   max 103.71 ms

writes (5 nodes, 32 clients): 35242 ops in 5.00s = 7,043 ops/s
  p50 4.11 ms   p95 7.77 ms   p99 11.21 ms   max 122.04 ms

reads (5 nodes, 32 clients): 37342 ops in 5.00s = 7,463 ops/s
  p50 4.00 ms   p95 6.88 ms   p99 8.20 ms   max 109.66 ms

writes (5 nodes, 128 clients): 33667 ops in 5.02s = 6,712 ops/s
  p50 17.00 ms   p95 29.03 ms   p99 47.33 ms   max 159.10 ms

reads (5 nodes, 128 clients): 37941 ops in 5.02s = 7,557 ops/s
  p50 15.99 ms   p95 21.67 ms   p99 30.96 ms   max 133.39 ms
=== fsync on, 3 nodes, 32 clients ===

writes (3 nodes, 32 clients, fsync): 34835 ops in 5.00s = 6,962 ops/s
  p50 4.08 ms   p95 6.73 ms   p99 13.57 ms   max 131.40 ms

reads (3 nodes, 32 clients, fsync): 46032 ops in 5.00s = 9,200 ops/s
  p50 3.30 ms   p95 4.37 ms   p99 5.26 ms   max 107.76 ms
=== failover x3 ===
new leader n2 elected in 327 ms; first write served 534 ms after kill; read back x=2
new leader n2 elected in 367 ms; first write served 571 ms after kill; read back x=2
new leader n2 elected in 486 ms; first write served 693 ms after kill; read back x=2
```

</details>

## Notes on the numbers

- Writes are slower than reads because each write costs a disk append plus a replication
  round trip to a quorum; a ReadIndex read costs a heartbeat confirmation and no disk write.
- Write p99 is dominated by batching: entries arriving during an in-flight `AppendEntries`
  wait for the next round.
- All three nodes share one machine's CPU and disk, so these are lower bounds, not
  network-realistic figures.
