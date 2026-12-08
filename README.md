# raft-kv

**A fault-tolerant, strongly consistent key-value store built on a from-scratch Raft implementation in Python, served over gRPC.**

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](#quickstart)
[![gRPC](https://img.shields.io/badge/gRPC-grpc.aio-244C5A)](raftkv/raft.proto)
[![Consensus](https://img.shields.io/badge/consensus-Raft%20from%20scratch-orange)](raftkv/node.py)
[![Tests](https://img.shields.io/badge/tests-4%20passing-brightgreen)](tests/test_cluster.py)

No consensus library is used: leader election, log replication, the commit rule, persistence,
snapshots, log compaction and linearizable reads are all implemented in
[`raftkv/node.py`](raftkv/node.py) (~480 lines).

## Highlights

- **8.6K quorum-committed writes/s and 9.7K linearizable reads/s** on a 3-node cluster with
  32 concurrent clients, at a p50 latency of 3.46 ms (writes) and 3.25 ms (reads).
- **Leader failover in 327-486 ms** across three runs (election timeout 300-600 ms), with no
  committed data lost.
- **Crash-fault test suite**: a killed leader triggers re-election with all committed writes intact;
  a follower whose log was compacted away rejoins via `InstallSnapshot`; a full-cluster restart
  recovers state from disk.
- **Linearizable reads without log writes** using ReadIndex (heartbeat-quorum leadership check).
- **Append-only WAL where truncation is itself an append**, so repairing a divergent follower log
  costs one write instead of a file rewrite.

## Architecture

```mermaid
flowchart LR
    C["Client<br/>(leader discovery, redirects, retries)"]
    subgraph LEADER["Leader node"]
        KV["KV gRPC service<br/>Put / Get / Delete / Status"]
        R["Raft core<br/>propose, commit, ReadIndex"]
        SM["State machine<br/>(in-memory dict)"]
        D[("Disk<br/>state.json, log.jsonl, snapshot.json")]
    end
    F1["Follower<br/>own WAL + snapshot"]
    F2["Follower<br/>own WAL + snapshot"]

    C -- "Put / Get / Delete" --> KV
    KV --> R
    R -- "append entry" --> D
    R -- "AppendEntries (batched) + heartbeats" --> F1
    R -- "AppendEntries (batched) + heartbeats" --> F2
    R -. "InstallSnapshot (follower behind compaction)" .-> F2
    F1 -- "match_index / ack" --> R
    F2 -- "match_index / ack" --> R
    R -- "apply committed entries" --> SM
    SM -- "snapshot + compact log" --> D
```

Each node runs two gRPC services on one port: `Raft` (`RequestVote`, `AppendEntries`,
`InstallSnapshot`) between peers and `KV` (`Get`, `Put`, `Delete`, `Status`) for clients.
Definitions are in [`raftkv/raft.proto`](raftkv/raft.proto).

## How Raft is implemented

| Area | Implementation (in `raftkv/node.py`) |
|---|---|
| Leader election | Randomized 300-600 ms election timeout, 50 ms heartbeats. A candidate bumps its term, votes for itself and persists `(term, voted_for)` before asking for votes. Voters grant one vote per term, only to a candidate whose log is at least as up to date (`(last_term, last_index)` comparison). Any higher term forces a step-down. |
| Log replication | One asyncio replication loop per follower, woken immediately by new proposals and otherwise sending heartbeats. Up to 512 entries per `AppendEntries`. On a `prev_index`/`prev_term` mismatch the follower returns a `conflict_index` (start of the conflicting term), so the leader backs up a whole term per round trip. Conflicting suffixes are truncated. |
| Commit rule | The leader commits index N only when a majority has replicated it **and** `term(N)` is the current term (Raft section 5.4.2, the Figure 8 case). A new leader appends a no-op entry so older entries commit without waiting for a client write. |
| Persistence | `state.json` (term, vote) is written atomically (temp file, fsync, rename). `log.jsonl` is an append-only WAL; a line whose index is lower than the previous one means "truncate here" on replay, and a torn trailing line is ignored. `--fsync` fsyncs every log append. |
| Snapshots and compaction | After `--snapshot-threshold` applied entries (default 1000) the KV map is written to `snapshot.json` and the WAL is rewritten with only the remaining suffix. The in-memory log is offset by the snapshot index and accessed only through `term_at()`. |
| Snapshot catch-up | When a follower's `next_index` falls at or below the leader's snapshot index, the leader sends `InstallSnapshot`; the follower adopts the snapshot and keeps any matching suffix of its own log. |
| Linearizable reads | ReadIndex: the leader waits until it has committed an entry from its own term, records the commit index, triggers a heartbeat round, waits for a majority to ack an RPC sent after the read began, then waits for the state machine to apply up to that index. No log entry is written per read. |
| Client | `KVClient` follows the `leader` hint in redirect responses and retries with backoff across elections (10 tries, 100 ms). |

## Benchmarks

Setup: 3 or 5 nodes as separate processes on one Apple Silicon Mac, loopback gRPC, Python 3.14.3,
grpcio 1.84.0, 5 s per workload, `fsync` off unless noted. Full record and raw output in
[BENCHMARKS.md](BENCHMARKS.md).

**3 nodes, 32 concurrent clients**

| Workload | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| Writes, quorum-committed | 8,615 ops/s | 3.46 ms | 5.13 ms | 11.23 ms |
| Linearizable reads (ReadIndex) | 9,701 ops/s | 3.25 ms | 3.86 ms | 4.27 ms |

A separate reference run on the same machine measured 8,682 writes/s and 10,021 reads/s.

**Scaling with concurrency and cluster size** (ops/s)

| Clients | Writes, 3 nodes | Writes, 5 nodes | Reads, 3 nodes | Reads, 5 nodes |
|---|---|---|---|---|
| 1 | 1,449 | 1,283 | 1,499 | 1,343 |
| 8 | 6,811 | 5,492 | 7,811 | 6,030 |
| 32 | 8,615 | 7,043 | 9,701 | 7,463 |
| 128 | 8,759 | 6,712 | 9,633 | 7,557 |

**Durability cost** (3 nodes, 32 clients): fsync on every append drops writes from 8,615 to
6,962 ops/s (about 19%), p50 3.46 ms to 4.08 ms.

What the numbers show:

- Throughput saturates near 32 clients; at 128 clients write p50 rises to 13.84 ms with no extra throughput.
- Going from 3 to 5 nodes costs about 18% of write throughput (quorum of 3 acks instead of 2, more processes on one machine).
- Reads beat writes because a ReadIndex read needs one heartbeat round and no disk append.
- All nodes share one machine's CPU and disk, so these are not network-realistic figures.

## Fault-injection tests

Every test in [`tests/test_cluster.py`](tests/test_cluster.py) starts a real 3-node cluster as OS
processes on free loopback ports and injects crashes with `SIGKILL`. The snapshot threshold is set
to 20 so compaction happens during the tests.

| Test | Fault injected | What is asserted |
|---|---|---|
| `test_elects_leader_and_replicates` | none (baseline) | A leader is elected; put, get and delete work; all nodes' applied indexes agree within 1 |
| `test_survives_leader_failure` | Kill the leader after 5 committed writes | A different node becomes leader within 5 s; all 5 committed keys read back; new writes succeed |
| `test_snapshot_compaction_and_restart_catchup` | Kill a follower, write 120 keys, restart it | The leader has compacted its log; the follower catches up via `InstallSnapshot` and reads see the latest key |
| `test_restart_whole_cluster_keeps_data` | Kill all 3 nodes, restart them | A new leader is elected and data written before the crash is recovered from disk |

**Failover timing** (`make failover`: kill the leader, poll for a new one, then write and read back).
Three consecutive runs:

| Run | New leader elected | First write served after kill |
|---|---|---|
| 1 | 327 ms | 534 ms |
| 2 | 367 ms | 571 ms |
| 3 | 486 ms | 693 ms |

Most of this is the 300-600 ms election timeout a follower must wait out before it suspects the leader.

## Quickstart

Requires Python 3.11+ (developed and tested on 3.14) and `make`.

```bash
git clone https://github.com/Mayankmalhotra772/raft-kv.git
cd raft-kv
make install          # create .venv, install grpcio, grpcio-tools, pytest
make cluster          # start n1..n3 on 127.0.0.1:50051-50053 (state in data/, logs in logs/)
make status           # role, term, commit/applied index, snapshot index per node

CLUSTER=n1=127.0.0.1:50051,n2=127.0.0.1:50052,n3=127.0.0.1:50053
.venv/bin/python -m raftkv.client --cluster $CLUSTER put greeting hello
.venv/bin/python -m raftkv.client --cluster $CLUSTER get greeting
.venv/bin/python -m raftkv.client --cluster $CLUSTER delete greeting

make stop             # stop the cluster
make clean            # stop and remove data/, logs/ and caches
```

Benchmarks:

```bash
make bench            # 3 nodes, 32 clients, 5 s of writes then 5 s of reads
make failover         # kill the leader and time recovery
.venv/bin/python -m raftkv.bench throughput --size 5 --concurrency 128   # other sizes / loads
.venv/bin/python -m raftkv.bench throughput --fsync                      # fsync every append
```

After editing `raftkv/raft.proto`, regenerate the stubs with `make proto`.

## Project layout

```
raft-kv/
├── raftkv/
│   ├── node.py            # Raft node: election, replication, commit, WAL, snapshots, ReadIndex, gRPC servers
│   ├── client.py          # KV client library and CLI (leader discovery, redirects, retries)
│   ├── harness.py         # spawns local N-node clusters as subprocesses (tests, benchmarks)
│   ├── bench.py           # throughput/latency and leader-failover benchmarks
│   ├── raft.proto         # Raft and KV gRPC service definitions
│   ├── raft_pb2.py        # generated by `make proto`
│   └── raft_pb2_grpc.py   # generated by `make proto`
├── tests/
│   └── test_cluster.py    # crash-fault integration tests
├── BENCHMARKS.md          # full benchmark record with raw output
├── Makefile
├── pytest.ini
└── requirements.txt
```

## Testing

```bash
make test             # runs .venv/bin/pytest -q tests
```

Recorded result: `4 passed in 8.35s` (see [BENCHMARKS.md](BENCHMARKS.md)).

## Limitations and next steps

- Faults tested are process crashes and restarts; network partitions and message loss are not injected yet.
- Cluster membership is static (no joint consensus / membership changes).
- A snapshot is sent as a single gRPC message rather than streamed in chunks.
- Possible extensions: multi-Raft sharding, Prometheus metrics, Porcupine linearizability checking.

## Author

Mayank Malhotra, M.Tech CSE, IIT Hyderabad. mayankmalhotra772@gmail.com
