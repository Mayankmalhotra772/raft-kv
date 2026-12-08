"""Benchmarks: write/read throughput and leader-failover recovery time."""
import argparse
import asyncio
import statistics
import time

from raftkv.client import KVClient
from raftkv.harness import Cluster, wait_for_leader
from raftkv.node import parse_cluster


def report(name, lats, seconds):
    lats = sorted(lats)
    n = len(lats)
    print(f"\n{name}: {n} ops in {seconds:.2f}s = {n/seconds:,.0f} ops/s")
    if n:
        print(f"  p50 {lats[n//2]*1e3:.2f} ms   p95 {lats[int(n*.95)]*1e3:.2f} ms   "
              f"p99 {lats[int(n*.99)]*1e3:.2f} ms   max {lats[-1]*1e3:.2f} ms")


async def load(addresses, duration, concurrency, op):
    clients = [KVClient(addresses) for _ in range(concurrency)]
    await asyncio.gather(*(c.put("warmup", "1") for c in clients[:1]))
    lats, end = [], time.monotonic() + duration

    async def worker(c, wid):
        i = 0
        while time.monotonic() < end:
            t = time.monotonic()
            if op == "write":
                await c.put(f"k{wid}-{i}", "v" * 32)
            else:
                await c.get("warmup")
            lats.append(time.monotonic() - t)
            i += 1

    t0 = time.monotonic()
    await asyncio.gather(*(worker(c, i) for i, c in enumerate(clients)))
    return lats, time.monotonic() - t0


async def failover(size, threshold):
    with Cluster(size=size, snapshot_threshold=threshold) as cl:
        c = KVClient(cl.addresses())
        leader_id, _ = await wait_for_leader(c, cl.cluster)
        await c.put("x", "1")
        print(f"leader {leader_id}; killing it")
        t0 = time.monotonic()
        cl.kill(leader_id)
        new_id, _ = await wait_for_leader(c, {k: v for k, v in cl.cluster.items() if k != leader_id}, 15)
        elected = time.monotonic() - t0
        await c.put("x", "2")
        served = time.monotonic() - t0
        val = await c.get("x")
        print(f"new leader {new_id} elected in {elected*1e3:.0f} ms; "
              f"first write served {served*1e3:.0f} ms after kill; read back x={val}")


async def _main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["throughput", "failover"])
    ap.add_argument("--cluster", help="external cluster for throughput mode")
    ap.add_argument("--size", type=int, default=3)
    ap.add_argument("--duration", type=float, default=5)
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--snapshot-threshold", type=int, default=1000)
    ap.add_argument("--fsync", action="store_true", help="fsync every log append")
    a = ap.parse_args()
    if a.mode == "failover":
        return await failover(a.size, a.snapshot_threshold)
    if a.cluster:
        addrs = list(parse_cluster(a.cluster).values())
        for op in ("write", "read"):
            lats, secs = await load(addrs, a.duration, a.concurrency, op)
            report(f"{op}s ({a.concurrency} clients)", lats, secs)
        return
    with Cluster(size=a.size, snapshot_threshold=a.snapshot_threshold, fsync=a.fsync) as cl:
        c = KVClient(cl.addresses())
        await wait_for_leader(c, cl.cluster)
        for op in ("write", "read"):
            lats, secs = await load(cl.addresses(), a.duration, a.concurrency, op)
            report(f"{op}s ({a.size} nodes, {a.concurrency} clients{', fsync' if a.fsync else ''})", lats, secs)


if __name__ == "__main__":
    asyncio.run(_main())
