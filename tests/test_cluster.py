import asyncio
import time

import pytest

from raftkv.client import KVClient
from raftkv.harness import Cluster, wait_all_up, wait_for_leader


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def cluster3():
    cl = Cluster(size=3, snapshot_threshold=20)
    cl.start_all()
    yield cl
    cl.stop()


def test_elects_leader_and_replicates(cluster3):
    async def body():
        c = KVClient(cluster3.addresses())
        await wait_for_leader(c, cluster3.cluster)
        await wait_all_up(c, cluster3.cluster)
        await c.put("name", "mayank")
        assert await c.get("name") == "mayank"
        await c.delete("name")
        assert await c.get("name") is None
        # every node applied the same entries
        await asyncio.sleep(0.3)
        commits = [(await c.status(a)).applied for a in cluster3.addresses()]
        assert max(commits) - min(commits) <= 1
    run(body())


def test_survives_leader_failure(cluster3):
    async def body():
        c = KVClient(cluster3.addresses())
        leader, _ = await wait_for_leader(c, cluster3.cluster)
        await wait_all_up(c, cluster3.cluster)
        for i in range(5):
            await c.put(f"k{i}", str(i))
        t0 = time.monotonic()
        cluster3.kill(leader)
        rest = {k: v for k, v in cluster3.cluster.items() if k != leader}
        new_leader, _ = await wait_for_leader(c, rest, 15)
        assert new_leader != leader
        elapsed = time.monotonic() - t0
        assert elapsed < 5
        for i in range(5):  # committed data survived the failover
            assert await c.get(f"k{i}") == str(i)
        await c.put("after", "failover")
        assert await c.get("after") == "failover"
    run(body())


def test_snapshot_compaction_and_restart_catchup(cluster3):
    async def body():
        c = KVClient(cluster3.addresses())
        leader, _ = await wait_for_leader(c, cluster3.cluster)
        await wait_all_up(c, cluster3.cluster)  # every node must be serving before we kill one
        follower = next(n for n in cluster3.ids if n != leader)
        cluster3.kill(follower)
        for i in range(120):  # threshold is 20 -> leader compacts past the dead follower
            await c.put(f"s{i}", str(i))
        leader_status = None
        for addr in cluster3.addresses():
            try:
                s = await c.status(addr)
            except Exception:
                continue
            if s.role == "leader":
                leader_status = s
        assert leader_status.snapshot_index > 0, "log was never compacted"
        cluster3.start(follower)  # must catch up via InstallSnapshot
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                s = await c.status(cluster3.address(follower))
                if s.applied >= leader_status.applied:
                    break
            except Exception:
                pass
            await asyncio.sleep(0.2)
        else:
            pytest.fail("follower never caught up")
        assert s.snapshot_index > 0
        assert await c.get("s119") == "119"
    run(body())


def test_restart_whole_cluster_keeps_data(cluster3):
    async def body():
        c = KVClient(cluster3.addresses())
        await wait_for_leader(c, cluster3.cluster)
        await wait_all_up(c, cluster3.cluster)
        await c.put("durable", "yes")
        await asyncio.sleep(0.3)
        for n in cluster3.ids:
            cluster3.kill(n)
        for n in cluster3.ids:
            cluster3.start(n)
        c2 = KVClient(cluster3.addresses())
        await wait_for_leader(c2, cluster3.cluster, 20)
        assert await c2.get("durable") == "yes"
    run(body())
