"""Spawn a local multi-node cluster as subprocesses (used by tests, bench, demo)."""
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time


def free_ports(n):
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


class Cluster:
    def __init__(self, size=3, snapshot_threshold=1000, data_dir=None, quiet=True, fsync=False):
        self.ids = [f"n{i+1}" for i in range(size)]
        self.cluster = {i: f"127.0.0.1:{p}" for i, p in zip(self.ids, free_ports(size))}
        self.arg = ",".join(f"{i}={a}" for i, a in self.cluster.items())
        self.data_dir = data_dir or tempfile.mkdtemp(prefix="raftkv-")
        self._own_dir = data_dir is None
        self.snapshot_threshold = snapshot_threshold
        self.quiet = quiet
        self.fsync = fsync
        self.procs = {}

    def start(self, node_id):
        out = subprocess.DEVNULL if self.quiet else None
        self.procs[node_id] = subprocess.Popen(
            [sys.executable, "-m", "raftkv.node", "--id", node_id, "--cluster", self.arg,
             "--data", self.data_dir, "--snapshot-threshold", str(self.snapshot_threshold)]
            + (["--fsync"] if self.fsync else []),
            stdout=out, stderr=out, cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    def start_all(self):
        for i in self.ids:
            self.start(i)
        return self

    def kill(self, node_id):
        p = self.procs.pop(node_id, None)
        if p:
            p.kill()
            p.wait()

    def stop(self):
        for i in list(self.procs):
            self.kill(i)
        if self._own_dir:
            shutil.rmtree(self.data_dir, ignore_errors=True)

    def addresses(self):
        return list(self.cluster.values())

    def address(self, node_id):
        return self.cluster[node_id]

    def __enter__(self):
        return self.start_all()

    def __exit__(self, *a):
        self.stop()


async def wait_all_up(client, cluster, timeout=10):
    """Block until every node in `cluster` answers Status."""
    import asyncio

    import grpc
    end = time.monotonic() + timeout
    pending = dict(cluster)
    while pending:
        for nid, addr in list(pending.items()):
            try:
                await client.status(addr)
                pending.pop(nid)
            except grpc.aio.AioRpcError:
                pass
        if pending:
            if time.monotonic() > end:
                raise TimeoutError(f"nodes never came up: {sorted(pending)}")
            await asyncio.sleep(0.05)


async def wait_for_leader(client, cluster, timeout=10):
    """Return (node_id, address) of the current leader."""
    import grpc
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        for nid, addr in cluster.items():
            try:
                s = await client.status(addr)
            except grpc.aio.AioRpcError:
                continue
            if s.role == "leader":
                return nid, addr
        await __import__("asyncio").sleep(0.05)
    raise TimeoutError("no leader elected")
