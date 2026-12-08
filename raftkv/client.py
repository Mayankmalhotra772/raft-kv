"""KV client: finds the leader, follows redirects, retries on election."""
import argparse
import asyncio
import sys

import grpc

from raftkv import raft_pb2 as pb
from raftkv import raft_pb2_grpc as rpc
from raftkv.node import parse_cluster


class KVClient:
    def __init__(self, addresses, retries=10, backoff=0.1):
        self.addresses = list(addresses)
        self.retries, self.backoff = retries, backoff
        self.stubs = {}
        self.leader = self.addresses[0]

    def _stub(self, addr):
        if addr not in self.stubs:
            self.stubs[addr] = rpc.KVStub(grpc.aio.insecure_channel(addr))
        return self.stubs[addr]

    async def close(self):
        self.stubs.clear()

    async def _call(self, method, req):
        last = "no response"
        for attempt in range(self.retries):
            addr = self.leader
            try:
                resp = await getattr(self._stub(addr), method)(req, timeout=5)
            except grpc.aio.AioRpcError as e:
                last = e.code().name
                self.leader = self.addresses[attempt % len(self.addresses)]
                await asyncio.sleep(self.backoff)
                continue
            if resp.ok:
                return resp
            last = resp.error
            self.leader = resp.leader or self.addresses[attempt % len(self.addresses)]
            await asyncio.sleep(self.backoff)
        raise RuntimeError(f"request failed after {self.retries} tries: {last}")

    async def put(self, key, value):
        await self._call("Put", pb.PutReq(key=key, value=value))

    async def delete(self, key):
        await self._call("Delete", pb.KeyReq(key=key))

    async def get(self, key):
        r = await self._call("Get", pb.KeyReq(key=key))
        return r.value if r.found else None

    async def status(self, addr):
        return await self._stub(addr).Status(pb.StatusReq(), timeout=2)


async def _main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", required=True)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("put"); p.add_argument("key"); p.add_argument("value")
    g = sub.add_parser("get"); g.add_argument("key")
    d = sub.add_parser("delete"); d.add_argument("key")
    sub.add_parser("status")
    a = ap.parse_args()
    cluster = parse_cluster(a.cluster)
    c = KVClient(cluster.values())
    if a.cmd == "put":
        await c.put(a.key, a.value); print("OK")
    elif a.cmd == "get":
        v = await c.get(a.key); print(v if v is not None else "(nil)")
    elif a.cmd == "delete":
        await c.delete(a.key); print("OK")
    else:
        for nid, addr in cluster.items():
            try:
                s = await c.status(addr)
                print(f"{nid:4} {addr:20} {s.role:9} term={s.term} commit={s.commit} "
                      f"applied={s.applied} snap={s.snapshot_index} log={s.log_len} leader={s.leader}")
            except grpc.aio.AioRpcError as e:
                print(f"{nid:4} {addr:20} DOWN ({e.code().name})")


def main():
    try:
        asyncio.run(_main())
    except RuntimeError as e:
        print(e, file=sys.stderr); sys.exit(1)


if __name__ == "__main__":
    main()
