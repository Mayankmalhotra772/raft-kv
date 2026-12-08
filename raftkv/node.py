"""Raft consensus + replicated KV state machine, served over gRPC (asyncio)."""
import argparse
import asyncio
import json
import logging
import os
import random
import time

import grpc

from raftkv import raft_pb2 as pb
from raftkv import raft_pb2_grpc as rpc

ELECTION_TIMEOUT = (0.30, 0.60)
HEARTBEAT = 0.05
RPC_TIMEOUT = 0.25
MAX_BATCH = 512
log = logging.getLogger("raftkv")


class NotLeader(Exception):
    pass


def _atomic_write(path, data: bytes):
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class Storage:
    """state.json (term, vote) + log.jsonl (append-only WAL) + snapshot.json."""

    def __init__(self, data_dir, fsync=False):
        os.makedirs(data_dir, exist_ok=True)
        self.dir, self.fsync = data_dir, fsync
        self.state_path = os.path.join(data_dir, "state.json")
        self.log_path = os.path.join(data_dir, "log.jsonl")
        self.snap_path = os.path.join(data_dir, "snapshot.json")
        self._wal = None

    def load(self):
        term, voted_for = 0, None
        if os.path.exists(self.state_path):
            s = json.load(open(self.state_path))
            term, voted_for = s["term"], s["voted_for"]
        snap = {"index": 0, "term": 0, "data": "{}"}
        if os.path.exists(self.snap_path):
            snap = json.load(open(self.snap_path))
        entries = []  # entries[i] has index snap_index + 1 + i
        if os.path.exists(self.log_path):
            for line in open(self.log_path):
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    break  # torn tail write
                pos = r["i"] - snap["index"] - 1
                if pos < 0:
                    continue
                if pos > len(entries):
                    break
                del entries[pos:]  # later line with lower index = truncation
                entries.append((r["t"], r["c"]))
        return term, voted_for, snap, entries

    def save_state(self, term, voted_for):
        _atomic_write(self.state_path, json.dumps({"term": term, "voted_for": voted_for}).encode())

    def append(self, first_index, entries):
        if self._wal is None:
            self._wal = open(self.log_path, "a")
        for n, (t, c) in enumerate(entries):
            self._wal.write(json.dumps({"i": first_index + n, "t": t, "c": c}) + "\n")
        self._wal.flush()
        if self.fsync:
            os.fsync(self._wal.fileno())

    def save_snapshot(self, index, term, data, entries):
        _atomic_write(self.snap_path, json.dumps({"index": index, "term": term, "data": data}).encode())
        if self._wal:
            self._wal.close()
            self._wal = None
        body = "".join(json.dumps({"i": index + 1 + n, "t": t, "c": c}) + "\n" for n, (t, c) in enumerate(entries))
        _atomic_write(self.log_path, body.encode())


class RaftNode(rpc.RaftServicer, rpc.KVServicer):
    def __init__(self, node_id, cluster, data_dir, snapshot_threshold=1000, fsync=False):
        self.id, self.cluster = node_id, cluster
        self.peers = [p for p in cluster if p != node_id]
        self.store = Storage(data_dir, fsync)
        self.term, self.voted_for, snap, self.log = self.store.load()
        self.snap_index, self.snap_term = snap["index"], snap["term"]
        self.snapshot_data = snap["data"]
        self.kv = json.loads(self.snapshot_data)
        self.commit = self.applied = self.snap_index
        self.snapshot_threshold = snapshot_threshold
        self.role, self.leader = "follower", None
        self.next_index, self.match_index, self.acks = {}, {}, {}
        self.waiters = {}  # index -> (term, future)
        self.watchers = []
        self.stubs = {}
        self.repl_events = {}
        self._reset_election_timer()

    # ---------- log helpers ----------
    def last_index(self):
        return self.snap_index + len(self.log)

    def term_at(self, i):
        if i == self.snap_index:
            return self.snap_term
        if i < self.snap_index or i > self.last_index():
            return None
        return self.log[i - self.snap_index - 1][0]

    def majority(self):
        return len(self.cluster) // 2 + 1

    def _reset_election_timer(self):
        self.election_deadline = time.monotonic() + random.uniform(*ELECTION_TIMEOUT)

    def _notify(self):
        for f in self.watchers:
            if not f.done():
                f.set_result(None)
        self.watchers = []

    async def _wait_until(self, pred, timeout):
        end = time.monotonic() + timeout
        while not pred():
            left = end - time.monotonic()
            if left <= 0:
                raise TimeoutError
            f = asyncio.get_running_loop().create_future()
            self.watchers.append(f)
            try:
                await asyncio.wait_for(f, left)
            except TimeoutError:
                pass

    def _stub(self, pid):
        if pid not in self.stubs:
            self.stubs[pid] = rpc.RaftStub(grpc.aio.insecure_channel(self.cluster[pid]))
        return self.stubs[pid]

    def _append_local(self, entries):
        first = self.last_index() + 1
        self.log.extend(entries)
        self.store.append(first, entries)

    # ---------- role transitions ----------
    def _step_down(self, term):
        if term > self.term:
            self.term, self.voted_for, self.leader = term, None, None
            self.store.save_state(self.term, self.voted_for)
        if self.role != "follower":
            log.info("%s -> follower (term %d)", self.id, self.term)
        self.role = "follower"
        for _, fut in self.waiters.values():
            if not fut.done():
                fut.set_exception(NotLeader())
        self.waiters.clear()
        self._notify()

    async def _run_election(self):
        self.term += 1
        self.role, self.voted_for, self.leader = "candidate", self.id, None
        self.store.save_state(self.term, self.voted_for)
        term, votes = self.term, 1
        req = pb.VoteReq(term=term, candidate=self.id,
                         last_index=self.last_index(), last_term=self.term_at(self.last_index()))
        log.info("%s starts election term %d", self.id, term)
        if votes >= self.majority():
            return self._become_leader()

        async def ask(pid):
            nonlocal votes
            try:
                r = await self._stub(pid).RequestVote(req, timeout=RPC_TIMEOUT)
            except grpc.aio.AioRpcError:
                return
            if r.term > self.term:
                return self._step_down(r.term)
            if r.granted and self.role == "candidate" and self.term == term:
                votes += 1
                if votes >= self.majority():
                    self._become_leader()

        await asyncio.gather(*(ask(p) for p in self.peers))

    def _become_leader(self):
        self.role, self.leader = "leader", self.id
        log.info("%s is LEADER term %d", self.id, self.term)
        for p in self.peers:
            self.next_index[p] = self.last_index() + 1
            self.match_index[p] = 0
            self.acks[p] = 0.0
            self.repl_events[p] = asyncio.Event()
            asyncio.create_task(self._replicate_loop(p, self.term))
        self._append_local([(self.term, json.dumps({"op": "noop"}))])  # commit entry of own term
        self._advance_commit()

    async def ticker(self):
        while True:
            await asyncio.sleep(0.01)
            if self.role != "leader" and time.monotonic() >= self.election_deadline:
                self._reset_election_timer()
                asyncio.create_task(self._run_election())

    # ---------- replication (leader) ----------
    async def _replicate_loop(self, pid, term):
        ev = self.repl_events[pid]
        while self.role == "leader" and self.term == term:
            try:
                await self._send_to(pid, term)
            except Exception:
                log.exception("replicate to %s failed", pid)
            try:
                await asyncio.wait_for(ev.wait(), HEARTBEAT)
            except TimeoutError:
                pass
            ev.clear()

    async def _send_to(self, pid, term):
        ni, sent = self.next_index[pid], time.monotonic()
        if ni <= self.snap_index:
            req = pb.SnapshotReq(term=term, leader=self.id, last_index=self.snap_index,
                                 last_term=self.snap_term, data=self.snapshot_data.encode())
            try:
                r = await self._stub(pid).InstallSnapshot(req, timeout=5)
            except grpc.aio.AioRpcError:
                return
            if r.term > self.term:
                return self._step_down(r.term)
            if self.role == "leader" and self.term == term:
                self.acks[pid] = max(self.acks[pid], sent)
                self.match_index[pid] = max(self.match_index[pid], req.last_index)
                self.next_index[pid] = self.match_index[pid] + 1
                self.repl_events[pid].set()
                self._notify()
            return
        prev = ni - 1
        batch = self.log[ni - self.snap_index - 1:][:MAX_BATCH]
        req = pb.AppendReq(term=term, leader=self.id, prev_index=prev, prev_term=self.term_at(prev),
                           entries=[pb.Entry(term=t, command=c.encode()) for t, c in batch],
                           commit=self.commit)
        try:
            r = await self._stub(pid).AppendEntries(req, timeout=RPC_TIMEOUT)
        except grpc.aio.AioRpcError:
            return
        if r.term > self.term:
            return self._step_down(r.term)
        if self.role != "leader" or self.term != term:
            return
        self.acks[pid] = max(self.acks[pid], sent)
        if r.success:
            self.match_index[pid] = max(self.match_index[pid], r.match_index)
            self.next_index[pid] = max(self.next_index[pid], r.match_index + 1)
            self._advance_commit()
            if self.next_index[pid] <= self.last_index():
                self.repl_events[pid].set()
        else:
            self.next_index[pid] = max(self.match_index[pid] + 1, min(r.conflict_index, ni - 1), 1)
            self.repl_events[pid].set()
        self._notify()

    def _advance_commit(self):
        for n in range(self.last_index(), self.commit, -1):
            if self.term_at(n) != self.term:
                break  # only commit entries from current term by counting
            if 1 + sum(self.match_index[p] >= n for p in self.peers) >= self.majority():
                self.commit = n
                self._apply()
                break

    # ---------- state machine ----------
    def _apply(self):
        while self.applied < min(self.commit, self.last_index()):
            self.applied += 1
            t, c = self.log[self.applied - self.snap_index - 1]
            cmd = json.loads(c)
            if cmd["op"] == "put":
                self.kv[cmd["k"]] = cmd["v"]
            elif cmd["op"] == "del":
                self.kv.pop(cmd["k"], None)
            w = self.waiters.pop(self.applied, None)
            if w and not w[1].done():
                if w[0] == t:
                    w[1].set_result(None)
                else:
                    w[1].set_exception(NotLeader())
        self._maybe_snapshot()
        self._notify()

    def _maybe_snapshot(self):
        if self.applied - self.snap_index < self.snapshot_threshold:
            return
        new_term = self.term_at(self.applied)
        self.log = self.log[self.applied - self.snap_index:]
        self.snap_index, self.snap_term = self.applied, new_term
        self.snapshot_data = json.dumps(self.kv)
        self.store.save_snapshot(self.snap_index, self.snap_term, self.snapshot_data, self.log)
        log.info("%s snapshot at %d (log kept %d)", self.id, self.snap_index, len(self.log))

    async def propose(self, cmd, timeout=3.0):
        if self.role != "leader":
            raise NotLeader()
        self._append_local([(self.term, json.dumps(cmd))])
        fut = asyncio.get_running_loop().create_future()
        self.waiters[self.last_index()] = (self.term, fut)
        for ev in self.repl_events.values():
            ev.set()
        self._advance_commit()
        await asyncio.wait_for(fut, timeout)

    async def read_index(self, timeout=3.0):
        """Linearizable read: confirm leadership with a heartbeat round, then wait for apply."""
        if self.role != "leader":
            raise NotLeader()
        term = self.term
        await self._wait_until(lambda: self.role != "leader" or self.term_at(self.commit) == term, timeout)
        read_idx, t0 = self.commit, time.monotonic()
        for ev in self.repl_events.values():
            ev.set()
        await self._wait_until(
            lambda: self.role != "leader" or self.term != term
            or 1 + sum(self.acks[p] >= t0 for p in self.peers) >= self.majority(), timeout)
        if self.role != "leader" or self.term != term:
            raise NotLeader()
        await self._wait_until(lambda: self.applied >= read_idx, timeout)

    # ---------- Raft RPC handlers ----------
    async def RequestVote(self, req, ctx):
        if req.term > self.term:
            self._step_down(req.term)
        granted = False
        if req.term == self.term and self.voted_for in (None, req.candidate):
            my_last = self.last_index()
            if (req.last_term, req.last_index) >= (self.term_at(my_last), my_last):
                self.voted_for = req.candidate
                self.store.save_state(self.term, self.voted_for)
                self._reset_election_timer()
                granted = True
        return pb.VoteResp(term=self.term, granted=granted)

    async def AppendEntries(self, req, ctx):
        if req.term < self.term:
            return pb.AppendResp(term=self.term, success=False)
        if req.term > self.term or self.role != "follower":
            self._step_down(req.term)
        self.leader = req.leader
        self._reset_election_timer()

        entries, prev = list(req.entries), req.prev_index
        if prev < self.snap_index:  # part already compacted (and committed) here
            skip = self.snap_index - prev
            if skip >= len(entries):
                return pb.AppendResp(term=self.term, success=True, match_index=self.snap_index)
            entries, prev = entries[skip:], self.snap_index
        if prev > self.last_index():
            return pb.AppendResp(term=self.term, success=False, conflict_index=self.last_index() + 1)
        if self.term_at(prev) != req.prev_term and prev != self.snap_index:
            bad = self.term_at(prev)
            first = prev
            while first - 1 > self.snap_index and self.term_at(first - 1) == bad:
                first -= 1
            return pb.AppendResp(term=self.term, success=False, conflict_index=first)

        idx, new = prev, []
        for e in entries:
            idx += 1
            if not new and idx <= self.last_index():
                if self.term_at(idx) == e.term:
                    continue
                del self.log[idx - self.snap_index - 1:]  # conflict: truncate
            new.append((e.term, e.command.decode()))
        if new:
            self._append_local(new)
        match = prev + len(entries)
        if req.commit > self.commit:
            self.commit = min(req.commit, match)
            self._apply()
        return pb.AppendResp(term=self.term, success=True, match_index=match)

    async def InstallSnapshot(self, req, ctx):
        if req.term < self.term:
            return pb.SnapshotResp(term=self.term)
        if req.term > self.term or self.role != "follower":
            self._step_down(req.term)
        self.leader = req.leader
        self._reset_election_timer()
        if req.last_index <= self.applied:
            return pb.SnapshotResp(term=self.term)
        if self.term_at(req.last_index) == req.last_term:
            self.log = self.log[req.last_index - self.snap_index:]
        else:
            self.log = []
        self.snap_index, self.snap_term = req.last_index, req.last_term
        self.snapshot_data = req.data.decode()
        self.kv = json.loads(self.snapshot_data)
        self.commit = max(self.commit, req.last_index)
        self.applied = req.last_index
        self.store.save_snapshot(self.snap_index, self.snap_term, self.snapshot_data, self.log)
        log.info("%s installed snapshot at %d", self.id, self.snap_index)
        self._apply()
        return pb.SnapshotResp(term=self.term)

    # ---------- client KV handlers ----------
    def _redirect(self, error="not leader"):
        return pb.KVResp(ok=False, leader=self.cluster.get(self.leader, ""), error=error)

    async def _write(self, cmd):
        try:
            await self.propose(cmd)
            return pb.KVResp(ok=True)
        except NotLeader:
            return self._redirect()
        except TimeoutError:
            return self._redirect("timeout")

    async def Put(self, req, ctx):
        return await self._write({"op": "put", "k": req.key, "v": req.value})

    async def Delete(self, req, ctx):
        return await self._write({"op": "del", "k": req.key})

    async def Get(self, req, ctx):
        try:
            await self.read_index()
        except NotLeader:
            return self._redirect()
        except TimeoutError:
            return self._redirect("timeout")
        v = self.kv.get(req.key)
        return pb.KVResp(ok=True, found=v is not None, value=v or "")

    async def Status(self, req, ctx):
        return pb.StatusResp(id=self.id, role=self.role, term=self.term, leader=self.leader or "",
                             commit=self.commit, applied=self.applied,
                             snapshot_index=self.snap_index, log_len=len(self.log))


def parse_cluster(s):
    return dict(part.split("=", 1) for part in s.split(","))


async def serve(node_id, cluster, data_dir, snapshot_threshold, fsync):
    node = RaftNode(node_id, cluster, data_dir, snapshot_threshold, fsync)
    server = grpc.aio.server()
    rpc.add_RaftServicer_to_server(node, server)
    rpc.add_KVServicer_to_server(node, server)
    server.add_insecure_port(cluster[node_id])
    await server.start()
    log.info("%s listening on %s", node_id, cluster[node_id])
    asyncio.create_task(node.ticker())
    await server.wait_for_termination()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--cluster", required=True, help="n1=127.0.0.1:50051,n2=...")
    ap.add_argument("--data", default="data")
    ap.add_argument("--snapshot-threshold", type=int, default=1000)
    ap.add_argument("--fsync", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    asyncio.run(serve(a.id, parse_cluster(a.cluster), os.path.join(a.data, a.id),
                      a.snapshot_threshold, a.fsync))


if __name__ == "__main__":
    main()
