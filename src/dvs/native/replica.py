"""ShardReplica: one shard on one storage node (feature 004, plan 004).

It joins the Raft core of feature 003 (`RaftNode`), the search state of phase 1 (`ShardCore`)
and the proposal tracker, and turns them into the replies of agreement A4. It knows nothing about
the network: requests arrive already decoded and Raft requests leave through a `PeerBus`.

Concurrency (decision D12, spec 004 HU-4)
-----------------------------------------
- ONE driver task per replica owns the `RaftNode`. Every event that touches it (tick, Raft
  message, write batch, strong read) goes through a bounded queue and is processed by the
  driver, which then runs the `Ready` contract of feature 003:
      persist (disk thread) → reply / send → apply (state-machine thread) → resolve → advance
  While a Ready is being persisted, new events pile up in the queue; the next round handles them
  all and persists them together (group commit for free).
- ONE state-machine thread per replica applies committed entries and serves reads, one at a
  time, so a read never sees a half-applied write. It runs off the event loop, so a slow search
  never delays the heartbeats of the node's other replicas.

Raft replies are synchronous (agreement A3: AppendEntries returns its AppendReply), but the core
emits a reply only inside a persisted Ready. `on_raft` therefore parks a future per request in a
FIFO per (peer, kind); the core answers every request of a peer exactly once and in order (test
R-10b), so the n-th reply to that peer fills the n-th future.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import threading
import time
from collections import deque
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Literal

from dvs.core.errors import (
    DeadlineExceeded,
    DVSError,
    IdempotencyConflict,
    InvalidArgument,
    NotFound,
    Overloaded,
)
from dvs.core.hashing import shard_for
from dvs.core.model import (
    CollectionSpec,
    Consistency,
    GetResult,
    LogEntry,
    ShardSearchRequest,
    ShardSearchResult,
    WriteOp,
    WriteResult,
)
from dvs.core.shard_core import DedupKey, ShardCore, dedup_key
from dvs.native.node.bus import PeerBus
from dvs.native.node.faults import FaultState, Op
from dvs.native.persistence.api import RaftEntry, RaftLogStore
from dvs.native.raft.config import RaftConfig
from dvs.native.raft.messages import AppendReply, AppendRequest, Message, VoteReply, VoteRequest
from dvs.native.raft.node import NotLeader, RaftNode, Ready, TooManyPending
from dvs.native.raft.proposals import ProposalTracker

log = logging.getLogger("dvs.storage")

WriteOutcome = WriteResult | DVSError
RaftRequest = VoteRequest | AppendRequest
RaftReply = VoteReply | AppendReply
FatalHandler = Callable[[str, BaseException], None]


class ReplicaQueueFull(Exception):
    """The replica's command queue is full: the request is rejected at once (REQ-1.7, 4.5)."""


class PeerDropped(Exception):
    """Raft traffic with this peer is being dropped by fault injection (REQ-7.2)."""


class ReplicaStopped(Exception):
    """The replica is not running (stopping, stopped, or halted after a fatal error)."""


class _Abandoned(Exception):
    """A queued read whose caller already left: skipped, never computed."""


def _consume(fut: asyncio.Future[Any]) -> None:
    """Retrieve the outcome of a read nobody awaits any more (no 'never retrieved' warning)."""
    if not fut.cancelled():
        fut.exception()


@dataclass(frozen=True, slots=True)
class ReplicaWriteReply:
    status: Literal["ok", "not_leader", "not_ready"]
    leader_hint: str | None
    term: int
    outcomes: tuple[WriteOutcome, ...] = ()  # same order as the ops (REQ-1.8)


@dataclass(frozen=True, slots=True)
class ReplicaRead:
    status: Literal["ok", "stale", "unserved", "not_leader"]
    replica_id: str
    applied_seq: int
    leader_hint: str | None
    term: int
    search: ShardSearchResult | None = None  # status ok, for a search
    get: GetResult | None = None  # status ok, for a get (its own status: ok / not_found)


@dataclass(frozen=True, slots=True)
class ReplicaState:
    """Agreement A7, per replica."""

    replica_id: str
    shard: int
    role: str
    ready: bool
    term: int
    leader_hint: str | None
    last_index: int
    commit_seq: int
    applied_seq: int
    elections: int
    queue_depth: int


# ───────────────────────────── driver events ─────────────────────────────


@dataclass(slots=True)
class _Tick:
    pass


@dataclass(slots=True)
class _Inbound:
    src: str
    body: RaftRequest
    reply: asyncio.Future[RaftReply]


@dataclass(slots=True)
class _Reply:
    src: str
    body: RaftReply


@dataclass(slots=True)
class _Write:
    ops: Sequence[WriteOp]
    accepted: asyncio.Future[_Accepted | ReplicaWriteReply]


@dataclass(slots=True)
class _Strong:
    ready: asyncio.Future[int | None]  # read index, or None if leadership was lost


Event = _Tick | _Inbound | _Reply | _Write | _Strong


@dataclass(slots=True)
class _Accepted:
    term: int
    outcomes: list[WriteOutcome | asyncio.Future[WriteOutcome]] = field(default_factory=list)


_NOT_LEADER = None  # result of a strong read whose leadership was lost


class ShardReplica:
    def __init__(
        self,
        *,
        shard: int,
        num_shards: int,
        raft: RaftConfig,
        store: RaftLogStore,
        collections: Sequence[CollectionSpec],
        bus: PeerBus,
        encode: Callable[[WriteOp], bytes],
        decode: Callable[[bytes], WriteOp],
        rng: random.Random,
        on_fatal: FatalHandler,
        faults: FaultState | None = None,
        write_timeout_s: float = 2.0,
        queue_size: int = 1000,
        incarnation: str = "",
    ) -> None:
        self.shard = shard
        self.num_shards = num_shards
        self.node_id = raft.node_id
        self.replica_id = f"s{shard}/{raft.node_id}"
        self.incarnation = incarnation
        self._raft_cfg = raft
        self._store = store
        self._collections = {c.name for c in collections}
        self._bus = bus
        self._encode = encode
        self._decode = decode
        self._rng = rng
        self._on_fatal = on_fatal
        self.faults = faults or FaultState(enabled=False)
        self.write_timeout_s = write_timeout_s
        self._queue_size = queue_size

        self.core = ShardCore(shard, collections)
        self.raft: RaftNode | None = None
        self.tracker = ProposalTracker()
        self.ready = False
        self.halted = False
        self._ready_target: int | None = None
        self._started_mono = 0.0

        self._queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=queue_size)
        self._driver: asyncio.Task[None] | None = None
        self._busy = False
        self._disk = ThreadPoolExecutor(1, thread_name_prefix=f"disk-s{shard}")
        self._sm = ThreadPoolExecutor(1, thread_name_prefix=f"sm-s{shard}")
        self._sm_pending = 0  # reads queued on the state-machine thread (bounded)
        self.abandoned_reads = 0  # reads whose caller left before they ran (skipped)

        self._waiters: dict[int, asyncio.Future[WriteOutcome]] = {}  # index → outcome
        self._index_key: dict[int, DedupKey] = {}
        self._inflight: dict[DedupKey, tuple[bytes, asyncio.Future[WriteOutcome]]] = {}
        self._results: dict[int, WriteResult] = {}  # applied results of this node's proposals
        self._fifo: dict[tuple[str, type], deque[asyncio.Future[RaftReply]]] = {}
        self._watchers: list[tuple[int, asyncio.Future[None]]] = []  # wait for applied >= i

    # ───────────────────────────── lifecycle ─────────────────────────────

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        hard, entries = await loop.run_in_executor(self._disk, self._store.load)
        self.raft = RaftNode(self._raft_cfg, self._rng, hard, entries)
        self._started_mono = time.monotonic()
        self._log(
            logging.INFO,
            "replica.not_ready",
            "replica started: not ready until it catches up",
            recovered_entries=len(entries),
            # bytes of a torn last append cut at load (FileLogStore); 0 if none or not on disk
            torn_tail_bytes=getattr(self._store, "dropped_bytes", 0),
            term=hard.term,
        )
        self._driver = loop.create_task(self._run(), name=f"driver-{self.replica_id}")

    async def stop(self) -> None:
        """Stop accepting work, fail what is pending and close the store (REQ-4.7)."""
        self.ready = False
        if self._driver is not None:
            self._driver.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._driver
            self._driver = None
        self._fail_pending()
        self._sm.shutdown(wait=False, cancel_futures=True)
        self._disk.shutdown(wait=True)
        self._store.close()

    def idle(self) -> bool:
        return self._queue.empty() and not self._busy

    # ───────────────────────────── entry points ─────────────────────────────

    def tick(self) -> None:
        """One logical tick. If the queue is full it is dropped: it only delays a timeout."""
        if self._running():
            with contextlib.suppress(asyncio.QueueFull):
                self._queue.put_nowait(_Tick())

    async def on_raft(self, src: str, body: RaftRequest, timeout_s: float) -> RaftReply:
        """A peer's VoteRequest / AppendRequest. Returns the reply once it is persisted."""
        self._check_running()
        if self.faults.is_dropped(src):
            raise PeerDropped(src)
        await self._delay("vote" if isinstance(body, VoteRequest) else "append", on_loop=True)
        fut: asyncio.Future[RaftReply] = asyncio.get_running_loop().create_future()
        self._enqueue(_Inbound(src, body, fut))
        done, _ = await asyncio.wait({fut}, timeout=timeout_s)  # never cancels `fut`: FIFO order
        if not done:
            raise TimeoutError(f"no reply to {src} within {timeout_s}s")
        if fut.cancelled():  # the replica stopped before answering
            raise ReplicaStopped(self.replica_id)
        return fut.result()

    def on_raft_reply(self, src: str, body: RaftReply) -> None:
        """The reply to a request this replica sent through the bus."""
        if self._running() and not self.faults.is_dropped(src):
            with contextlib.suppress(asyncio.QueueFull):  # a lost reply: Raft retries
                self._queue.put_nowait(_Reply(src, body))

    async def write(
        self, ops: Sequence[WriteOp], timeout_s: float | None = None
    ) -> ReplicaWriteReply:
        self._check_running()
        timeout = self.write_timeout_s if timeout_s is None else timeout_s
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        await self._delay("write", on_loop=True)
        accepted: asyncio.Future[_Accepted | ReplicaWriteReply] = loop.create_future()
        self._enqueue(_Write(ops, accepted))
        done, _ = await asyncio.wait({accepted}, timeout=max(0.0, deadline - loop.time()))
        if not done:
            unknown = DeadlineExceeded("write not confirmed in time; outcome unknown")
            return ReplicaWriteReply("ok", self._leader_hint(), self._term(), (unknown,) * len(ops))
        first = accepted.result()
        if isinstance(first, ReplicaWriteReply):
            return first
        futures = {o for o in first.outcomes if isinstance(o, asyncio.Future)}
        if futures:
            await asyncio.wait(futures, timeout=max(0.0, deadline - loop.time()))
        outcomes: list[WriteOutcome] = []
        for o in first.outcomes:
            if not isinstance(o, asyncio.Future):
                outcomes.append(o)
            elif o.done():
                outcomes.append(o.result())
            else:  # stays in flight: a retry with the same request_id finds it (REQ-1.6)
                self._log(logging.WARNING, "write.timeout", "write not confirmed in time")
                outcomes.append(DeadlineExceeded("write not confirmed in time; outcome unknown"))
        return ReplicaWriteReply("ok", None, first.term, tuple(outcomes))

    async def search(
        self, req: ShardSearchRequest, consistency: Consistency, timeout_s: float
    ) -> ReplicaRead:
        def run(applied: int) -> ShardSearchResult:
            start = time.monotonic()
            hits = self.core.search(req.collection, req.vector, req.k, req.filter)  # type: ignore[arg-type]
            elapsed = (time.monotonic() - start) * 1000
            return ShardSearchResult(
                "ok", self.shard, self.replica_id, applied, tuple(hits), elapsed
            )

        async def read() -> ReplicaRead:
            res = await self._read("search", consistency, req.min_seq, timeout_s, run)
            if isinstance(res, ReplicaRead):
                return res
            return self._read_reply("ok", res.applied_seq, search=res)

        return await self._traced(
            read(),
            "search",
            consistency,
            req.min_seq,
            query_id=req.query_id,
            filtered=req.filter is not None,
        )

    async def get(
        self, collection: str, vid: str, consistency: Consistency, min_seq: int, timeout_s: float
    ) -> ReplicaRead:
        def run(applied: int) -> GetResult:
            item = self.core.get(collection, vid)
            status: Literal["ok", "not_found"] = "ok" if item is not None else "not_found"
            return GetResult(status, self.shard, self.replica_id, applied, item)

        async def read() -> ReplicaRead:
            res = await self._read("get", consistency, min_seq, timeout_s, run)
            if isinstance(res, ReplicaRead):
                return res
            return self._read_reply("ok", res.applied_seq, get=res)

        return await self._traced(read(), "get", consistency, min_seq)

    async def _traced(
        self,
        read: Coroutine[Any, Any, ReplicaRead],
        op: Op,
        consistency: Consistency,
        min_seq: int,
        **ids: object,
    ) -> ReplicaRead:
        """Run one read and, at DEBUG, log how it ended (`read.served`, agreement A8).

        One line per read that reaches this replica, whatever its outcome, so that a search can
        be followed by its `query_id` into every replica it touched (REQ-10.1). Neither the
        vector nor the filter is logged (REQ-9.3), only whether there was a filter.
        """
        if not log.isEnabledFor(logging.DEBUG):
            return await read
        start = time.monotonic()

        def served(status: str, applied: int, hits: int | None = None) -> None:
            self._log(
                logging.DEBUG,
                "read.served",
                "read served",
                op=op,
                consistency=consistency,
                min_seq=min_seq,
                applied_seq=applied,
                status=status,
                hits=hits,
                latency_ms=round((time.monotonic() - start) * 1000, 3),
                **ids,
            )

        try:
            reply = await read
        except asyncio.CancelledError:  # the caller left: a hedge that lost, a gateway deadline
            served("abandoned", self.core.applied_seq)
            raise
        except ReplicaQueueFull:
            served("overloaded", self.core.applied_seq)
            raise
        status: str = reply.status
        hits = None
        if reply.search is not None:
            hits = len(reply.search.hits)
        elif reply.get is not None:
            status = reply.get.status  # ok / not_found
        served(status, reply.applied_seq, hits)
        return reply

    def status(self) -> ReplicaState:
        raft = self.raft
        return ReplicaState(
            replica_id=self.replica_id,
            shard=self.shard,
            role=raft.role if raft else "follower",
            ready=self.ready,
            term=raft.term if raft else 0,
            leader_hint=raft.leader_id if raft else None,
            last_index=raft.log.last_index if raft else 0,
            commit_seq=raft.commit_index if raft else 0,
            applied_seq=self.core.applied_seq,
            elections=raft.elections if raft else 0,
            queue_depth=self._queue.qsize(),
        )

    # ───────────────────────────── reads ─────────────────────────────

    async def _read[T: ShardSearchResult | GetResult](
        self,
        op: Op,
        consistency: Consistency,
        min_seq: int,
        timeout_s: float,
        run: Callable[[int], T],
    ) -> T | ReplicaRead:
        self._check_running()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        if not self.ready:
            return self._read_reply("unserved", self.core.applied_seq)  # REQ-2.1
        need = 0
        if consistency == "strong":
            raft = self._raft()
            if raft.role != "leader":
                return self._read_reply("not_leader", self.core.applied_seq)  # REQ-2.5
            ready: asyncio.Future[int | None] = loop.create_future()
            self._enqueue(_Strong(ready))
            done, _ = await asyncio.wait({ready}, timeout=max(0.0, deadline - loop.time()))
            if not done:
                return self._read_reply("unserved", self.core.applied_seq)  # no majority in time
            index = ready.result()
            if index is _NOT_LEADER:
                return self._read_reply("not_leader", self.core.applied_seq)
            assert index is not None
            need = index
            if not await self._wait_applied(need, max(0.0, deadline - loop.time())):
                return self._read_reply("unserved", self.core.applied_seq)
        elif consistency == "read_your_writes":
            need = min_seq
            if self.core.applied_seq < need:  # never wait here (REQ-2.3)
                return self._read_reply("stale", self.core.applied_seq)
        if self._sm_pending >= self._queue_size:
            raise ReplicaQueueFull(self.replica_id)
        delay = self.faults.delay_for(self.shard, op)
        if delay is not None and delay.mode == "async":
            await asyncio.sleep(delay.seconds)

        # Set when nobody waits for this read any more (its deadline passed, or the caller was
        # cancelled: a hedge that lost, a gateway deadline). A queued read is then skipped
        # instead of computed: under overload, abandoned searches would otherwise keep the
        # state-machine threads (and the GIL) busy long after their callers left, delaying
        # the useful reads and the heartbeats of every replica of the node (R-16).
        gone = threading.Event()

        def job() -> T:
            if gone.is_set():
                raise _Abandoned
            if delay is not None and delay.mode == "block":
                time.sleep(delay.seconds)  # CPU busy on THIS shard only
            if gone.is_set():
                raise _Abandoned
            return run(self.core.applied_seq)  # state and position read in the same turn

        self._sm_pending += 1
        work: asyncio.Future[T] = loop.run_in_executor(self._sm, job)
        work.add_done_callback(_consume)
        try:
            finished, _ = await asyncio.wait({work}, timeout=max(0.0, deadline - loop.time()))
        finally:
            self._sm_pending -= 1
            if not work.done():
                gone.set()
                self.abandoned_reads += 1
        if not finished:
            return self._read_reply("unserved", self.core.applied_seq)
        if work.cancelled():  # the replica stopped and shut its state-machine thread down
            raise ReplicaStopped(self.replica_id)
        return work.result()

    async def _wait_applied(self, index: int, timeout_s: float) -> bool:
        if self.core.applied_seq >= index:
            return True
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._watchers.append((index, fut))
        done, _ = await asyncio.wait({fut}, timeout=timeout_s)
        if fut.cancelled():  # the replica stopped while the read waited
            raise ReplicaStopped(self.replica_id)
        return bool(done)

    def _wake_watchers(self) -> None:
        applied = self.core.applied_seq
        keep: list[tuple[int, asyncio.Future[None]]] = []
        for index, fut in self._watchers:
            if fut.done():
                continue
            if index <= applied:
                fut.set_result(None)
            else:
                keep.append((index, fut))
        self._watchers = keep

    # ───────────────────────────── driver ─────────────────────────────

    async def _run(self) -> None:
        while True:
            event = await self._queue.get()
            self._busy = True
            try:
                self._handle(event)
                while not self._queue.empty():  # batch everything that piled up
                    self._handle(self._queue.get_nowait())
                await self._drain_ready()
            finally:
                self._busy = False
            if self.halted:
                return

    def _handle(self, event: Event) -> None:
        raft = self._raft()
        if isinstance(event, _Tick):
            raft.tick()
        elif isinstance(event, _Inbound):
            kind = VoteReply if isinstance(event.body, VoteRequest) else AppendReply
            self._fifo.setdefault((event.src, kind), deque()).append(event.reply)
            raft.step(Message(event.src, self.node_id, event.body))
        elif isinstance(event, _Reply):
            raft.step(Message(event.src, self.node_id, event.body))
        elif isinstance(event, _Write):
            event.accepted.set_result(self._accept_writes(event.ops))
        else:
            if raft.role != "leader":
                event.ready.set_result(_NOT_LEADER)
            else:
                raft.read_index(event.ready)

    async def _drain_ready(self) -> None:
        raft = self._raft()
        loop = asyncio.get_running_loop()
        while raft.has_ready():
            rd = raft.ready()
            try:
                await loop.run_in_executor(self._disk, self._persist, rd)
            except Exception as e:  # C4-1: the process stops like a crash; nothing is answered
                self._fatal("storage", e)
                return
            self._dispatch(rd.messages)
            if rd.committed:
                try:
                    results = await loop.run_in_executor(self._sm, self._apply, rd.committed)
                except Exception as e:  # an unreadable COMMITTED entry is corruption
                    self._fatal("apply", e)
                    return
                self._results.update((i, r) for i, r in results.items() if i in self._waiters)
            self._resolve(rd)
            raft.advance(rd)
            self._after_ready(rd)

    def _persist(self, rd: Ready) -> None:  # disk thread
        # Hard state FIRST: a crash between two of these calls must leave a store a restart can
        # load. A term on disk ahead of the log is valid; log entries of a term the hard state
        # does not have yet are not (RaftNode refuses to start from them). Nothing is sent before
        # all three return, so the order does not change what a peer can observe.
        if rd.hard_state is not None:
            self._store.save_hard_state(rd.hard_state)
        if rd.truncate_from is not None:
            self._store.truncate_from(rd.truncate_from)
        if rd.entries:
            self._store.append(rd.entries)

    def _apply(self, entries: Sequence[RaftEntry]) -> dict[int, WriteResult]:  # state machine
        out: dict[int, WriteResult] = {}
        for e in entries:
            if not e.command:
                self.core.apply_noop(e.index)
                continue
            op = self._decode(e.command)
            out[e.index] = self.core.apply(LogEntry(e.index, e.term, op))
        return out

    def _dispatch(self, messages: Sequence[Message]) -> None:
        for msg in messages:
            body = msg.body
            if isinstance(body, VoteReply | AppendReply):
                waiting = self._fifo.get((msg.dst, type(body)))
                if waiting:
                    fut = waiting.popleft()
                    if not fut.done():
                        fut.set_result(body)  # a timed-out request just loses its reply
                continue
            if not self.faults.is_dropped(msg.dst):
                self._bus.send(self.shard, msg)

    def _resolve(self, rd: Ready) -> None:
        for res in self.tracker.resolve(rd):
            fut = self._waiters.pop(res.index, None)
            key = self._index_key.pop(res.index, None)
            if key is not None:
                self._inflight.pop(key, None)
            result = self._results.pop(res.index, None)
            if fut is None or fut.done():
                continue
            if res.outcome == "committed" and result is not None:
                if result.status == "ok":
                    self._log(
                        logging.INFO,
                        "write.committed",
                        "write committed",
                        seq=res.index,
                        request_id=key[2] if key else None,
                    )
                fut.set_result(result)
            else:
                self._log(
                    logging.WARNING,
                    "write.leadership_lost",
                    "outcome unknown: leadership lost before commit",
                    seq=res.index,
                )
                fut.set_result(DeadlineExceeded("leadership lost; outcome unknown"))
        for rs in rd.read_states:
            ctx = rs.ctx
            if isinstance(ctx, asyncio.Future) and not ctx.done():
                ctx.set_result(rs.index)
        for ctx in rd.dropped_reads:
            if isinstance(ctx, asyncio.Future) and not ctx.done():
                ctx.set_result(_NOT_LEADER)

    def _after_ready(self, rd: Ready) -> None:
        for ev in rd.events:
            fields = {k: v for k, v in ev.fields.items() if k != "node_id"}
            self._log(logging.INFO, ev.name, ev.name, **fields)
        self._wake_watchers()
        self._update_ready()

    def _update_ready(self) -> None:
        """REQ-3.3, 3.4: ready once caught up with what the leader had committed."""
        raft = self._raft()
        if self.ready:
            return
        applied = self.core.applied_seq
        if raft.role == "leader":
            caught_up = raft.noop_index > 0 and applied >= raft.noop_index
        elif raft.role == "follower" and raft.leader_id is not None:
            # Caught up: applied what the leader had committed when first heard, and at least one
            # entry of the leader's own term. The second part is what makes the first one mean
            # something: a leader's commit index covers all that was confirmed before it only once
            # an entry of its term is committed (its no-op). One that has just restarted announces
            # 0, and without this a follower restarted with it was "ready" with an empty state.
            if self._ready_target is None:
                self._ready_target = raft.known_commit
            caught_up = applied >= self._ready_target and raft.log.term_at(applied) == raft.term
        else:
            caught_up = False
        if caught_up:
            self.ready = True
            self._log(
                logging.INFO,
                "replica.ready",
                "replica ready",
                recovery_ms=round((time.monotonic() - self._started_mono) * 1000, 1),
            )

    # ───────────────────────────── writes ─────────────────────────────

    def _accept_writes(self, ops: Sequence[WriteOp]) -> _Accepted | ReplicaWriteReply:
        """Decide every op of the batch now, on the driver (no await in between)."""
        raft = self._raft()
        if raft.role != "leader":
            return ReplicaWriteReply("not_leader", raft.leader_id, raft.term)  # REQ-1.1
        if not self.ready:
            return ReplicaWriteReply("not_ready", raft.leader_id, raft.term)
        loop = asyncio.get_running_loop()
        out = _Accepted(raft.term)
        for op in ops:
            out.outcomes.append(self._accept_one(raft, op, loop))
        return out

    def _accept_one(
        self, raft: RaftNode, op: WriteOp, loop: asyncio.AbstractEventLoop
    ) -> WriteOutcome | asyncio.Future[WriteOutcome]:
        if shard_for(op.collection, op.id, self.num_shards) != self.shard:
            return InvalidArgument("operation belongs to another shard", id=op.id)
        if op.collection not in self._collections:
            return NotFound("unknown collection", collection=op.collection)
        try:
            prev = self.core.lookup_dedup(op)  # REQ-1.2
        except IdempotencyConflict as e:
            return e
        if prev is not None:
            self._log(
                logging.INFO,
                "write.dedup_hit",
                "duplicate write",
                seq=prev.seq,
                request_id=op.request_id,
            )
            return prev
        key = dedup_key(op)
        inflight = self._inflight.get(key)
        if inflight is not None:  # REQ-1.3
            fingerprint, pending = inflight
            if fingerprint != op.fingerprint:
                return IdempotencyConflict("request_id reused with a different payload")
            return pending
        try:
            index, term = raft.propose(self._encode(op))
        except TooManyPending:
            return Overloaded("too many uncommitted writes in this shard")
        except NotLeader:  # cannot happen (checked above); kept for safety
            return DeadlineExceeded("leadership lost; outcome unknown")
        fut: asyncio.Future[WriteOutcome] = loop.create_future()
        self.tracker.add(index, term)
        self._waiters[index] = fut
        self._index_key[index] = key
        self._inflight[key] = (op.fingerprint, fut)
        return fut

    # ───────────────────────────── helpers ─────────────────────────────

    def _raft(self) -> RaftNode:
        if self.raft is None:
            raise ReplicaStopped(self.replica_id)
        return self.raft

    def _running(self) -> bool:
        return self._driver is not None and not self.halted

    def _check_running(self) -> None:
        if not self._running():
            raise ReplicaStopped(self.replica_id)

    def _enqueue(self, event: Event) -> None:
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            raise ReplicaQueueFull(self.replica_id) from None

    def _term(self) -> int:
        return self.raft.term if self.raft else 0

    def _leader_hint(self) -> str | None:
        return self.raft.leader_id if self.raft else None

    def _read_reply(
        self,
        status: Literal["ok", "stale", "unserved", "not_leader"],
        applied: int,
        *,
        search: ShardSearchResult | None = None,
        get: GetResult | None = None,
    ) -> ReplicaRead:
        return ReplicaRead(
            status, self.replica_id, applied, self._leader_hint(), self._term(), search, get
        )

    async def _delay(self, op: Op, *, on_loop: bool) -> None:
        delay = self.faults.delay_for(self.shard, op)
        if delay is None:
            return
        if delay.mode == "async":
            await asyncio.sleep(delay.seconds)
        elif on_loop:
            time.sleep(delay.seconds)  # the whole node is slow (blocks the event loop)

    def _fatal(self, reason: str, exc: BaseException) -> None:
        self.halted = True
        self.ready = False
        self._log(
            logging.CRITICAL, "storage.fatal", f"fatal {reason} error: stopping", error=repr(exc)
        )
        self._on_fatal(reason, exc)

    def _fail_pending(self) -> None:
        unknown = DeadlineExceeded("replica stopped; outcome unknown")
        for fut in self._waiters.values():
            if not fut.done():
                fut.set_result(unknown)
        self._waiters.clear()
        self._inflight.clear()
        for waiting in self._fifo.values():
            for reply in waiting:
                if not reply.done():
                    reply.cancel()
        self._fifo.clear()
        for _, watcher in self._watchers:
            if not watcher.done():
                watcher.cancel()
        self._watchers.clear()

    def _log(self, level: int, event: str, msg: str, **fields: object) -> None:
        log.log(
            level,
            msg,
            extra={
                "event": event,
                "node_id": self.node_id,
                "incarnation": self.incarnation,
                "shard": self.shard,
                "replica_id": self.replica_id,
                "role": self.raft.role if self.raft else None,
                "term": self.raft.term if self.raft else None,
                "applied_seq": self.core.applied_seq,
                **fields,
            },
        )
