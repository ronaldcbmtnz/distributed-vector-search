"""PeerBus over gRPC: how a storage node sends Raft requests to its peers (task R-11a, plan 004).

`ShardReplica` hands every Raft request (VoteRequest, AppendRequest) to `send`, which is
fire-and-forget: one task per request calls the peer's `Raft` service (agreement A3) with the
deadline `raft.rpc_timeout_ms`, and the reply goes back to the replica of that shard through
`on_raft_reply`. A failed or late call is a lost message, which Raft already tolerates: the
leader retransmits on its next heartbeat, a candidate on its next election (REQ-4.4).

- One gRPC channel per peer, created on first use and reused by the S replicas of this node.
- Replies never travel through here: this node's replies to its peers' requests are the return
  value of its own `Raft` servicer (node/server.py).
- At most `max_in_flight` requests per peer are pending; more are dropped at once (D13: every
  queue is bounded). A dead peer fails fast (UNAVAILABLE) or by deadline, so this rarely fills.
- Every call names its destination (metadata `dvs-to`, A3). A node that is not the destination
  refuses it (FAILED_PRECONDITION): the peer's name resolved to another node's address, as when
  Docker restarts two containers and gives each the other's old IP. The channel is then dropped
  and made again, which resolves the name again. Without this, a reply of n1 was counted as n2's.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import grpc

from dvs.native import codec
from dvs.native.codec import CodecError
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from dvs.native.raft.messages import AppendReply, AppendRequest, Message, VoteReply, VoteRequest
from dvs.native.transport import CHANNEL_OPTIONS

if TYPE_CHECKING:
    from dvs.native.replica import ShardReplica

log = logging.getLogger("dvs.storage")


class GrpcPeerBus:
    """Raft requests of this node's replicas to the peers `peers` (node_id → storage address)."""

    def __init__(
        self, peers: Mapping[str, str], *, rpc_timeout_s: float, max_in_flight: int = 1024
    ) -> None:
        if rpc_timeout_s <= 0 or max_in_flight < 1:
            raise ValueError("rpc_timeout_s must be > 0 and max_in_flight >= 1")
        self._addresses = dict(peers)
        self.rpc_timeout_s = rpc_timeout_s
        self.max_in_flight = max_in_flight
        self._replicas: dict[int, ShardReplica] = {}
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, Any] = {}  # one RaftStub per peer
        self._tasks: set[asyncio.Task[None]] = set()
        self._in_flight: Counter[str] = Counter()
        self.sent: Counter[str] = Counter()
        self.failed: Counter[str] = Counter()  # RPC error, deadline or unreadable reply
        self.dropped: Counter[str] = Counter()  # over max_in_flight: never sent
        self.misaddressed: Counter[str] = Counter()  # answered by another node (stale address)
        self._streak: dict[str, int] = {}  # consecutive failures per peer (for the logs)

    def register(self, replica: ShardReplica) -> None:
        self._replicas[replica.shard] = replica

    # ───────────────────────────── PeerBus ─────────────────────────────

    def send(self, shard: int, msg: Message) -> None:
        body = msg.body
        if not isinstance(body, VoteRequest | AppendRequest) or msg.dst not in self._addresses:
            return
        if self._in_flight[msg.dst] >= self.max_in_flight:
            self.dropped[msg.dst] += 1
            if self.dropped[msg.dst] == 1 or self.dropped[msg.dst] % 1000 == 0:
                log.warning(
                    "too many raft rpcs in flight to the peer: dropping",
                    extra={
                        "event": "raft.peer_backlog",
                        "peer": msg.dst,
                        "dropped": self.dropped[msg.dst],
                    },
                )
            return
        self._in_flight[msg.dst] += 1
        self.sent[msg.dst] += 1
        task = asyncio.get_running_loop().create_task(self._call(shard, msg.dst, body))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def close(self) -> None:
        tasks, self._tasks = self._tasks, set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        channels, self._channels, self._stubs = self._channels, {}, {}
        for channel in channels.values():
            await channel.close()

    @property
    def in_flight(self) -> int:
        return len(self._tasks)

    # ───────────────────────────── internals ─────────────────────────────

    async def _call(self, shard: int, peer: str, body: VoteRequest | AppendRequest) -> None:
        reply: VoteReply | AppendReply
        to = ((codec.DESTINATION_HEADER, peer),)
        try:
            stub = self._stub(peer)
            if isinstance(body, VoteRequest):
                raw = await stub.RequestVote(
                    codec.encode_vote_request(shard, body), timeout=self.rpc_timeout_s, metadata=to
                )
                reply = codec.decode_vote_reply(raw)
            else:
                raw = await stub.AppendEntries(
                    codec.encode_append_request(shard, body),
                    timeout=self.rpc_timeout_s,
                    metadata=to,
                )
                reply = codec.decode_append_reply(raw)
        except (grpc.aio.AioRpcError, CodecError) as e:
            self._failed(peer, shard, e)
            if (
                isinstance(e, grpc.aio.AioRpcError)
                and e.code() == grpc.StatusCode.FAILED_PRECONDITION
            ):
                await self._reset(peer, e)
            return
        finally:
            self._in_flight[peer] -= 1
        streak = self._streak.pop(peer, 0)
        if streak:
            log.info(
                "raft rpcs to the peer work again",
                extra={"event": "raft.peer_recovered", "peer": peer, "failed": streak},
            )
        replica = self._replicas.get(shard)
        if replica is not None:
            replica.on_raft_reply(peer, reply)

    def _stub(self, peer: str) -> Any:
        stub = self._stubs.get(peer)
        if stub is None:
            channel = grpc.aio.insecure_channel(self._addresses[peer], options=CHANNEL_OPTIONS)
            self._channels[peer] = channel
            stub = self._stubs[peer] = pb_grpc.RaftStub(channel)
        return stub

    async def _reset(self, peer: str, error: grpc.aio.AioRpcError) -> None:
        """`peer`'s address now reaches another node: drop the channel, so the next call makes a
        new one and resolves the name again (A3, `codec.DESTINATION_HEADER`)."""
        self.misaddressed[peer] += 1
        channel = self._channels.pop(peer, None)
        self._stubs.pop(peer, None)
        log.warning(
            "the peer's address reached another node: reconnecting",
            extra={"event": "raft.peer_misaddressed", "peer": peer, "detail": error.details()},
        )
        if channel is not None:
            await channel.close()

    def _failed(self, peer: str, shard: int, error: Exception) -> None:
        """A lost message. Logged once per streak of failures to that peer (and its end in
        `_call`), so a dead or slow peer is visible without one line per heartbeat."""
        self.failed[peer] += 1
        reason = error.code().name if isinstance(error, grpc.aio.AioRpcError) else "codec"
        self._streak[peer] = self._streak.get(peer, 0) + 1
        if self._streak[peer] == 1:
            log.info(
                "raft rpcs to the peer fail (lost messages)",
                extra={
                    "event": "raft.peer_unreachable",
                    "peer": peer,
                    "shard": shard,
                    "reason": reason,
                },
            )
