"""Raft messages between members of one group. Feature 004 maps them to protobuf (agreement A3).

`pre_vote` marks the pre-vote round (REQ-1.8): it never changes the receiver's term or vote.
`read_ctx` identifies a ReadIndex round (REQ-5.1): followers echo it in their reply, so the
leader knows the reply came after the round started.
"""

from __future__ import annotations

from dataclasses import dataclass

from dvs.native.persistence.api import RaftEntry


@dataclass(frozen=True, slots=True)
class VoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int
    pre_vote: bool = False


@dataclass(frozen=True, slots=True)
class VoteReply:
    term: int
    vote_granted: bool
    pre_vote: bool = False


@dataclass(frozen=True, slots=True)
class AppendRequest:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple[RaftEntry, ...]
    leader_commit: int
    read_ctx: int = 0


@dataclass(frozen=True, slots=True)
class AppendReply:
    term: int
    success: bool
    match_index: int = 0  # success: last index known to match the leader
    conflict_index: int = 0  # failure: hint to move next_index back fast (REQ-3.4)
    conflict_term: int = 0
    read_ctx: int = 0


Body = VoteRequest | VoteReply | AppendRequest | AppendReply


@dataclass(frozen=True, slots=True)
class Message:
    src: str
    dst: str
    body: Body
