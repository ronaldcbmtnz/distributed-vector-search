"""Client of a storage node's Admin service (agreement A9): `python -m dvs.native.faults`.

Slows down operations of the node's replicas, or clears every fault hook. The fault injector
runs it inside a node's container (`docker compose exec nX python -m dvs.native.faults ...`), so
the default address is the node's own storage port. The node only accepts it when
`fault_injection.enabled` is set in the configuration.

    python -m dvs.native.faults delay --ms 500 [--shards 0 1] [--ops search write] [--mode async]
    python -m dvs.native.faults clear

Exit code: 0 done, 1 refused by the node, 2 the node could not be reached.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

import grpc

from dvs.native.codec import VERSION
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc

STORAGE = "127.0.0.1:7000"  # A1: storage port inside a node's container
OPS = ("search", "get", "write", "append", "vote")


class AdminError(Exception):
    """The node refused the request (for example, fault injection disabled)."""


def inject_delay(
    address: str,
    ms: int,
    *,
    shards: Sequence[int] = (),
    ops: Sequence[str] = (),
    mode: str = "async",
    timeout_s: float = 5.0,
) -> str:
    """Delay `ops` (all if empty) of `shards` (all if empty) of the node at `address`."""
    request = pb.DelayRequest(version=VERSION, shards=list(shards), ops=list(ops), ms=ms, mode=mode)
    return _call(address, "InjectDelay", request, timeout_s)


def clear_faults(address: str, *, timeout_s: float = 5.0) -> str:
    """Remove every delay and dropped peer of the node at `address`."""
    return _call(address, "ClearFaults", pb.ClearRequest(version=VERSION), timeout_s)


def _call(address: str, method: str, request: object, timeout_s: float) -> str:
    with grpc.insecure_channel(address) as channel:
        reply = getattr(pb_grpc.AdminStub(channel), method)(request, timeout=timeout_s)
    if not reply.ok:
        raise AdminError(reply.message or f"{method} refused")
    return str(reply.message)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Admin client of one storage node (A9).")
    parser.add_argument("--address", default=STORAGE, help=f"storage address (default {STORAGE})")
    sub = parser.add_subparsers(dest="command", required=True)
    delay = sub.add_parser("delay", help="slow down operations of this node's replicas")
    delay.add_argument("--ms", type=int, required=True, help="delay per operation, milliseconds")
    delay.add_argument("--shards", type=int, nargs="*", default=[], help="shards (default all)")
    delay.add_argument("--ops", nargs="*", choices=OPS, default=[], help="operations (all)")
    delay.add_argument("--mode", choices=("async", "block"), default="async")
    sub.add_parser("clear", help="remove every fault hook of this node")
    args = parser.parse_args(argv)
    if args.command == "delay" and not 0 < args.ms <= 60_000:
        parser.error("--ms must be between 1 and 60000")
    try:
        if args.command == "delay":
            message = inject_delay(
                args.address, args.ms, shards=args.shards, ops=args.ops, mode=args.mode
            )
        else:
            message = clear_faults(args.address)
    except AdminError as e:
        print(f"refused: {e}", file=sys.stderr)
        return 1
    except grpc.RpcError as e:
        code = e.code().name if isinstance(e, grpc.Call) else type(e).__name__
        print(f"node {args.address} unreachable: {code}", file=sys.stderr)
        return 2
    print(message)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
