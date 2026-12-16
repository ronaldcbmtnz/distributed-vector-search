"""Health probe of ONE node, for the container healthcheck: `python -m dvs.native.probe`.

Healthy when this node's storage answers `Status` and its gateway answers HTTP. Any HTTP status
counts: `/v1/health` returns 503 when some shard of the whole CLUSTER has no ready replica, which
says nothing about this node. Cluster readiness is checked apart (`make up-native`).

Exit code: 0 healthy, 1 not (the reasons go to stderr).
"""

from __future__ import annotations

import argparse
import sys
import urllib.error
import urllib.request

import grpc

from dvs.native import codec
from dvs.native.codec import CodecError
from dvs.native.proto import internal_pb2_grpc as pb_grpc

STORAGE = "127.0.0.1:7000"  # A1: storage gRPC port inside the container
GATEWAY = "http://127.0.0.1:8080/v1/health"  # A1: gateway HTTP port inside the container


def storage_problem(address: str, timeout_s: float) -> str | None:
    """None if the storage process at `address` answers Status; else why not."""
    with grpc.insecure_channel(address) as channel:
        try:
            reply = pb_grpc.ShardNodeStub(channel).Status(
                codec.encode_status_request(), timeout=timeout_s
            )
            codec.decode_status_reply(reply)
        except grpc.RpcError as e:
            code = e.code().name if isinstance(e, grpc.Call) else type(e).__name__
            return f"storage {address}: {code}"
        except CodecError as e:
            return f"storage {address}: unreadable Status reply: {e}"
    return None


def gateway_problem(url: str, timeout_s: float) -> str | None:
    """None if the gateway at `url` answers HTTP at all; else why not."""
    try:
        with urllib.request.urlopen(url, timeout=timeout_s):
            return None
    except urllib.error.HTTPError:
        return None  # it answered: an error status describes the cluster, not this process
    except (urllib.error.URLError, OSError) as e:
        return f"gateway {url}: {e}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Health probe of one native node.")
    parser.add_argument("--storage", default=STORAGE, help=f"storage address (default {STORAGE})")
    parser.add_argument("--gateway", default=GATEWAY, help=f"gateway URL (default {GATEWAY})")
    parser.add_argument("--timeout", type=float, default=2.0, help="seconds per check")
    args = parser.parse_args(argv)
    problems = [
        p
        for p in (
            storage_problem(args.storage, args.timeout),
            gateway_problem(args.gateway, args.timeout),
        )
        if p is not None
    ]
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
