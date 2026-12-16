"""Readiness of the whole native cluster, run inside a node container by `make up-native`.

Each container's healthcheck only looks at its own node (dvs.native.probe). This waits until
EVERY gateway of the configuration answers /v1/health with 200, which means it sees a ready
replica of every shard, and checks that Ray cannot be imported in the image.

Exit code: 0 ready, 1 not ready in time (or Ray found).
"""

from __future__ import annotations

import argparse
import importlib.util
import sys
import time
import urllib.error
import urllib.request

from dvs.config import load_config


def healthy(url: str, timeout_s: float) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=timeout_s) as response:
            return bool(response.status == 200)
    except (urllib.error.URLError, OSError):
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    parser.add_argument("--timeout", type=float, default=180.0, help="seconds to wait in total")
    args = parser.parse_args(argv)

    if importlib.util.find_spec("ray") is not None:
        print("Ray is installed in the image: phase 2 must run without it", file=sys.stderr)
        return 1
    urls = {n.node_id: f"http://{n.gateway}/v1/health" for n in load_config().nodes}
    pending = dict(urls)
    deadline = time.monotonic() + args.timeout
    while pending and time.monotonic() < deadline:
        pending = {node: url for node, url in pending.items() if not healthy(url, 2.0)}
        if pending:
            time.sleep(1.0)
    if pending:
        print(f"gateways not ready after {args.timeout:.0f} s: {sorted(pending)}", file=sys.stderr)
        return 1
    print(f"cluster ready: {len(urls)} gateways see a ready replica of every shard; no Ray")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
