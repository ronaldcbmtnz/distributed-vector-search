"""Run the fake storage cluster: `python -m tools.fake_cluster [--node-id nX]`.

All the nodes of the configuration in this process (local runs: `make run-native-fake`), or only
one of them with `--node-id` or DVS_NODE_ID (one container of the Compose: it listens on every
interface). The configuration comes from `--config` or DVS_CONFIG.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os

from dvs.config import load_config
from tools.fake_cluster.cluster import from_config


async def _run(config_path: str | None, node_id: str | None) -> None:
    cluster = from_config(load_config(config_path), node_id=node_id)
    await cluster.start(listen_all=node_id is not None)
    try:
        for node in cluster.served:
            print(f"fake storage {node} listening on {cluster.address(node)}", flush=True)
        leaders = ", ".join(f"s{s}->{cluster.leader(s)}" for s in range(cluster.num_shards))
        print(f"leaders: {leaders}", flush=True)
        await asyncio.Event().wait()  # until interrupted
    finally:
        await cluster.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Fake phase 2 storage cluster (no Raft).")
    parser.add_argument("--config", help="configuration YAML (default: DVS_CONFIG)")
    parser.add_argument("--node-id", help="serve only this node (default: DVS_NODE_ID, or all)")
    args = parser.parse_args(argv)
    node_id = args.node_id or os.environ.get("DVS_NODE_ID") or None
    with contextlib.suppress(KeyboardInterrupt):  # Ctrl+C stops it
        asyncio.run(_run(args.config, node_id))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
