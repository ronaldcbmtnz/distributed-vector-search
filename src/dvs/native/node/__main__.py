"""Storage process of a node: `python -m dvs.native.node` (agreement A6, task R-11b).

Environment:
  DVS_CONFIG    path of the YAML configuration (required; it must have a `nodes` section)
  DVS_NODE_ID   this node, one of the configured `nodes` (required)
  DVS_DATA_DIR  optional: replaces `storage.data_dir`
  DVS_RUN_DIR   optional: JSON logs also go to $DVS_RUN_DIR/logs/storage-<node>-<pid>.jsonl

Exit codes:
  0   stopped by SIGTERM / SIGINT
  2   configuration error (missing or invalid file, unknown DVS_NODE_ID)
  3   a replica's log is corrupt: the node does not start (never empty: an empty replica votes)
  70  fatal disk / fsync error while running (C4-1): a crash for the rest of the system
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys

from dvs.config import Config, load_config
from dvs.native.node.process import NodeProcess
from dvs.native.persistence.file_store import CorruptLogError
from dvs.obs import setup_logging

EXIT_CONFIG = 2
EXIT_CORRUPT = 3

log = logging.getLogger("dvs.storage")


async def serve(config: Config, node_id: str) -> None:
    node = NodeProcess(config, node_id)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await node.start()
    try:
        await stop.wait()
    finally:
        await node.stop()


def main() -> int:
    node_id = os.environ.get("DVS_NODE_ID", "").strip()
    try:
        if not node_id:
            raise ValueError("DVS_NODE_ID is not set")
        config = load_config()
        if not config.nodes:
            raise ValueError("the configuration has no `nodes` section (phase 2)")
        config.node_by_id(node_id)
    except (ValueError, OSError) as e:  # pydantic's ValidationError is a ValueError
        print(f"dvs.native.node: configuration error: {e}", file=sys.stderr)
        return EXIT_CONFIG
    setup_logging(f"storage-{node_id}")
    try:
        asyncio.run(serve(config, node_id))
    except CorruptLogError as e:
        log.critical(
            "corrupt log: the node does not start",
            extra={"event": "storage.corrupt", "node_id": node_id, "error": str(e)},
        )
        print(f"dvs.native.node: corrupt log, not starting: {e}", file=sys.stderr)
        return EXIT_CORRUPT
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
