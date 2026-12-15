"""Phase-2 gateway entrypoint: `uvicorn dvs.api.main_native:app` (agreement A6). No Ray here.

Environment:
  DVS_CONFIG   path of the YAML configuration (required; it must have a `nodes` section)
  DVS_NODE_ID  the node this gateway runs on (for its logs: component gateway-<node>)
  DVS_RUN_DIR  if set, JSON logs go to $DVS_RUN_DIR/logs/

The gateway talks to the storage process of every node, not only to its own (A6).
"""

from __future__ import annotations

import os

from dvs.config import load_config
from dvs.native.gateway import build_app

app = build_app(load_config(), node_id=os.environ.get("DVS_NODE_ID") or None)
