"""The phase 2 gateway, assembled (task J-11): the same REST API on top of gRPC.

`create_app` (the API of phase 1) and `CoordinatorBackend` (the coordinator of phase 1) are
reused unchanged; only what is underneath changes: the gRPC transport (J-09) and the leader
tracker with its Status poller (J-10). `dvs.api.main_native` is the uvicorn entry point.

- /v1/health (agreement A6): 200 only if, by the latest poll, every shard has a ready replica.
- /v1/admin/status (agreement A7): the phase 1 fields, the Raft fields of every replica and the
  list of nodes with whether they answered the latest poll.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from dvs.api.app import create_app
from dvs.config import Config
from dvs.coordinator.backend import CoordinatorBackend
from dvs.native.leaders import LeaderPoller, LeaderTracker
from dvs.native.transport import GrpcShardTransport
from dvs.obs import setup_logging

log = logging.getLogger("dvs.gateway")


def build_app(
    config: Config, *, node_id: str | None = None, configure_logging: bool = True
) -> FastAPI:
    """The native gateway of `config` (`node_id`: the node it runs on, for its logs)."""
    if not config.nodes:
        raise ValueError("the configuration has no `nodes` section (phase 2)")
    t = config.timeouts_ms
    pollers: list[LeaderPoller] = []  # the running one, once the app has started

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if configure_logging:
            setup_logging(f"gateway-{node_id}" if node_id else "gateway")
        tracker = LeaderTracker(config.node_ids, config.cluster.num_shards)
        transport = GrpcShardTransport(
            {n.node_id: n.storage for n in config.nodes}, tracker, write_timeout_s=t.write / 1000
        )
        poller = LeaderPoller(tracker, transport, interval_s=config.gateway.status_poll_ms / 1000)
        await poller.poll_once()  # a first picture of the leaders before serving
        polling = asyncio.create_task(poller.run(), name="leader-poller")
        pollers.append(poller)
        app.state.backend = CoordinatorBackend(
            transport,
            attempt_s=t.attempt / 1000,
            write_timeout_s=t.write / 1000,
            suspect_ttl_s=t.suspect_ttl / 1000,
            map_ttl_s=t.map_cache_ttl / 1000,
            leader_retries=config.gateway.leader_retry,
        )
        log.info(
            "gateway ready",
            extra={
                "event": "gateway.ready",  # agreement A8
                "node_id": node_id,
                "shards": config.cluster.num_shards,
                "nodes": list(config.node_ids),
            },
        )
        try:
            yield
        finally:
            app.state.backend = None
            pollers.clear()
            polling.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await polling
            await transport.close()

    def every_shard_ready() -> bool:
        return bool(pollers) and pollers[0].every_shard_has_a_ready_replica()

    def nodes_report() -> list[dict[str, Any]]:
        if not pollers:
            return []
        return [
            {
                "node_id": node,
                "pid": status.pid if status else None,
                "incarnation": status.incarnation if status else None,
                "reachable": status is not None,
            }
            for node, status in pollers[0].last.items()
        ]

    return create_app(
        config, lifespan=lifespan, health_check=every_shard_ready, nodes_report=nodes_report
    )
