"""J-04: phase 2 configuration (agreement A2): loading, ticks for RaftConfig and rejections."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from dvs.config import Config, RaftCfg, load_config
from dvs.native.raft.config import RaftConfig

ROOT = Path(__file__).resolve().parents[2]
NATIVE = ROOT / "deploy" / "native" / "config.native.yaml"
RAY = ROOT / "deploy" / "ray" / "config.ray.yaml"
NODES = [
    {"node_id": f"n{i}", "storage": f"n{i}:7000", "gateway": f"n{i}:8080"} for i in range(1, 6)
]


def _native(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "collections": [{"name": "demo", "dim": 4, "metric": "l2"}],
        "cluster": {"replication_factor": 5},
        "nodes": NODES,
    }
    base.update(overrides)
    return base


def _ceil(a: int, b: int) -> int:
    return -(-a // b)


def test_native_example_loads_with_the_a2_values() -> None:
    cfg = load_config(NATIVE)
    assert cfg.node_ids == ("n1", "n2", "n3", "n4", "n5")
    assert (cfg.cluster.num_shards, cfg.cluster.replication_factor, cfg.cluster.quorum) == (8, 5, 3)
    assert cfg.raft.raft_ticks() == (2, (20, 40))
    assert cfg.storage.fsync and cfg.storage.data_dir == "/data"
    assert (cfg.node.command_queue, cfg.gateway.status_poll_ms, cfg.gateway.leader_retry) == (
        1000,
        500,
        1,
    )


#: Phase 1 timeouts that the calibration (RJ-04) sets apart for phase 2, and why (agreement A2).
CALIBRATED_FOR_PHASE_2 = {
    "map_cache_ttl": "the phase 2 map is an in-memory read of the leader tracker",
}


def test_native_example_keeps_the_phase_1_sections() -> None:
    native, ray = load_config(NATIVE), load_config(RAY)
    shared = ("limits", "admission", "collections", "api_keys", "fault_injection")
    for section in shared:
        assert getattr(native, section) == getattr(ray, section), section
    calibrated = set(CALIBRATED_FOR_PHASE_2)
    assert native.timeouts_ms.model_dump(exclude=calibrated) == ray.timeouts_ms.model_dump(
        exclude=calibrated
    )


def test_local_file_equals_the_deployed_one_but_for_addresses_and_data_dir() -> None:
    native, local = load_config(NATIVE), load_config(NATIVE.with_name("config.local.yaml"))
    assert native.model_dump(exclude={"nodes", "storage"}) == local.model_dump(
        exclude={"nodes", "storage"}
    )
    assert native.storage.model_dump(exclude={"data_dir"}) == local.storage.model_dump(
        exclude={"data_dir"}
    )


def test_phase_2_gateway_reads_the_leaders_without_a_cached_copy() -> None:
    cfg = load_config(NATIVE)
    assert cfg.timeouts_ms.map_cache_ttl == 0
    assert cfg.gateway.status_poll_ms <= 500


def test_phase_1_files_still_validate_without_nodes() -> None:
    cfg = load_config(RAY)
    assert cfg.nodes == [] and cfg.node_ids == ()
    assert cfg.raft == RaftCfg()  # phase 2 sections just take their defaults


def test_ticks_build_the_raft_config_of_every_node() -> None:
    cfg = load_config(NATIVE)
    heartbeat, election = cfg.raft.raft_ticks()
    for node_id in cfg.node_ids:
        raft = RaftConfig(
            node_id=node_id,
            peers=cfg.peers_of(node_id),
            heartbeat_ticks=heartbeat,
            election_ticks=election,
            max_entries_per_append=cfg.raft.max_entries_per_append,
            max_uncommitted=cfg.raft.max_uncommitted,
        )
        assert raft.members == cfg.node_ids and raft.quorum == cfg.cluster.quorum


def test_raft_ticks_round_up() -> None:
    raft = RaftCfg(tick_ms=30, heartbeat_ms=100, election_timeout_ms=(1000, 2000))
    assert raft.raft_ticks() == (4, (34, 67))


@given(st.integers(1, 200), st.integers(1, 3000), st.integers(1, 6000), st.integers(1, 6000))
def test_accepted_exactly_when_raft_config_accepts_the_ticks(
    tick: int, heartbeat: int, lo: int, hi: int
) -> None:
    try:
        RaftCfg(tick_ms=tick, heartbeat_ms=heartbeat, election_timeout_ms=(lo, hi))
        config_ok = True
    except ValidationError:
        config_ok = False
    ticks = (_ceil(lo, tick), _ceil(hi, tick))
    try:
        RaftConfig("n1", ("n2",), heartbeat_ticks=_ceil(heartbeat, tick), election_ticks=ticks)
        core_ok = True
    except ValueError:
        core_ok = False
    assert config_ok == core_ok


def test_data_dir_can_come_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("DVS_DATA_DIR", str(tmp_path))
    assert load_config(NATIVE).storage.data_dir == str(tmp_path)


def test_node_lookup() -> None:
    cfg = load_config(NATIVE)
    assert cfg.node_by_id("n3").storage == "n3:7000"
    assert cfg.peers_of("n1") == ("n2", "n3", "n4", "n5")
    with pytest.raises(ValueError, match="unknown node_id"):
        cfg.node_by_id("n9")


def test_a_local_cluster_on_one_host_is_valid() -> None:
    local = [
        {"node_id": f"n{i}", "storage": f"127.0.0.1:{7000 + i}", "gateway": f"[::1]:{8080 + i}"}
        for i in range(1, 6)
    ]
    cfg = Config.model_validate(_native(nodes=local, cluster={"replication_factor": 5}))
    assert cfg.node_by_id("n2").gateway == "[::1]:8082"


def test_majority_write_quorum_is_accepted() -> None:
    cfg = Config.model_validate(_native(cluster={"replication_factor": 5, "write_quorum": 3}))
    assert cfg.cluster.quorum == 3


def _node(i: int, **changes: str) -> dict[str, str]:
    return {**NODES[i], **changes}


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"nodes": [*NODES[:4], _node(4, node_id="n1")]}, "duplicate node_id"),
        ({"nodes": [*NODES[:4], _node(4, storage="n1:7000")]}, "share an address"),
        ({"cluster": {"replication_factor": 3}}, "must equal the number of nodes"),
        ({"cluster": {"replication_factor": 5, "write_quorum": 2}}, "write_quorum must be null"),
        ({"nodes": [_node(0, node_id="n/1"), *NODES[1:]]}, "node_id must match"),
        ({"nodes": [_node(0, storage="n1"), *NODES[1:]]}, "address must be host:port"),
        ({"nodes": [_node(0, storage="n1:0"), *NODES[1:]]}, "address must be host:port"),
        ({"nodes": [_node(0, gateway="n1:70000"), *NODES[1:]]}, "address must be host:port"),
        ({"nodes": [_node(0, gateway="n1:http"), *NODES[1:]]}, "address must be host:port"),
        ({"nodes": [_node(0, storage=":7000"), *NODES[1:]]}, "address must be host:port"),
        (
            {"raft": {"tick_ms": 50, "heartbeat_ms": 120, "election_timeout_ms": [130, 2000]}},
            "not below the election minimum",
        ),
        ({"raft": {"election_timeout_ms": [1010, 1020]}}, "minimum must be below the maximum"),
        ({"raft": {"election_timeout_ms": [2000, 1000]}}, "minimum must be below the maximum"),
        ({"raft": {"tick_ms": 0}}, "tick_ms"),
        ({"raft": {"max_entries_per_append": 0}}, "max_entries_per_append"),
        ({"raft": {"heartbeat": 100}}, "heartbeat"),
        ({"storage": {"data_dir": ""}}, "data_dir"),
        ({"node": {"command_queue": 0}}, "command_queue"),
        ({"gateway": {"leader_retry": -1}}, "leader_retry"),
    ],
)
def test_rejects_incoherent_native_config(overrides: dict[str, Any], error: str) -> None:
    with pytest.raises(ValidationError, match=error):
        Config.model_validate(_native(**overrides))
