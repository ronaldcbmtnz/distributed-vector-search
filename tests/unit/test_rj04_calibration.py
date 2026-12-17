"""RJ-04: the pure parts of experiments/rj04_calibration.py (variants, windows, statistics)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from dvs.config import load_config
from experiments import rj04_calibration as cal


def test_a_variant_changes_only_what_is_set_and_mounts_it_on_every_node(tmp_path: Path) -> None:
    paths = cal.write_variant(
        tmp_path, ["gateway.status_poll_ms=1000", "raft.election_timeout_ms=[1500, 3000]"]
    )
    variant, deployed = load_config(paths["config"]), load_config(cal.DEPLOYED)
    assert variant.gateway.status_poll_ms == 1000
    assert variant.raft.election_timeout_ms == (1500, 3000)
    assert variant.timeouts_ms == deployed.timeouts_ms and variant.nodes == deployed.nodes
    override = yaml.safe_load(paths["compose"].read_text(encoding="utf-8"))
    for node in cal.NODES:
        mounts = override["services"][node]["volumes"]
        assert f"{paths['config']}:/workspace/deploy/native/config.native.yaml:ro" in mounts


@pytest.mark.parametrize("bad", ["gateway.status_pol_ms=1", "gatway.status_poll_ms=1", "x"])
def test_a_typo_in_a_setting_is_refused(tmp_path: Path, bad: str) -> None:
    with pytest.raises((KeyError, ValueError)):
        cal.write_variant(tmp_path, [bad])


def test_events_are_counted_only_inside_the_window(tmp_path: Path) -> None:
    lines = [
        {"event": "raft.election_started", "mono": 9.0},
        {"event": "raft.election_started", "mono": 10.5},
        {"event": "search.hedge", "mono": 11.0},
        {"event": "write.committed", "mono": 11.0},
        {"event": "raft.election_started", "mono": 12.5},
    ]
    (tmp_path / "storage-n1-7.jsonl").write_text(
        "\n".join(json.dumps(x) for x in lines) + "\nnot json\n", encoding="utf-8"
    )
    counted = cal.count_events(tmp_path, 10.0, 12.0)
    assert counted["total"]["raft.election_started"] == 1
    assert counted["total"]["search.hedge"] == 1
    assert "write.committed" not in counted["total"]
    assert counted["by_process"] == {"storage-n1": {"raft.election_started": 1, "search.hedge": 1}}


def test_elections_between_two_status_reads_ignore_restarted_counters() -> None:
    before = {"s0/n1": 3, "s1/n1": 0, "s0/n2": 1}
    after = {"s0/n1": 4, "s1/n1": 0, "s0/n2": 0}  # n2 restarted: its counter went back
    assert cal.elections_between(before, after) == 1


def test_search_stats_use_answered_searches_for_rates_and_latency() -> None:
    rows = [
        {"latency_ms": 10.0, "outcome": "ok"},
        {"latency_ms": 20.0, "outcome": "ok"},
        {"latency_ms": 450.0, "outcome": "partial", "coverage": 0.5},
        {"latency_ms": 5000.0, "outcome": "error:unavailable"},
    ]
    stats = cal.search_stats(rows, duration_s=2.0)
    assert stats["searches"] == 4 and stats["per_second"] == 1.5
    assert stats["full_per_second"] == 1.25  # the partial search did half of the work
    assert stats["partial_pct"] == pytest.approx(33.33)
    assert stats["over_deadline_g8"] == 1 and stats["max_ms"] == 450.0


def test_write_stats_take_only_confirmed_writes_for_latency() -> None:
    histories = [
        {"op": "upsert", "outcome": "ok", "t_inv_mono": 1.0, "t_resp_mono": 1.01},
        {"op": "delete", "outcome": "ok", "t_inv_mono": 2.0, "t_resp_mono": 2.03},
        {"op": "upsert", "outcome": "timeout", "t_inv_mono": 3.0, "t_resp_mono": None},
        {"op": "get", "outcome": "ok", "t_inv_mono": 4.0, "t_resp_mono": 9.0},
    ]
    stats = cal.write_stats(histories)
    assert stats["writes"] == {"ok": 2, "timeout": 1}
    assert stats["max_ms"] == pytest.approx(30.0)
