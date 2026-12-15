"""R-11b: `python -m dvs.native.node` as a real process (agreement A6).

It starts, answers Status, and stops cleanly on SIGTERM; it refuses to start with an unknown
DVS_NODE_ID or a corrupt log (exit codes documented in dvs/native/node/__main__.py).
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import grpc
import pytest
import yaml

from dvs.native import codec
from dvs.native.persistence.api import RaftEntry
from dvs.native.persistence.file_store import encode_record
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from tests.unit.native.node.test_node_grpc import make_config

ROOT = Path(__file__).resolve().parents[4]

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")


def write_config(tmp_path: Path) -> tuple[Path, str]:
    config = make_config()
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")
    return path, config.nodes[0].storage


def run_node(tmp_path: Path, config: Path, node_id: str) -> subprocess.Popen[str]:
    env = {
        **os.environ,
        "DVS_CONFIG": str(config),
        "DVS_NODE_ID": node_id,
        "DVS_DATA_DIR": str(tmp_path / "data"),
        "DVS_RUN_DIR": str(tmp_path / "run"),
    }
    env.pop("PYTHONPATH", None)
    return subprocess.Popen(
        [sys.executable, "-m", "dvs.native.node"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def status_of(address: str, timeout_s: float = 20.0) -> codec.NodeStatus:
    end = time.monotonic() + timeout_s
    with grpc.insecure_channel(address) as channel:
        stub = pb_grpc.ShardNodeStub(channel)
        while True:
            try:
                return codec.decode_status_reply(
                    stub.Status(codec.encode_status_request(), timeout=1.0)
                )
            except grpc.RpcError:
                if time.monotonic() > end:
                    raise
                time.sleep(0.1)


def test_starts_answers_status_and_stops_cleanly_on_sigterm(tmp_path: Path) -> None:
    config, address = write_config(tmp_path)
    proc = run_node(tmp_path, config, "n1")
    try:
        status = status_of(address)
        assert status.node_id == "n1" and status.pid == proc.pid
        assert [r.replica_id for r in status.replicas] == ["s0/n1", "s1/n1"]
        assert all(not r.ready for r in status.replicas)  # alone: no leader, never ready
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    assert (tmp_path / "data" / "s0" / "raft.log").exists()  # A1 layout
    logs = list((tmp_path / "run" / "logs").glob("storage-n1-*.jsonl"))
    text = logs[0].read_text(encoding="utf-8")
    assert '"storage.started"' in text and '"storage.stopped"' in text


def test_an_unknown_node_id_does_not_start(tmp_path: Path) -> None:
    config, _ = write_config(tmp_path)
    proc = run_node(tmp_path, config, "n9")
    _, err = proc.communicate(timeout=20)
    assert proc.returncode == 2 and "unknown node_id" in err


def test_a_corrupt_log_does_not_start(tmp_path: Path) -> None:
    config, _ = write_config(tmp_path)
    shard = tmp_path / "data" / "s1"
    shard.mkdir(parents=True)
    good = [encode_record(RaftEntry(i, 1, b"")) for i in (1, 2, 3)]
    damaged = bytearray(good[1])
    damaged[-1] ^= 0xFF  # a damaged record WITH a valid one after it: not a torn tail
    (shard / "raft.log").write_bytes(good[0] + bytes(damaged) + good[2])
    proc = run_node(tmp_path, config, "n1")
    _, err = proc.communicate(timeout=20)
    assert proc.returncode == 3 and "corrupt log" in err
