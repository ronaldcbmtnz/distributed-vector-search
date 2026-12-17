"""RJ-01a: the SDK writers' histories pass the history checker against a live stub gateway."""

from __future__ import annotations

import json
import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import uvicorn

from experiments import history_checker, sdk_writers
from tools.stub_server.app import create_stub_app


@pytest.fixture
def stub_url() -> Iterator[str]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(create_stub_app(), host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "stub server did not start"
        time.sleep(0.02)
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    thread.join(timeout=10)


def test_writers_then_final_strong_reads_pass_the_checker(stub_url: str, tmp_path: Path) -> None:
    out = tmp_path / "run" / "client"
    stop = tmp_path / "stop"
    cfg = sdk_writers.WritersConfig(
        base_urls=("http://127.0.0.1:1", stub_url),  # the first one refuses: failover (J-12)
        api_key="dev-key-rw",
        out=out,
        run_id="t",
        clients=2,
        ids=5,
        duration_s=10.0,
        delete_ratio=0.2,
        timeout_s=2.0,
        stop_file=stop,
    )
    # a fault script ends the load phase this way. 3 s: on Windows a refused connection to
    # 127.0.0.1:1 takes ~2.1 s (SYN retries), so a shorter phase may confirm no write there
    timer = threading.Timer(3.0, stop.touch)
    timer.start()
    summary = sdk_writers.run_writers(cfg)
    timer.cancel()
    assert summary.load_s < 8.0 and summary.writes["ok"] > 10  # ended by the stop file
    assert summary.final_reads["failed"] == 0
    assert summary.final_reads["ok"] + summary.final_reads["not_found"] == summary.ids_touched
    files = sorted(out.glob("history-*.jsonl"))
    assert [f.name for f in files] == ["history-c00.jsonl", "history-c01.jsonl"]
    ops = [json.loads(line)["op"] for f in files for line in f.read_text().splitlines()]
    assert {"upsert", "delete", "get"} <= set(ops)
    report = history_checker.check_histories([out])
    assert report["ok"] and report["total_violations"] == 0, report
    assert report["reads"]["final"] == summary.ids_touched


def test_bad_arguments_exit_2(tmp_path: Path) -> None:
    assert sdk_writers.main(["--out", str(tmp_path), "--base-url", ""]) == 2
    assert (
        sdk_writers.main(["--out", str(tmp_path), "--base-url", "http://x", "--clients", "0"]) == 2
    )
