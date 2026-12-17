"""Phase 2 tests must run without Ray: hiding it must not skip `tests/integration/native`."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

COLLECT_WITHOUT_RAY = """
import sys
sys.modules["ray"] = None  # `import ray` now fails, as on a machine without Ray
import pytest
args = ["tests/integration", "-m", "native", "--collect-only", "-q", "-p", "no:cacheprovider"]
sys.exit(pytest.main(args))
"""


def test_native_integration_tests_are_collected_without_ray() -> None:
    out = subprocess.run(
        [sys.executable, "-c", COLLECT_WITHOUT_RAY],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-2000:]
    assert "test_five_processes.py::" in out.stdout
    assert "test_crash_recovery.py::" in out.stdout
    assert "test_ray_semantics.py" not in out.stdout  # phase 1: ignored without Ray
