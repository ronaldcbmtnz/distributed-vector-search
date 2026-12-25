"""What the measuring machine did during a run (plan phase 3, §0, "anfitrión en calma").

The laptop of the measurements froze for seconds in its first minutes of load: a storm of ACPI
interrupts from its firmware. Every run records how many of those interrupts (SCI) arrived and what
the kernel warned about, so a run that the machine spoiled can be told from a failure of the system.
On a host without them (Windows, a virtual machine) the fields are null: unknown, not zero.
"""

from __future__ import annotations

import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

SCI = Path("/sys/firmware/acpi/interrupts/sci")
MAX_WARNINGS = 50


def read_sci(path: Path = SCI) -> int | None:
    """The ACPI interrupt count since boot (`  1234  EN enabled ...`), or None."""
    try:
        return int(path.read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def kernel_warnings(since_epoch: float) -> list[str] | None:
    """Kernel messages of level warning or worse since then, or None if they cannot be read."""
    command = ["journalctl", "-k", "-p", "warning", "--no-pager", "-o", "short-iso"]
    try:
        done = subprocess.run(
            [*command, "--since", f"@{int(since_epoch)}"], capture_output=True, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        return None
    text = done.stdout.decode("utf-8", errors="replace")
    lines = [line for line in text.splitlines() if line.strip()]
    if done.returncode != 0 and not lines:
        return None
    return [line for line in lines if not line.startswith("-- ")]  # journalctl's own notes


class HostWatch:
    """Start it before the run; `finish()` gives the record for run.json."""

    def __init__(
        self,
        sci: Callable[[], int | None] = read_sci,
        kernel: Callable[[float], list[str] | None] = kernel_warnings,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._sci, self._kernel, self._clock = sci, kernel, clock
        self._started, self._count = clock(), sci()

    def finish(self) -> dict[str, Any]:
        seconds = self._clock() - self._started
        count = self._sci()
        interrupts = None if count is None or self._count is None else count - self._count
        warnings = self._kernel(self._started)
        return {
            "seconds": round(seconds, 1),
            "acpi_interrupts": interrupts,
            "acpi_interrupts_per_s": round(interrupts / seconds, 2)
            if interrupts is not None and seconds > 0
            else None,
            "kernel_warnings": None if warnings is None else len(warnings),
            "kernel_warning_lines": (warnings or [])[:MAX_WARNINGS],
        }
