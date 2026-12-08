"""Keep the Windows host awake while an experiment runs, and detect host suspension.

Uses SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED | ES_DISPLAY_REQUIRED); on Modern Standby laptops the\ndisplay idle timeout is what triggers standby, so the display request is needed: a per-process request that is
released automatically when the process exits. No power setting is changed. Modern Standby can
still be forced (lid closed, critical battery), which is why `SuspendDetector` also flags wall-clock gaps.
"""
from __future__ import annotations

import sys
import time

ES_CONTINUOUS, ES_SYSTEM_REQUIRED, ES_DISPLAY_REQUIRED = 0x80000000, 0x00000001, 0x00000002


def keep_awake() -> bool:
    if sys.platform != "win32":
        return False
    import ctypes
    return bool(ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED | ES_DISPLAY_REQUIRED))


def release():
    if sys.platform == "win32":
        import ctypes
        ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS)


class SuspendDetector:
    """Call tick() regularly; returns the gap in seconds when the loop was frozen longer than max_gap_s."""

    def __init__(self, max_gap_s: float = 20.0):
        self.max_gap_s = max_gap_s
        self.last = time.time()

    def tick(self) -> float | None:
        now = time.time()
        gap, self.last = now - self.last, now
        return gap if gap > self.max_gap_s else None
