"""Shared helpers for Spark performance experiments."""

import time
from typing import Callable, Any, Dict


def timed_action(label: str, action: Callable[[], Any]) -> Dict[str, Any]:
    start = time.time()
    result = action()
    duration = round(time.time() - start, 4)
    return {
        "name": label,
        "duration_sec": duration,
        "result": result,
    }


def speedup(before: float, after: float) -> float:
    if after <= 0:
        return 0.0
    return round(before / after, 4)
