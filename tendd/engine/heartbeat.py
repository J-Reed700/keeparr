"""Single source of truth for scheduler heartbeat persistence and health evaluation."""

from __future__ import annotations

import json
import math
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tendd.domain.config import Config

HEARTBEAT_FILENAME = "heartbeat.json"
MAX_CONSECUTIVE_FAILURES = 5
MIN_STALE_SECONDS = 900
MAX_CLOCK_SKEW_SECONDS = 300
_MAX_FAILURES_FIELD = 1_000_000_000


@dataclass(frozen=True)
class HealthStatus:
    ok: bool
    reason: str
    heartbeat: dict[str, Any]
    age_seconds: float | None
    stale_limit_seconds: int


def heartbeat_path(state_dir: str) -> Path:
    return Path(state_dir) / HEARTBEAT_FILENAME


def write_heartbeat(state_dir: str, payload: dict[str, Any]) -> None:
    """Atomically write heartbeat.json using temp-file + os.replace."""
    base = Path(state_dir)
    base.mkdir(parents=True, exist_ok=True)
    tmp = base / f"{HEARTBEAT_FILENAME}.{os.getpid()}.tmp"
    dst = base / HEARTBEAT_FILENAME
    try:
        tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, dst)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def read_heartbeat(state_dir: str) -> dict[str, Any]:
    path = heartbeat_path(state_dir)
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def evaluate_health(cfg: Config, *, now: float | None = None) -> HealthStatus:
    """Evaluate liveness and error streak against a single shared health policy."""
    now = time.time() if now is None else now
    stale_limit = max(cfg.interval_seconds * 2 + cfg.pass_deadline_seconds, MIN_STALE_SECONDS)
    hb = read_heartbeat(cfg.state_dir)
    if not hb:
        return HealthStatus(
            ok=False,
            reason="no readable heartbeat.json yet",
            heartbeat={},
            age_seconds=None,
            stale_limit_seconds=stale_limit,
        )

    raw_ts = hb.get("ts")
    raw_failures = hb.get("consecutive_failures")
    try:
        if isinstance(raw_ts, bool) or isinstance(raw_failures, bool):
            raise ValueError("boolean heartbeat field")
        ts_val = float(0 if raw_ts is None else raw_ts)
        failures = int(0 if raw_failures is None else raw_failures)
        if not math.isfinite(ts_val) or ts_val < 0:
            raise ValueError("heartbeat timestamp out of range")
        if not 0 <= failures <= _MAX_FAILURES_FIELD:
            raise ValueError("consecutive_failures out of range")
    except (TypeError, ValueError, OverflowError):
        return HealthStatus(
            ok=False,
            reason="malformed heartbeat.json fields",
            heartbeat=hb,
            age_seconds=None,
            stale_limit_seconds=stale_limit,
        )

    ahead = ts_val - now
    if ahead > MAX_CLOCK_SKEW_SECONDS:
        return HealthStatus(
            ok=False,
            reason=f"heartbeat timestamp {ahead:.0f}s in the future (> {MAX_CLOCK_SKEW_SECONDS}s clock skew)",
            heartbeat=hb,
            age_seconds=None,
            stale_limit_seconds=stale_limit,
        )

    age = max(0.0, now - ts_val)
    if age > stale_limit:
        return HealthStatus(
            ok=False,
            reason=f"heartbeat stale ({age:.0f}s > {stale_limit}s)",
            heartbeat=hb,
            age_seconds=round(age, 1),
            stale_limit_seconds=stale_limit,
        )
    if failures >= MAX_CONSECUTIVE_FAILURES:
        return HealthStatus(
            ok=False,
            reason=f"consecutive failures {failures} >= {MAX_CONSECUTIVE_FAILURES}",
            heartbeat=hb,
            age_seconds=round(age, 1),
            stale_limit_seconds=stale_limit,
        )
    return HealthStatus(
        ok=True,
        reason="ok",
        heartbeat=hb,
        age_seconds=round(age, 1),
        stale_limit_seconds=stale_limit,
    )
