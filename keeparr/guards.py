"""Read-only pre-flight guards: storage, backpressure, and indexer health."""

from __future__ import annotations

from collections.abc import Sequence
import os
from pathlib import Path
from typing import Any, Callable

from keeparr.adapters.base import (
    ArrClientError,
    CommandCountOracle,
    DownloadQueueOracle,
    IndexerOracle,
    TorrentCountOracle,
)
from keeparr.config import Config
from keeparr.models import GuardCheck


def _mount_fstype(target: str) -> tuple[str | None, str | None]:
    """Resolve the deepest mountpoint and filesystem type for `target` from /proc/mounts."""
    resolved = os.path.realpath(target)
    best_mp: str | None = None
    best_fs: str | None = None
    try:
        with open("/proc/mounts", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) < 3:
                    continue
                mp = parts[1].replace("\\040", " ")
                fs = parts[2]
                if resolved == mp or resolved.startswith(mp.rstrip("/") + "/"):
                    if best_mp is None or len(mp) > len(best_mp):
                        best_mp = mp
                        best_fs = fs
    except OSError:
        return None, None
    return best_mp, best_fs


def _free_gib(path: str) -> float:
    st = os.statvfs(path)
    return (st.f_bavail * st.f_frsize) / (1024 ** 3)


def _check_free_floor(
    path: str,
    min_gib: float,
    *,
    metric_key: str,
    metrics: dict[str, Any],
    problems: list[str],
    free_gib_fn: Callable[[str], float],
) -> None:
    try:
        free = free_gib_fn(path)
        metrics[metric_key] = round(free, 1)
        if free < min_gib:
            problems.append(f"{path} free {free:.1f} GiB < {min_gib:.0f} GiB floor")
    except OSError as exc:
        problems.append(f"statvfs({path}) failed: {exc}")


def check_storage(
    cfg: Config,
    *,
    fstype_fn: Callable[[str], tuple[str | None, str | None]] = _mount_fstype,
    free_gib_fn: Callable[[str], float] = _free_gib,
) -> GuardCheck:
    """Verify configured storage and scratch free-space floors (and optional mergerfs mount)."""
    metrics: dict[str, Any] = {}
    problems: list[str] = []

    if cfg.storage_path:
        if not Path(cfg.storage_path).exists():
            problems.append(f"{cfg.storage_path} does not exist")
        else:
            mp, fs = fstype_fn(cfg.storage_path)
            metrics["storage_mountpoint"] = mp
            metrics["storage_fstype"] = fs
            if cfg.require_mergerfs and fs != "fuse.mergerfs":
                problems.append(f"{cfg.storage_path} fstype={fs!r} (expected fuse.mergerfs)")
            _check_free_floor(
                cfg.storage_path,
                cfg.min_storage_free_gib,
                metric_key="storage_free_gib",
                metrics=metrics,
                problems=problems,
                free_gib_fn=free_gib_fn,
            )

    if cfg.scratch_path and cfg.min_scratch_free_gib > 0:
        if not Path(cfg.scratch_path).exists():
            problems.append(f"{cfg.scratch_path} does not exist")
        else:
            _check_free_floor(
                cfg.scratch_path,
                cfg.min_scratch_free_gib,
                metric_key="scratch_free_gib",
                metrics=metrics,
                problems=problems,
                free_gib_fn=free_gib_fn,
            )

    if problems:
        return GuardCheck(name="storage", ok=False, detail="; ".join(problems), metrics=metrics)
    if not metrics:
        return GuardCheck(name="storage", ok=True, detail="no storage floor paths configured")
    parts = []
    if "storage_free_gib" in metrics:
        parts.append(f"storage={metrics['storage_free_gib']} GiB ({metrics.get('storage_fstype', 'n/a')})")
    if "scratch_free_gib" in metrics:
        parts.append(f"scratch={metrics['scratch_free_gib']} GiB")
    return GuardCheck(name="storage", ok=True, detail=", ".join(parts), metrics=metrics)


def check_backpressure(
    cfg: Config,
    *,
    adapters: Sequence[CommandCountOracle],
    sab: DownloadQueueOracle | None = None,
    qbit: TorrentCountOracle | None = None,
) -> GuardCheck:
    """Verify download clients and *arr command queues have headroom."""
    metrics: dict[str, Any] = {"sab_active": 0, "qbit_active": 0, "arr_active_commands": 0}
    errors: list[str] = []

    if sab is not None:
        try:
            metrics["sab_active"] = sab.active_count()
        except ArrClientError as exc:
            errors.append(str(exc))

    if qbit is not None:
        try:
            metrics["qbit_active"] = qbit.active_downloading_count()
        except ArrClientError as exc:
            errors.append(str(exc))

    arr_cmds = 0
    for ad in adapters:
        try:
            arr_cmds += ad.list_active_commands()
        except ArrClientError as exc:
            errors.append(f"{ad.name}: {exc}")
    metrics["arr_active_commands"] = arr_cmds

    total_dl = int(metrics["sab_active"]) + int(metrics["qbit_active"])
    metrics["total_active_downloads"] = total_dl

    if total_dl >= cfg.max_active_downloads:
        return GuardCheck(
            name="backpressure",
            ok=False,
            detail=f"active downloads {total_dl} >= cap {cfg.max_active_downloads}",
            metrics=metrics,
        )
    if arr_cmds >= cfg.max_active_arr_commands:
        return GuardCheck(
            name="backpressure",
            ok=False,
            detail=f"active *arr commands {arr_cmds} >= cap {cfg.max_active_arr_commands}",
            metrics=metrics,
        )

    note = f"; oracle_warn={len(errors)}" if errors else ""
    return GuardCheck(
        name="backpressure",
        ok=True,
        detail=f"downloads={total_dl}/{cfg.max_active_downloads}, arr_cmds={arr_cmds}/{cfg.max_active_arr_commands}{note}",
        metrics=metrics,
    )


def check_indexers(cfg: Config, prowlarr: IndexerOracle | None = None) -> GuardCheck:
    """Verify at least one Prowlarr indexer is healthy before consuming backoff timers."""
    if not cfg.require_healthy_indexer or prowlarr is None:
        return GuardCheck(name="indexers", ok=True, detail="prowlarr guard disabled/unconfigured")
    try:
        summary = prowlarr.indexer_summary()
    except ArrClientError as exc:
        return GuardCheck(name="indexers", ok=False, detail=f"prowlarr unreachable: {exc}")

    healthy = int(summary.get("healthy_count") or 0)
    failing = summary.get("failing_names") or []
    if healthy <= 0:
        return GuardCheck(
            name="indexers",
            ok=False,
            detail=f"0/{summary.get('enabled_count', 0)} indexers healthy (failing: {', '.join(failing)})",
            metrics=summary,
        )
    detail = f"{healthy}/{summary.get('enabled_count', 0)} healthy (usenet={summary.get('healthy_usenet', 0)}, torrent={summary.get('healthy_torrent', 0)})"
    if failing:
        detail += f"; failing: {', '.join(failing)}"
    return GuardCheck(name="indexers", ok=True, detail=detail, metrics=summary)
