"""Runtime factory wiring Config to enabled adapters, oracles, and Ledger."""

from __future__ import annotations

from contextlib import ExitStack
from pathlib import Path

from keeparr.adapters import (
    ArrAdapter,
    JellyfinClient,
    ProwlarrClient,
    QbitClient,
    RadarrAdapter,
    SabnzbdClient,
    SonarrAdapter,
)
from keeparr.config import Config
from keeparr.ledger import Ledger
from keeparr.models import CycleReport
from keeparr.pipeline import run_pass


def build_ledger(cfg: Config, *, initialize: bool = True, read_only: bool = False) -> Ledger:
    return Ledger(Path(cfg.state_dir) / "keeparr.db", initialize=initialize, read_only=read_only)


def build_runtime(
    cfg: Config,
) -> tuple[
    list[ArrAdapter],
    ProwlarrClient | None,
    SabnzbdClient | None,
    QbitClient | None,
    JellyfinClient | None,
]:
    adapters: list[ArrAdapter] = []
    if cfg.sonarr_url and cfg.sonarr_api_key:
        adapters.append(SonarrAdapter(cfg))
    if cfg.radarr_url and cfg.radarr_api_key:
        adapters.append(RadarrAdapter(cfg))
    prowlarr = ProwlarrClient(cfg) if (cfg.prowlarr_url and cfg.prowlarr_api_key) else None
    sab = SabnzbdClient(cfg) if (cfg.sabnzbd_url and cfg.sabnzbd_api_key) else None
    qbit = QbitClient(cfg) if cfg.qbit_url else None
    jellyfin = JellyfinClient(cfg) if (cfg.jellyfin_url and cfg.jellyfin_token) else None
    return adapters, prowlarr, sab, qbit, jellyfin


def run_once(
    cfg: Config,
    *,
    apply_override: bool | None = None,
    read_only: bool = False,
) -> CycleReport:
    adapters, prowlarr, sab, qbit, jellyfin = build_runtime(cfg)
    with ExitStack() as stack:
        for client in (*adapters, prowlarr, sab, qbit, jellyfin):
            if client is not None and hasattr(client, "close"):
                stack.callback(client.close)
        ledger = stack.enter_context(build_ledger(cfg))
        return run_pass(
            cfg,
            ledger,
            adapters=adapters,
            prowlarr=prowlarr,
            sab=sab,
            qbit=qbit,
            jellyfin=jellyfin,
            apply_override=apply_override,
            read_only=read_only,
        )
