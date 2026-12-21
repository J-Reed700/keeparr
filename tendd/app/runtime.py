"""Runtime factory wiring Config to enabled adapters, oracles, logging, and Ledger."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
import logging
from pathlib import Path

from tendd.adapters import (
    ArrAdapter,
    JellyfinClient,
    ProwlarrClient,
    QbitClient,
    RadarrAdapter,
    SabnzbdClient,
    SonarrAdapter,
)
from tendd.app.pipeline import run_pass
from tendd.domain.config import Config
from tendd.domain.models import CycleReport
from tendd.engine.ledger import Ledger


def configure_logging(level_name: str) -> None:
    """Configure consistent process-wide logging format and level."""
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def ledger_path(cfg: Config) -> Path:
    return Path(cfg.state_dir) / "tendd.db"


def build_ledger(cfg: Config, *, initialize: bool = True, read_only: bool = False) -> Ledger:
    return Ledger(ledger_path(cfg), initialize=initialize, read_only=read_only)


def open_ledger(cfg: Config, *, read_only: bool = False) -> Ledger:
    """Open Ledger read-only when requested and the DB file already exists."""
    if read_only and ledger_path(cfg).exists():
        return build_ledger(cfg, initialize=False, read_only=True)
    return build_ledger(cfg)


@contextmanager
def open_adapters(cfg: Config) -> Iterator[list[ArrAdapter]]:
    """Create and safely close only the configured *arr adapters."""
    with ExitStack() as stack:
        adapters: list[ArrAdapter] = []
        if cfg.sonarr_url and cfg.sonarr_api_key:
            adapters.append(stack.enter_context(SonarrAdapter(cfg)))
        if cfg.radarr_url and cfg.radarr_api_key:
            adapters.append(stack.enter_context(RadarrAdapter(cfg)))
        yield adapters


@contextmanager
def open_runtime(
    cfg: Config,
) -> Iterator[
    tuple[
        list[ArrAdapter],
        ProwlarrClient | None,
        SabnzbdClient | None,
        QbitClient | None,
        JellyfinClient | None,
    ]
]:
    """Create and safely close all enabled adapters and read-only oracle clients."""
    with ExitStack() as stack:
        adapters = stack.enter_context(open_adapters(cfg))
        prowlarr = stack.enter_context(ProwlarrClient(cfg)) if (cfg.prowlarr_url and cfg.prowlarr_api_key) else None
        sab = stack.enter_context(SabnzbdClient(cfg)) if (cfg.sabnzbd_url and cfg.sabnzbd_api_key) else None
        qbit = stack.enter_context(QbitClient(cfg)) if cfg.qbit_url else None
        jellyfin = stack.enter_context(JellyfinClient(cfg)) if (cfg.jellyfin_url and cfg.jellyfin_token) else None
        yield adapters, prowlarr, sab, qbit, jellyfin


def run_once(
    cfg: Config,
    *,
    apply_override: bool | None = None,
    read_only: bool = False,
) -> CycleReport:
    with open_runtime(cfg) as (adapters, prowlarr, sab, qbit, jellyfin):
        with open_ledger(cfg, read_only=read_only) as ledger:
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
