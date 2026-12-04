"""Typed, immutable configuration parsed from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_str(name: str, default: str) -> str:
    raw = os.environ.get(name, "").strip()
    return raw if raw else default


def _env_url(name: str, default: str = "") -> str:
    raw = os.environ.get(name, "").strip().rstrip("/")
    return raw if raw else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_tuple_int(name: str, default: tuple[int, ...]) -> tuple[int, ...]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    out = []
    for part in raw.split(","):
        part = part.strip()
        if part:
            try:
                out.append(int(part))
            except ValueError:
                continue
    return tuple(out) if out else default


def _env_tuple_str(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    return tuple(p.strip().lower() for p in raw.split(",") if p.strip())


@dataclass(frozen=True)
class Config:
    # Mode, logging & scheduling
    apply: bool = False
    log_level: str = "INFO"
    state_dir: str = "/state"
    interval_seconds: int = 1800
    pass_deadline_seconds: int = 600
    http_port: int = 8095
    http_host: str = "0.0.0.0"
    http_timeout_seconds: int = 20

    # Upstream *arr services
    sonarr_url: str = ""
    sonarr_api_key: str = ""
    radarr_url: str = ""
    radarr_api_key: str = ""
    prowlarr_url: str = ""
    prowlarr_api_key: str = ""

    # Download client & watch-history oracles
    sabnzbd_url: str = ""
    sabnzbd_api_key: str = ""
    qbit_url: str = ""
    qbit_user: str = ""
    qbit_pass: str = ""
    jellyfin_url: str = ""
    jellyfin_token: str = ""

    # Notifications
    notify_webhook_url: str = ""
    notify_cooldown_seconds: int = 21600

    # Storage pre-flight guards (opt-in by default for plug-and-play portability)
    storage_path: str = ""
    require_mergerfs: bool = False
    min_storage_free_gib: float = 500.0
    scratch_path: str = ""
    min_scratch_free_gib: float = 80.0

    # Backpressure thresholds
    max_active_downloads: int = 10
    max_active_arr_commands: int = 3

    # Indexer guard
    require_healthy_indexer: bool = True

    # Search budgets & multi-service fairness
    max_searches_per_cycle: int = 4
    max_searches_per_day: int = 36
    max_daily_show_searches_per_day: int = 1
    min_radarr_searches_per_cycle: int = 1      # Fairness reservation so movies backfill alongside TV
    max_radarr_searches_per_cycle: int = 2
    enable_cutoff_upgrades: bool = True
    max_upgrade_searches_per_day: int = 4       # T4 cutoff-unmet quality trickle cap
    upgrade_cutoff_sample_limit: int = 120      # Bounded fetch from /wanted/cutoff

    # Priority & classification tuning
    finish_line_max_missing: int = 5
    watched_boost_points: float = 40.0          # Boost for shows/movies actively in Jellyfin Next Up / Resume
    daily_season_ep_threshold: int = 80
    daily_series_ep_threshold: int = 250
    exclude_tags: tuple[str, ...] = ("no-backfill", "paused")
    daily_tags: tuple[str, ...] = ("daily", "talk-show", "late-night")

    # Exponential backoff schedule in hours: 1d -> 3d -> 7d -> 14d -> 30d
    backoff_hours: tuple[int, ...] = (24, 72, 168, 336, 720)
    backoff_jitter_frac: float = 0.15

    # Queue triage policy
    max_triage_actions_per_cycle: int = 6
    max_triage_retries_per_target: int = 3
    empty_import_grace_hours: float = 2.0
    stalled_download_grace_hours: float = 24.0
    stalled_torrent_strikes: int = 3            # Consecutive passes at stalledDL/metaDL 0-seed before purge
    block_malware_torrents: bool = True
    auto_manual_import: bool = True
    check_paths_on_disk: bool = True

    @property
    def service_search_quotas(self) -> dict[str, tuple[int, int]]:
        """Per-service (min_per_cycle, max_per_cycle) fairness bounds."""
        return {
            "radarr": (self.min_radarr_searches_per_cycle, self.max_radarr_searches_per_cycle),
        }

    @classmethod
    def from_env(cls) -> Config:
        d = cls()
        return cls(
            apply=_env_bool("KEEPARR_APPLY", d.apply),
            log_level=_env_str("KEEPARR_LOG_LEVEL", d.log_level).upper(),
            state_dir=_env_str("KEEPARR_STATE_DIR", d.state_dir),
            interval_seconds=_env_int("KEEPARR_INTERVAL", d.interval_seconds),
            pass_deadline_seconds=_env_int("KEEPARR_PASS_DEADLINE", d.pass_deadline_seconds),
            http_port=_env_int("KEEPARR_HTTP_PORT", d.http_port),
            http_host=_env_str("KEEPARR_HTTP_HOST", d.http_host),
            http_timeout_seconds=_env_int("KEEPARR_HTTP_TIMEOUT", d.http_timeout_seconds),
            sonarr_url=_env_url("SONARR_URL", d.sonarr_url),
            sonarr_api_key=_env_str("SONARR_API_KEY", d.sonarr_api_key),
            radarr_url=_env_url("RADARR_URL", d.radarr_url),
            radarr_api_key=_env_str("RADARR_API_KEY", d.radarr_api_key),
            prowlarr_url=_env_url("PROWLARR_URL", d.prowlarr_url),
            prowlarr_api_key=_env_str("PROWLARR_API_KEY", d.prowlarr_api_key),
            sabnzbd_url=_env_url("SABNZBD_URL", d.sabnzbd_url),
            sabnzbd_api_key=_env_str("SABNZBD_API_KEY", d.sabnzbd_api_key),
            qbit_url=_env_url("QBIT_URL", d.qbit_url),
            qbit_user=_env_str("QBIT_USER", d.qbit_user),
            qbit_pass=_env_str("QBIT_PASS", d.qbit_pass),
            jellyfin_url=_env_url("JELLYFIN_URL", d.jellyfin_url),
            jellyfin_token=_env_str("JELLYFIN_TOKEN", d.jellyfin_token),
            notify_webhook_url=_env_str("NOTIFY_WEBHOOK_URL", d.notify_webhook_url),
            notify_cooldown_seconds=_env_int("KEEPARR_NOTIFY_COOLDOWN", d.notify_cooldown_seconds),
            storage_path=_env_str(
                "KEEPARR_STORAGE_PATH",
                _env_str("KEEPARR_MERGED_PATH", d.storage_path),
            ),
            require_mergerfs=_env_bool("KEEPARR_REQUIRE_MERGERFS", d.require_mergerfs),
            min_storage_free_gib=_env_float(
                "KEEPARR_MIN_STORAGE_FREE_GIB",
                _env_float("KEEPARR_MIN_MERGED_FREE_GIB", d.min_storage_free_gib),
            ),
            scratch_path=_env_str(
                "KEEPARR_SCRATCH_PATH",
                _env_str("KEEPARR_NVME_PATH", d.scratch_path),
            ),
            min_scratch_free_gib=_env_float(
                "KEEPARR_MIN_SCRATCH_FREE_GIB",
                _env_float("KEEPARR_MIN_NVME_FREE_GIB", d.min_scratch_free_gib),
            ),
            max_active_downloads=_env_int("KEEPARR_MAX_ACTIVE_DOWNLOADS", d.max_active_downloads),
            max_active_arr_commands=_env_int("KEEPARR_MAX_ACTIVE_ARR_COMMANDS", d.max_active_arr_commands),
            require_healthy_indexer=_env_bool("KEEPARR_REQUIRE_HEALTHY_INDEXER", d.require_healthy_indexer),
            max_searches_per_cycle=_env_int("KEEPARR_MAX_SEARCHES_PER_CYCLE", d.max_searches_per_cycle),
            max_searches_per_day=_env_int("KEEPARR_MAX_SEARCHES_PER_DAY", d.max_searches_per_day),
            max_daily_show_searches_per_day=_env_int(
                "KEEPARR_MAX_DAILY_SHOW_SEARCHES_PER_DAY", d.max_daily_show_searches_per_day
            ),
            min_radarr_searches_per_cycle=_env_int(
                "KEEPARR_MIN_RADARR_PER_CYCLE", d.min_radarr_searches_per_cycle
            ),
            max_radarr_searches_per_cycle=_env_int(
                "KEEPARR_MAX_RADARR_SEARCHES_PER_CYCLE", d.max_radarr_searches_per_cycle
            ),
            enable_cutoff_upgrades=_env_bool("KEEPARR_ENABLE_CUTOFF_UPGRADES", d.enable_cutoff_upgrades),
            max_upgrade_searches_per_day=_env_int(
                "KEEPARR_MAX_UPGRADE_SEARCHES_PER_DAY", d.max_upgrade_searches_per_day
            ),
            upgrade_cutoff_sample_limit=_env_int(
                "KEEPARR_UPGRADE_SAMPLE_LIMIT", d.upgrade_cutoff_sample_limit
            ),
            finish_line_max_missing=_env_int("KEEPARR_FINISH_LINE_MAX_MISSING", d.finish_line_max_missing),
            watched_boost_points=_env_float("KEEPARR_WATCHED_BOOST_POINTS", d.watched_boost_points),
            daily_season_ep_threshold=_env_int("KEEPARR_DAILY_SEASON_EP_THRESHOLD", d.daily_season_ep_threshold),
            daily_series_ep_threshold=_env_int("KEEPARR_DAILY_SERIES_EP_THRESHOLD", d.daily_series_ep_threshold),
            exclude_tags=_env_tuple_str("KEEPARR_EXCLUDE_TAGS", d.exclude_tags),
            daily_tags=_env_tuple_str("KEEPARR_DAILY_TAGS", d.daily_tags),
            backoff_hours=_env_tuple_int("KEEPARR_BACKOFF_HOURS", d.backoff_hours),
            backoff_jitter_frac=_env_float("KEEPARR_BACKOFF_JITTER", d.backoff_jitter_frac),
            max_triage_actions_per_cycle=_env_int("KEEPARR_MAX_TRIAGE_PER_CYCLE", d.max_triage_actions_per_cycle),
            max_triage_retries_per_target=_env_int("KEEPARR_MAX_TRIAGE_RETRIES", d.max_triage_retries_per_target),
            empty_import_grace_hours=_env_float("KEEPARR_EMPTY_IMPORT_GRACE_HOURS", d.empty_import_grace_hours),
            stalled_download_grace_hours=_env_float(
                "KEEPARR_STALLED_GRACE_HOURS", d.stalled_download_grace_hours
            ),
            stalled_torrent_strikes=_env_int("KEEPARR_STALLED_TORRENT_STRIKES", d.stalled_torrent_strikes),
            block_malware_torrents=_env_bool("KEEPARR_BLOCK_MALWARE_TORRENTS", d.block_malware_torrents),
            auto_manual_import=_env_bool("KEEPARR_AUTO_MANUAL_IMPORT", d.auto_manual_import),
            check_paths_on_disk=_env_bool("KEEPARR_CHECK_PATHS_ON_DISK", d.check_paths_on_disk),
        )
