"""Typed, immutable configuration parsed from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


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
    # Mode & scheduling
    apply: bool = False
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

    @classmethod
    def from_env(cls) -> Config:
        return cls(
            apply=_env_bool("KEEPARR_APPLY", False),
            state_dir=os.environ.get("KEEPARR_STATE_DIR", "/state").strip() or "/state",
            interval_seconds=_env_int("KEEPARR_INTERVAL", 1800),
            pass_deadline_seconds=_env_int("KEEPARR_PASS_DEADLINE", 600),
            http_port=_env_int("KEEPARR_HTTP_PORT", 8095),
            http_host=os.environ.get("KEEPARR_HTTP_HOST", "0.0.0.0").strip() or "0.0.0.0",
            http_timeout_seconds=_env_int("KEEPARR_HTTP_TIMEOUT", 20),
            sonarr_url=os.environ.get("SONARR_URL", "").strip().rstrip("/"),
            sonarr_api_key=os.environ.get("SONARR_API_KEY", "").strip(),
            radarr_url=os.environ.get("RADARR_URL", "").strip().rstrip("/"),
            radarr_api_key=os.environ.get("RADARR_API_KEY", "").strip(),
            prowlarr_url=os.environ.get("PROWLARR_URL", "").strip().rstrip("/"),
            prowlarr_api_key=os.environ.get("PROWLARR_API_KEY", "").strip(),
            sabnzbd_url=os.environ.get("SABNZBD_URL", "").strip().rstrip("/"),
            sabnzbd_api_key=os.environ.get("SABNZBD_API_KEY", "").strip(),
            qbit_url=os.environ.get("QBIT_URL", "").strip().rstrip("/"),
            qbit_user=os.environ.get("QBIT_USER", "").strip(),
            qbit_pass=os.environ.get("QBIT_PASS", "").strip(),
            jellyfin_url=os.environ.get("JELLYFIN_URL", "").strip().rstrip("/"),
            jellyfin_token=os.environ.get("JELLYFIN_TOKEN", "").strip(),
            notify_webhook_url=os.environ.get("NOTIFY_WEBHOOK_URL", "").strip(),
            notify_cooldown_seconds=_env_int("KEEPARR_NOTIFY_COOLDOWN", 21600),
            storage_path=(
                os.environ.get("KEEPARR_STORAGE_PATH")
                or os.environ.get("KEEPARR_MERGED_PATH", "")
            ).strip(),
            require_mergerfs=_env_bool("KEEPARR_REQUIRE_MERGERFS", False),
            min_storage_free_gib=_env_float(
                "KEEPARR_MIN_STORAGE_FREE_GIB",
                _env_float("KEEPARR_MIN_MERGED_FREE_GIB", 500.0),
            ),
            scratch_path=(
                os.environ.get("KEEPARR_SCRATCH_PATH")
                or os.environ.get("KEEPARR_NVME_PATH", "")
            ).strip(),
            min_scratch_free_gib=_env_float(
                "KEEPARR_MIN_SCRATCH_FREE_GIB",
                _env_float("KEEPARR_MIN_NVME_FREE_GIB", 80.0),
            ),
            max_active_downloads=_env_int("KEEPARR_MAX_ACTIVE_DOWNLOADS", 10),
            max_active_arr_commands=_env_int("KEEPARR_MAX_ACTIVE_ARR_COMMANDS", 3),
            require_healthy_indexer=_env_bool("KEEPARR_REQUIRE_HEALTHY_INDEXER", True),
            max_searches_per_cycle=_env_int("KEEPARR_MAX_SEARCHES_PER_CYCLE", 4),
            max_searches_per_day=_env_int("KEEPARR_MAX_SEARCHES_PER_DAY", 36),
            max_daily_show_searches_per_day=_env_int("KEEPARR_MAX_DAILY_SHOW_SEARCHES_PER_DAY", 1),
            min_radarr_searches_per_cycle=_env_int("KEEPARR_MIN_RADARR_PER_CYCLE", 1),
            max_radarr_searches_per_cycle=_env_int("KEEPARR_MAX_RADARR_SEARCHES_PER_CYCLE", 2),
            enable_cutoff_upgrades=_env_bool("KEEPARR_ENABLE_CUTOFF_UPGRADES", True),
            max_upgrade_searches_per_day=_env_int("KEEPARR_MAX_UPGRADE_SEARCHES_PER_DAY", 4),
            upgrade_cutoff_sample_limit=_env_int("KEEPARR_UPGRADE_SAMPLE_LIMIT", 120),
            finish_line_max_missing=_env_int("KEEPARR_FINISH_LINE_MAX_MISSING", 5),
            watched_boost_points=_env_float("KEEPARR_WATCHED_BOOST_POINTS", 40.0),
            daily_season_ep_threshold=_env_int("KEEPARR_DAILY_SEASON_EP_THRESHOLD", 80),
            daily_series_ep_threshold=_env_int("KEEPARR_DAILY_SERIES_EP_THRESHOLD", 250),
            exclude_tags=_env_tuple_str("KEEPARR_EXCLUDE_TAGS", ("no-backfill", "paused")),
            daily_tags=_env_tuple_str("KEEPARR_DAILY_TAGS", ("daily", "talk-show", "late-night")),
            backoff_hours=_env_tuple_int("KEEPARR_BACKOFF_HOURS", (24, 72, 168, 336, 720)),
            backoff_jitter_frac=_env_float("KEEPARR_BACKOFF_JITTER", 0.15),
            max_triage_actions_per_cycle=_env_int("KEEPARR_MAX_TRIAGE_PER_CYCLE", 6),
            max_triage_retries_per_target=_env_int("KEEPARR_MAX_TRIAGE_RETRIES", 3),
            empty_import_grace_hours=_env_float("KEEPARR_EMPTY_IMPORT_GRACE_HOURS", 2.0),
            stalled_download_grace_hours=_env_float("KEEPARR_STALLED_GRACE_HOURS", 24.0),
            stalled_torrent_strikes=_env_int("KEEPARR_STALLED_TORRENT_STRIKES", 3),
            block_malware_torrents=_env_bool("KEEPARR_BLOCK_MALWARE_TORRENTS", True),
            auto_manual_import=_env_bool("KEEPARR_AUTO_MANUAL_IMPORT", True),
            check_paths_on_disk=_env_bool("KEEPARR_CHECK_PATHS_ON_DISK", True),
        )
