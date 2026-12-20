"""Pure domain models shared across adapters, guards, triage, planner, and pipeline.

Zero I/O and zero vendor-specific logic live here.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import IntEnum, StrEnum
import re
from typing import Any


_SECRET_QUERY_RE = re.compile(r"(apikey|api_key|token|password|passwd|pass)=[^&\s'\"]+", re.IGNORECASE)


def normalize_title(raw: str) -> str:
    """Normalize a show or movie title for fuzzy cross-service matching."""
    s = re.sub(r"\(\d{4}\)", "", raw or "").lower()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def scrub_secrets(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Redact query-string credentials and explicit secret literals from error strings."""
    cleaned = _SECRET_QUERY_RE.sub(r"\1=REDACTED", text)
    for secret in extra_secrets:
        if secret:
            cleaned = cleaned.replace(secret, "REDACTED")
    return cleaned


@dataclass(frozen=True)
class UnitState:
    """Persistent backoff and missing-count state for one tracked WorkUnit."""

    unit_key: str
    attempts: int
    last_missing: int
    last_searched_at: float
    next_eligible_at: float


class PriorityTier(IntEnum):
    """Lower numeric value = higher priority."""

    FINISH_LINE = 1      # Scripted/anime seasons close to completion (1..N missing eps)
    BACKFILL = 2         # Standard scripted/anime seasons + missing available movies
    DAILY_TRICKLE = 3    # Daily / talk-show series (strictly capped per 24h)
    CUTOFF_UPGRADE = 4   # Cutoff-unmet quality upgrades (lowest priority, separate daily cap)


class UnitKind(StrEnum):
    SEASON = "season"
    EPISODE = "episode"
    MOVIE = "movie"


class TriageKind(StrEnum):
    ACTIVE_OK = "active_ok"
    GHOST_MISSING_PATH = "ghost_missing_path"
    EMPTY_IMPORT = "empty_import"
    MALWARE_TRAP = "malware_trap"
    STALLED_OR_FAILED = "stalled_or_failed"
    AUTO_MANUAL_IMPORT = "auto_manual_import"
    HUMAN_REVIEW = "human_review"


@dataclass(frozen=True)
class WorkUnit:
    """One searchable unit of missing or cutoff-unmet media from any *arr adapter."""

    key: str                  # Stable unique key, e.g. "sonarr:season:42:3" or "radarr:movie:187"
    service: str              # Adapter name, e.g. "sonarr", "radarr"
    kind: UnitKind
    title: str                # Human-readable label, e.g. "Curb Your Enthusiasm S04 (3 missing)"
    target_id: int            # seriesId or movieId
    series_title: str = ""    # Bare series/movie title for Jellyfin watch-matching
    season_number: int | None = None
    episode_ids: tuple[int, ...] = ()
    missing_count: int = 1
    total_count: int = 1
    is_daily: bool = False
    is_upgrade: bool = False
    added_epoch: float = 0.0
    tags: tuple[str, ...] = ()

    @property
    def completion_ratio(self) -> float:
        if self.total_count <= 0:
            return 0.0
        owned = max(0, self.total_count - self.missing_count)
        return owned / self.total_count

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["kind"] = self.kind.value
        d["completion_ratio"] = round(self.completion_ratio, 3)
        return d


@dataclass(frozen=True)
class TorrentHealth:
    """Snapshot of a torrent from qBittorrent, keyed by lowercase infohash (= *arr downloadId)."""

    infohash: str
    state: str                # e.g. "stalledDL", "metaDL", "downloading", "uploading"
    dlspeed: int              # bytes/sec
    num_seeds: int
    progress: float           # 0.0 .. 1.0
    file_names: tuple[str, ...] = ()


@dataclass(frozen=True)
class QueueRelease:
    """A single release in an *arr queue (multiple episode rows grouped by downloadId)."""

    service: str
    download_id: str          # Stable release key (or synthetic "qid:<id>" if absent)
    queue_ids: tuple[int, ...]  # All *arr queue record IDs belonging to this release
    title: str
    protocol: str             # "usenet" | "torrent" | ""
    status: str               # e.g. "completed", "downloading", "warning", "failed"
    tracked_status: str       # "ok" | "warning" | "error"
    tracked_state: str        # "downloading" | "importPending" | "importBlocked" | "failedPending" | ...
    output_path: str
    target_id: int            # seriesId or movieId
    messages: tuple[str, ...] = ()
    size_bytes: int = 0
    size_left_bytes: int = 0
    added_epoch: float = 0.0
    episode_count: int = 1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ManualImportCandidate:
    """One verified file ready for an *arr ManualImport command."""

    path: str
    target_id: int
    season_number: int | None
    episode_ids: tuple[int, ...]
    quality: dict[str, Any]
    languages: list[dict[str, Any]]
    release_group: str | None
    download_id: str
    indexer_flags: int = 0
    release_type: str | None = None


@dataclass(frozen=True)
class TriageDecision:
    """Policy verdict for one QueueRelease."""

    release: QueueRelease
    kind: TriageKind
    reason: str
    remove_from_client: bool = False
    blocklist: bool = False
    trigger_research: bool = False
    manual_import_files: tuple[ManualImportCandidate, ...] = ()

    @property
    def is_actionable(self) -> bool:
        return self.kind in (
            TriageKind.GHOST_MISSING_PATH,
            TriageKind.EMPTY_IMPORT,
            TriageKind.MALWARE_TRAP,
            TriageKind.STALLED_OR_FAILED,
            TriageKind.AUTO_MANUAL_IMPORT,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "service": self.release.service,
            "download_id": self.release.download_id,
            "title": self.release.title,
            "output_path": self.release.output_path,
            "episode_count": self.release.episode_count,
            "kind": self.kind.value,
            "reason": self.reason,
            "remove_from_client": self.remove_from_client,
            "blocklist": self.blocklist,
            "trigger_research": self.trigger_research,
            "manual_import_count": len(self.manual_import_files),
        }


@dataclass(frozen=True)
class PlannedSearch:
    """A WorkUnit selected for search in the current pass."""

    unit: WorkUnit
    tier: PriorityTier
    score: float
    attempts: int
    reason: str
    watched_boost: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.unit.key,
            "service": self.unit.service,
            "kind": self.unit.kind.value,
            "title": self.unit.title,
            "missing_count": self.unit.missing_count,
            "total_count": self.unit.total_count,
            "is_daily": self.unit.is_daily,
            "is_upgrade": self.unit.is_upgrade,
            "watched_boost": self.watched_boost,
            "tier": self.tier.name,
            "score": round(self.score, 2),
            "attempts": self.attempts,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class GuardCheck:
    """Result of one pre-flight read-only oracle."""

    name: str
    ok: bool
    detail: str
    metrics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CycleReport:
    """Structured summary of one complete keeparr pass."""

    started_at: float
    finished_at: float = 0.0
    apply: bool = False
    guards: list[GuardCheck] = field(default_factory=list)
    catalog_summary: dict[str, Any] = field(default_factory=dict)
    watched_titles_count: int = 0
    recovered_indexers: list[str] = field(default_factory=list)
    backoffs_reset_on_recovery: int = 0
    triage_decisions: list[TriageDecision] = field(default_factory=list)
    triage_executed: list[dict[str, Any]] = field(default_factory=list)
    planned_searches: list[PlannedSearch] = field(default_factory=list)
    searches_executed: list[dict[str, Any]] = field(default_factory=list)
    skipped_reason: str | None = None
    errors: list[str] = field(default_factory=list)

    @property
    def guards_ok(self) -> bool:
        return all(g.ok for g in self.guards)

    def to_dict(self) -> dict[str, Any]:
        return {
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_s": round(max(0.0, self.finished_at - self.started_at), 2),
            "apply": self.apply,
            "guards_ok": self.guards_ok,
            "guards": [g.to_dict() for g in self.guards],
            "catalog_summary": self.catalog_summary,
            "watched_titles_count": self.watched_titles_count,
            "recovered_indexers": self.recovered_indexers,
            "backoffs_reset_on_recovery": self.backoffs_reset_on_recovery,
            "triage_counts": _count_triage(self.triage_decisions),
            "triage_actions": [d.to_dict() for d in self.triage_decisions if d.kind != TriageKind.ACTIVE_OK],
            "triage_executed": self.triage_executed,
            "planned_searches": [p.to_dict() for p in self.planned_searches],
            "searches_executed": self.searches_executed,
            "skipped_reason": self.skipped_reason,
            "errors": self.errors,
        }


def _count_triage(decisions: list[TriageDecision]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for d in decisions:
        counts[d.kind.value] = counts.get(d.kind.value, 0) + 1
    return counts
