"""Radarr v3+ adapter: available missing movies, queue grouping, safe ManualImport."""

from __future__ import annotations

import logging
from typing import Any

from keeparr.config import Config
from keeparr.models import ManualImportCandidate, QueueRelease, UnitKind, WorkUnit

from .base import (
    ArrClientError,
    BaseArrAdapter,
    HttpClient,
    fetch_grouped_queue,
    fetch_tag_map,
    inspect_arr_manual_import,
    parse_iso_epoch,
)

log = logging.getLogger("keeparr.adapters.radarr")

ACTIVE_COMMAND_NAMES = frozenset({"MoviesSearch", "MissingMoviesSearch", "ManualImport"})


class RadarrAdapter(BaseArrAdapter):
    """Adapter for Radarr v3+ API."""

    name = "radarr"
    active_command_names = ACTIVE_COMMAND_NAMES

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        self.cfg = cfg
        self.http = http or HttpClient(
            cfg.radarr_url,
            headers={"X-Api-Key": cfg.radarr_api_key},
            timeout=cfg.http_timeout_seconds,
        )

    def list_missing_units(self) -> list[WorkUnit]:
        tag_map = fetch_tag_map(self.http)
        movies = self.http.get_json("/api/v3/movie")
        exclude = set(self.cfg.exclude_tags)
        units: list[WorkUnit] = []
        for m in movies:
            if not m.get("monitored") or m.get("hasFile") or not m.get("isAvailable"):
                continue
            mid = int(m["id"])
            t_names = {tag_map[tid] for tid in (m.get("tags") or []) if tid in tag_map}
            if t_names & exclude:
                continue
            title = str(m.get("title") or f"movie-{mid}")
            year = m.get("year")
            label = f"{title} ({year})" if year else title
            units.append(
                WorkUnit(
                    key=f"radarr:movie:{mid}",
                    service=self.name,
                    kind=UnitKind.MOVIE,
                    title=label,
                    target_id=mid,
                    series_title=title,
                    missing_count=1,
                    total_count=1,
                    is_daily=False,
                    added_epoch=parse_iso_epoch(m.get("added")),
                    tags=tuple(sorted(t_names)),
                )
            )
        return units

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        if not self.cfg.enable_cutoff_upgrades:
            return []
        try:
            data = self.http.get_json(
                "/api/v3/wanted/cutoff",
                params={
                    "page": 1,
                    "pageSize": self.cfg.upgrade_cutoff_sample_limit,
                    "monitored": "true",
                    "sortKey": "date",
                    "sortDirection": "descending",
                },
            )
        except ArrClientError as exc:
            log.warning("radarr cutoff upgrade lookup failed: %s", exc)
            return []
        tag_map = fetch_tag_map(self.http)
        exclude = set(self.cfg.exclude_tags)
        units: list[WorkUnit] = []
        for m in data.get("records") or []:
            mid = int(m.get("id") or 0)
            if mid <= 0:
                continue
            t_names = {tag_map[tid] for tid in (m.get("tags") or []) if tid in tag_map}
            if t_names & exclude:
                continue
            title = str(m.get("title") or f"movie-{mid}")
            year = m.get("year")
            label = f"[Upgrade] {title} ({year})" if year else f"[Upgrade] {title}"
            units.append(
                WorkUnit(
                    key=f"radarr:upgrade:movie:{mid}",
                    service=self.name,
                    kind=UnitKind.MOVIE,
                    title=label,
                    target_id=mid,
                    series_title=title,
                    missing_count=1,
                    total_count=1,
                    is_daily=False,
                    is_upgrade=True,
                    added_epoch=parse_iso_epoch(m.get("added")),
                    tags=tuple(sorted(t_names)),
                )
            )
        return units

    def list_queue(self) -> list[QueueRelease]:
        return fetch_grouped_queue(
            self.http,
            service=self.name,
            target_id_field="movieId",
            include_unknown_param="includeUnknownMovieItems",
        )

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        return inspect_arr_manual_import(
            self.http,
            release,
            id_param="movieId",
            entity_key="movie",
            require_episodes=False,
        )

    def trigger_search(self, unit: WorkUnit) -> dict[str, Any]:
        return self.http.post_json(
            "/api/v3/command",
            {"name": "MoviesSearch", "movieIds": [unit.target_id]},
        )

    def execute_manual_import(self, files: tuple[ManualImportCandidate, ...]) -> dict[str, Any]:
        payload_files = [
            {
                "path": f.path,
                "movieId": f.target_id,
                "quality": f.quality,
                "languages": f.languages,
                "releaseGroup": f.release_group or "",
                "downloadId": f.download_id,
                "indexerFlags": f.indexer_flags,
            }
            for f in files
        ]
        return self.http.post_json(
            "/api/v3/command",
            {"name": "ManualImport", "files": payload_files, "importMode": "auto"},
        )
