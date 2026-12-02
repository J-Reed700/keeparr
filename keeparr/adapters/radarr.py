"""Radarr v3+ adapter: available missing movies, queue grouping, safe ManualImport."""

from __future__ import annotations

from typing import Any

from keeparr.config import Config
from keeparr.models import ManualImportCandidate, QueueRelease, UnitKind, WorkUnit

from .base import (
    ArrClientError,
    HttpClient,
    bulk_remove_queue_release,
    fetch_grouped_queue,
    fetch_tag_map,
    parse_iso_epoch,
    path_inside,
)

ACTIVE_COMMAND_NAMES = frozenset({"MoviesSearch", "MissingMoviesSearch", "ManualImport"})


class RadarrAdapter:
    """Adapter for Radarr v3+ API."""

    name = "radarr"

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
        except ArrClientError:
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

    def list_active_commands(self) -> int:
        cmds = self.http.get_json("/api/v3/command")
        return sum(
            1
            for c in cmds
            if c.get("name") in ACTIVE_COMMAND_NAMES and c.get("status") in ("queued", "started")
        )

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        if not release.output_path or release.target_id <= 0:
            return []
        params = {
            "folder": release.output_path,
            "downloadId": release.download_id,
            "movieId": release.target_id,
            "filterExistingFiles": "true",
        }
        try:
            items = self.http.get_json("/api/v3/manualimport", params=params)
        except ArrClientError:
            return []

        if not isinstance(items, list) or not items:
            return []

        in_folder = [it for it in items if path_inside(str(it.get("path") or ""), release.output_path)]
        if not in_folder:
            return []

        candidates: list[ManualImportCandidate] = []
        for it in in_folder:
            movie = it.get("movie") or {}
            if it.get("rejections") or int(movie.get("id") or 0) != release.target_id:
                return []
            candidates.append(
                ManualImportCandidate(
                    path=str(it["path"]),
                    target_id=release.target_id,
                    season_number=None,
                    episode_ids=(),
                    quality=dict(it.get("quality") or {}),
                    languages=list(it.get("languages") or []),
                    release_group=it.get("releaseGroup"),
                    download_id=release.download_id,
                    indexer_flags=int(it.get("indexerFlags") or 0),
                )
            )
        return candidates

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

    def remove_queue_release(
        self,
        release: QueueRelease,
        *,
        remove_from_client: bool,
        blocklist: bool,
        skip_redownload: bool = True,
    ) -> None:
        bulk_remove_queue_release(
            self.http,
            release,
            remove_from_client=remove_from_client,
            blocklist=blocklist,
            skip_redownload=skip_redownload,
        )

    def health(self) -> list[dict[str, Any]]:
        return self.http.get_json("/api/v3/health")
