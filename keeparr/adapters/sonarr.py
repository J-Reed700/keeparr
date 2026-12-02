"""Sonarr v3/v4 adapter: season-first missing units, talk-show detection, safe ManualImport."""

from __future__ import annotations

from collections import defaultdict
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

ACTIVE_COMMAND_NAMES = frozenset(
    {"SeasonSearch", "EpisodeSearch", "SeriesSearch", "MissingEpisodeSearch", "ManualImport"}
)


def is_daily_or_talk_show(series: dict[str, Any], cfg: Config, tag_names: set[str]) -> bool:
    """Classify daily / talk shows even when Sonarr labels them seriesType='standard'.

    Real-world Sonarr libraries often mark late-night/talk shows as `standard` with
    100-200+ episodes per season. Catch both explicit metadata and episode scale.
    """
    if (series.get("seriesType") or "").lower() == "daily":
        return True
    if tag_names & set(cfg.daily_tags):
        return True
    stats = series.get("statistics") or {}
    total_eps = int(stats.get("episodeCount") or 0)
    owned_eps = int(stats.get("episodeFileCount") or 0)
    missing_eps = max(0, total_eps - owned_eps)
    if total_eps >= cfg.daily_series_ep_threshold and missing_eps >= 100:
        return True
    for season in series.get("seasons") or []:
        if int(season.get("seasonNumber") or 0) <= 0:
            continue
        s_eps = int((season.get("statistics") or {}).get("episodeCount") or 0)
        if s_eps >= cfg.daily_season_ep_threshold:
            return True
    return False


class SonarrAdapter:
    """Adapter for Sonarr v3/v4 API."""

    name = "sonarr"

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        self.cfg = cfg
        self.http = http or HttpClient(
            cfg.sonarr_url,
            headers={"X-Api-Key": cfg.sonarr_api_key},
            timeout=cfg.http_timeout_seconds,
        )

    def list_missing_units(self) -> list[WorkUnit]:
        """Build season-first WorkUnits (SeasonSearch for >=2 missing eps, EpisodeSearch for 1)."""
        tag_map = fetch_tag_map(self.http)
        series_list = self.http.get_json("/api/v3/series")
        units: list[WorkUnit] = []
        exclude = set(self.cfg.exclude_tags)

        for s in series_list:
            if not s.get("monitored"):
                continue
            sid = int(s["id"])
            title = str(s.get("title") or f"series-{sid}")
            t_names = {tag_map[tid] for tid in (s.get("tags") or []) if tid in tag_map}
            if t_names & exclude:
                continue

            daily = is_daily_or_talk_show(s, self.cfg, t_names)
            added = parse_iso_epoch(s.get("added"))
            single_ep_seasons: list[tuple[int, int]] = []

            for sn in s.get("seasons") or []:
                snum = int(sn.get("seasonNumber") or 0)
                if snum <= 0 or not sn.get("monitored"):
                    continue
                st = sn.get("statistics") or {}
                aired = int(st.get("episodeCount") or 0)
                have = int(st.get("episodeFileCount") or 0)
                miss = max(0, aired - have)
                if miss <= 0:
                    continue
                if miss == 1:
                    single_ep_seasons.append((snum, aired))
                else:
                    units.append(
                        WorkUnit(
                            key=f"sonarr:season:{sid}:{snum}",
                            service=self.name,
                            kind=UnitKind.SEASON,
                            title=f"{title} S{snum:02d} ({miss}/{aired} missing)",
                            target_id=sid,
                            series_title=title,
                            season_number=snum,
                            missing_count=miss,
                            total_count=aired,
                            is_daily=daily,
                            added_epoch=added,
                            tags=tuple(sorted(t_names)),
                        )
                    )

            if single_ep_seasons:
                units.extend(
                    self._resolve_single_episode_seasons(
                        sid=sid,
                        title=title,
                        single_ep_seasons=single_ep_seasons,
                        daily=daily,
                        added=added,
                        tags=tuple(sorted(t_names)),
                    )
                )
        return units

    def _resolve_single_episode_seasons(
        self,
        *,
        sid: int,
        title: str,
        single_ep_seasons: list[tuple[int, int]],
        daily: bool,
        added: float,
        tags: tuple[str, ...],
    ) -> list[WorkUnit]:
        try:
            eps = self.http.get_json("/api/v3/episode", params={"seriesId": sid})
        except ArrClientError:
            eps = []
        by_season: dict[int, list[int]] = defaultdict(list)
        for ep in eps:
            if (
                ep.get("monitored")
                and not ep.get("hasFile")
                and ep.get("airDateUtc")
                and parse_iso_epoch(ep.get("airDateUtc")) > 0
            ):
                by_season[int(ep.get("seasonNumber") or 0)].append(int(ep["id"]))

        out: list[WorkUnit] = []
        for snum, aired in single_ep_seasons:
            ep_ids = tuple(by_season.get(snum, ()))
            if len(ep_ids) == 1:
                out.append(
                    WorkUnit(
                        key=f"sonarr:ep:{ep_ids[0]}",
                        service=self.name,
                        kind=UnitKind.EPISODE,
                        title=f"{title} S{snum:02d} (1/{aired} missing)",
                        target_id=sid,
                        series_title=title,
                        season_number=snum,
                        episode_ids=ep_ids,
                        missing_count=1,
                        total_count=aired,
                        is_daily=daily,
                        added_epoch=added,
                        tags=tags,
                    )
                )
            else:
                out.append(
                    WorkUnit(
                        key=f"sonarr:season:{sid}:{snum}",
                        service=self.name,
                        kind=UnitKind.SEASON,
                        title=f"{title} S{snum:02d} (1/{aired} missing)",
                        target_id=sid,
                        series_title=title,
                        season_number=snum,
                        missing_count=1,
                        total_count=aired,
                        is_daily=daily,
                        added_epoch=added,
                        tags=tags,
                    )
                )
        return out

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        """Return bounded cutoff-unmet quality upgrade seasons (non-daily, monitored)."""
        if not self.cfg.enable_cutoff_upgrades:
            return []
        try:
            data = self.http.get_json(
                "/api/v3/wanted/cutoff",
                params={
                    "page": 1,
                    "pageSize": self.cfg.upgrade_cutoff_sample_limit,
                    "monitored": "true",
                    "includeSeries": "true",
                    "sortKey": "airDateUtc",
                    "sortDirection": "descending",
                },
            )
        except ArrClientError:
            return []

        tag_map = fetch_tag_map(self.http)
        exclude = set(self.cfg.exclude_tags)
        grouped: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
        series_meta: dict[int, dict[str, Any]] = {}
        for rec in data.get("records") or []:
            s = rec.get("series") or {}
            sid = int(rec.get("seriesId") or s.get("id") or 0)
            snum = int(rec.get("seasonNumber") or 0)
            if sid <= 0 or snum <= 0:
                continue
            series_meta[sid] = s
            grouped[(sid, snum)].append(rec)

        units: list[WorkUnit] = []
        for (sid, snum), eps in grouped.items():
            s = series_meta.get(sid) or {}
            t_names = {tag_map[tid] for tid in (s.get("tags") or []) if tid in tag_map}
            if t_names & exclude or is_daily_or_talk_show(s, self.cfg, t_names):
                continue
            title = str(s.get("title") or f"series-{sid}")
            units.append(
                WorkUnit(
                    key=f"sonarr:upgrade:season:{sid}:{snum}",
                    service=self.name,
                    kind=UnitKind.SEASON,
                    title=f"[Upgrade] {title} S{snum:02d} ({len(eps)} cutoff unmet)",
                    target_id=sid,
                    series_title=title,
                    season_number=snum,
                    missing_count=len(eps),
                    total_count=len(eps),
                    is_daily=False,
                    is_upgrade=True,
                    added_epoch=parse_iso_epoch(s.get("added")),
                    tags=tuple(sorted(t_names)),
                )
            )
        return units

    def list_queue(self) -> list[QueueRelease]:
        return fetch_grouped_queue(
            self.http,
            service=self.name,
            target_id_field="seriesId",
            include_unknown_param="includeUnknownSeriesItems",
        )

    def list_active_commands(self) -> int:
        cmds = self.http.get_json("/api/v3/command")
        return sum(
            1
            for c in cmds
            if c.get("name") in ACTIVE_COMMAND_NAMES and c.get("status") in ("queued", "started")
        )

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        """Inspect Sonarr's manualimport endpoint with strict safety invariants.

        CRITICAL INVARIANT: Sonarr falls back to listing existing library files when
        `folder` does not exist or does not match. We therefore:
        1. Require non-empty `release.output_path` and `release.target_id > 0`.
        2. Require EVERY returned file's `path` to stay strictly inside `release.output_path`.
        3. Require EVERY file to match `release.target_id`, have >=1 episode, and ZERO rejections.
        If ANY file in the folder fails validation, return [] (fall back to human review).
        """
        if not release.output_path or release.target_id <= 0:
            return []
        params = {
            "folder": release.output_path,
            "downloadId": release.download_id,
            "seriesId": release.target_id,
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
            series = it.get("series") or {}
            episodes = it.get("episodes") or []
            if it.get("rejections") or int(series.get("id") or 0) != release.target_id or not episodes:
                return []
            candidates.append(
                ManualImportCandidate(
                    path=str(it["path"]),
                    target_id=release.target_id,
                    season_number=int(it["seasonNumber"]) if it.get("seasonNumber") is not None else None,
                    episode_ids=tuple(int(e["id"]) for e in episodes if "id" in e),
                    quality=dict(it.get("quality") or {}),
                    languages=list(it.get("languages") or []),
                    release_group=it.get("releaseGroup"),
                    download_id=release.download_id,
                    indexer_flags=int(it.get("indexerFlags") or 0),
                    release_type=it.get("releaseType"),
                )
            )
        return candidates

    def trigger_search(self, unit: WorkUnit) -> dict[str, Any]:
        if unit.kind == UnitKind.EPISODE and unit.episode_ids:
            return self.http.post_json(
                "/api/v3/command",
                {"name": "EpisodeSearch", "episodeIds": list(unit.episode_ids)},
            )
        if unit.season_number is not None:
            return self.http.post_json(
                "/api/v3/command",
                {"name": "SeasonSearch", "seriesId": unit.target_id, "seasonNumber": unit.season_number},
            )
        return self.http.post_json(
            "/api/v3/command",
            {"name": "SeriesSearch", "seriesId": unit.target_id},
        )

    def execute_manual_import(self, files: tuple[ManualImportCandidate, ...]) -> dict[str, Any]:
        payload_files = [
            {
                "path": f.path,
                "seriesId": f.target_id,
                "episodeIds": list(f.episode_ids),
                "quality": f.quality,
                "languages": f.languages,
                "releaseGroup": f.release_group or "",
                "downloadId": f.download_id,
                "indexerFlags": f.indexer_flags,
                **({"releaseType": f.release_type} if f.release_type else {}),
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
