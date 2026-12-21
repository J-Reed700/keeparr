"""Sonarr v3/v4 adapter: season-first missing units, talk-show detection, safe ManualImport."""

from __future__ import annotations

from collections import defaultdict
import logging
import time
from typing import Any

from tendd.domain.config import Config
from tendd.domain.models import ManualImportCandidate, UnitKind, WorkUnit

from .base import (
    ArrClientError,
    BaseArrAdapter,
    HttpClient,
    parse_iso_epoch,
)

log = logging.getLogger("tendd.adapters.sonarr")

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


class SonarrAdapter(BaseArrAdapter):
    """Adapter for Sonarr v3/v4 API."""

    name = "sonarr"
    active_command_names = ACTIVE_COMMAND_NAMES
    queue_target_id_field = "seriesId"
    queue_include_unknown_param = "includeUnknownSeriesItems"
    manual_import_id_param = "seriesId"
    manual_import_entity_key = "series"
    manual_import_require_episodes = True

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        super().__init__(cfg, base_url=cfg.sonarr_url, api_key=cfg.sonarr_api_key, http=http)

    def list_missing_units(self, *, now: float | None = None) -> list[WorkUnit]:
        """Build season-first WorkUnits (SeasonSearch for >=2 missing eps, EpisodeSearch for 1)."""
        now_ts = time.time() if now is None else now
        tag_map = self._get_tag_map()
        series_list = self.http.get_json("/api/v3/series")
        units: list[WorkUnit] = []
        exclude = set(self.cfg.exclude_tags)

        for s in series_list:
            if not s.get("monitored"):
                continue
            sid = int(s["id"])
            title = str(s.get("title") or f"series-{sid}")
            t_names = self._item_tags(s, tag_map)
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
                        now=now_ts,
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
        now: float,
    ) -> list[WorkUnit]:
        try:
            eps = self.http.get_json("/api/v3/episode", params={"seriesId": sid})
        except ArrClientError as exc:
            log.warning("sonarr episode lookup failed for series %d (%s): %s", sid, title, exc)
            eps = []
        by_season: dict[int, list[int]] = defaultdict(list)
        for ep in eps:
            air_ts = parse_iso_epoch(ep.get("airDateUtc"))
            if ep.get("monitored") and not ep.get("hasFile") and 0 < air_ts <= now:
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
        records = self._fetch_cutoff_records(
            {
                "page": 1,
                "pageSize": self.cfg.upgrade_cutoff_sample_limit,
                "monitored": "true",
                "includeSeries": "true",
                "sortKey": "airDateUtc",
                "sortDirection": "descending",
            }
        )
        if not records:
            return []

        tag_map = self._get_tag_map()
        exclude = set(self.cfg.exclude_tags)
        grouped: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
        series_meta: dict[int, dict[str, Any]] = {}
        for rec in records:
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
            t_names = self._item_tags(s, tag_map)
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

    def _manual_import_file_payload(self, candidate: ManualImportCandidate) -> dict[str, Any]:
        payload = super()._manual_import_file_payload(candidate)
        payload["episodeIds"] = list(candidate.episode_ids)
        if candidate.release_type:
            payload["releaseType"] = candidate.release_type
        return payload
