"""Radarr v3+ adapter: available missing movies, queue grouping, safe ManualImport."""

from __future__ import annotations

from typing import Any

from tendd.domain.config import Config
from tendd.domain.models import UnitKind, WorkUnit

from .base import BaseArrAdapter, HttpClient, parse_iso_epoch

ACTIVE_COMMAND_NAMES = frozenset({"MoviesSearch", "MissingMoviesSearch", "ManualImport"})


class RadarrAdapter(BaseArrAdapter):
    """Adapter for Radarr v3+ API."""

    name = "radarr"
    active_command_names = ACTIVE_COMMAND_NAMES
    queue_target_id_field = "movieId"
    queue_include_unknown_param = "includeUnknownMovieItems"
    manual_import_id_param = "movieId"
    manual_import_entity_key = "movie"
    manual_import_require_episodes = False

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        super().__init__(cfg, base_url=cfg.radarr_url, api_key=cfg.radarr_api_key, http=http)

    def _build_movie_unit(
        self,
        movie: dict[str, Any],
        tag_map: dict[int, str],
        exclude: set[str],
        *,
        is_upgrade: bool,
    ) -> WorkUnit | None:
        mid = int(movie.get("id") or 0)
        if mid <= 0:
            return None
        t_names = self._item_tags(movie, tag_map)
        if t_names & exclude:
            return None
        title = str(movie.get("title") or f"movie-{mid}")
        year = movie.get("year")
        base_label = f"{title} ({year})" if year else title
        return WorkUnit(
            key=f"radarr:upgrade:movie:{mid}" if is_upgrade else f"radarr:movie:{mid}",
            service=self.name,
            kind=UnitKind.MOVIE,
            title=f"[Upgrade] {base_label}" if is_upgrade else base_label,
            target_id=mid,
            series_title=title,
            missing_count=1,
            total_count=1,
            is_daily=False,
            is_upgrade=is_upgrade,
            added_epoch=parse_iso_epoch(movie.get("added")),
            tags=tuple(sorted(t_names)),
        )

    def list_missing_units(self) -> list[WorkUnit]:
        tag_map = self._get_tag_map()
        movies = self.http.get_json("/api/v3/movie")
        exclude = set(self.cfg.exclude_tags)
        units: list[WorkUnit] = []
        for m in movies:
            if not m.get("monitored") or m.get("hasFile") or not m.get("isAvailable"):
                continue
            unit = self._build_movie_unit(m, tag_map, exclude, is_upgrade=False)
            if unit is not None:
                units.append(unit)
        return units

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        if not self.cfg.enable_cutoff_upgrades:
            return []
        records = self._fetch_cutoff_records(
            {
                "page": 1,
                "pageSize": self.cfg.upgrade_cutoff_sample_limit,
                "monitored": "true",
                "sortKey": "date",
                "sortDirection": "descending",
            }
        )
        if not records:
            return []
        tag_map = self._get_tag_map()
        exclude = set(self.cfg.exclude_tags)
        units: list[WorkUnit] = []
        for m in records:
            unit = self._build_movie_unit(m, tag_map, exclude, is_upgrade=True)
            if unit is not None:
                units.append(unit)
        return units

    def trigger_search(self, unit: WorkUnit) -> dict[str, Any]:
        return self.http.post_json(
            "/api/v3/command",
            {"name": "MoviesSearch", "movieIds": [unit.target_id]},
        )
