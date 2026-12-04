from __future__ import annotations

import unittest

from keeparr.adapters.sonarr import is_daily_or_talk_show
from keeparr.config import Config
from keeparr.ledger import UnitState
from keeparr.models import PriorityTier, UnitKind, WorkUnit
from keeparr.planner import build_search_plan, classify_tier


def _unit(
    key: str,
    *,
    service: str = "sonarr",
    kind: UnitKind = UnitKind.SEASON,
    target_id: int = 1,
    missing: int = 3,
    total: int = 10,
    is_daily: bool = False,
) -> WorkUnit:
    return WorkUnit(
        key=key,
        service=service,
        kind=kind,
        title=key,
        target_id=target_id,
        season_number=1 if service == "sonarr" else None,
        missing_count=missing,
        total_count=total,
        is_daily=is_daily,
    )


class PlannerTests(unittest.TestCase):
    def test_daily_talk_show_detector_catches_standard_labeled_late_night_shows(self) -> None:
        cfg = Config(daily_season_ep_threshold=80, daily_series_ep_threshold=250)
        colbert = {
            "title": "The Late Show with Stephen Colbert",
            "seriesType": "standard",
            "statistics": {"episodeCount": 846, "episodeFileCount": 6},
            "seasons": [{"seasonNumber": 11, "statistics": {"episodeCount": 140}}],
        }
        self.assertTrue(is_daily_or_talk_show(colbert, cfg, set()))

        curb = {
            "title": "Curb Your Enthusiasm",
            "seriesType": "standard",
            "statistics": {"episodeCount": 120, "episodeFileCount": 13},
            "seasons": [{"seasonNumber": i, "statistics": {"episodeCount": 10}} for i in range(1, 13)],
        }
        self.assertFalse(is_daily_or_talk_show(curb, cfg, set()))

        tagged = {
            "title": "Some Show",
            "seriesType": "standard",
            "statistics": {"episodeCount": 20, "episodeFileCount": 10},
            "seasons": [{"seasonNumber": 1, "statistics": {"episodeCount": 20}}],
        }
        self.assertTrue(is_daily_or_talk_show(tagged, cfg, {"talk-show"}))

    def test_planner_orders_finish_line_before_backfill_and_caps_daily_shows(self) -> None:
        cfg = Config(
            max_searches_per_cycle=4,
            max_searches_per_day=36,
            max_daily_show_searches_per_day=1,
            finish_line_max_missing=5,
        )
        now = 1_700_000_000.0
        units = [
            _unit("sonarr:season:1:1", target_id=1, missing=140, total=140, is_daily=True),
            _unit("sonarr:season:2:1", target_id=2, missing=120, total=120, is_daily=True),
            _unit("sonarr:season:3:1", target_id=3, missing=10, total=12, is_daily=False),   # T2 Backfill
            _unit("sonarr:season:4:1", target_id=4, missing=1, total=10, is_daily=False),    # T1 Finish-line (90% done)
            _unit("sonarr:season:5:1", target_id=5, missing=4, total=10, is_daily=False),    # T1 Finish-line (60% done)
        ]
        plan = build_search_plan(units, {}, cfg, now=now)
        keys = [p.unit.key for p in plan]
        self.assertEqual(
            keys,
            [
                "sonarr:season:4:1",
                "sonarr:season:5:1",
                "sonarr:season:3:1",
                "sonarr:season:1:1",
            ],
        )
        self.assertEqual(plan[0].tier, PriorityTier.FINISH_LINE)
        self.assertEqual(plan[2].tier, PriorityTier.BACKFILL)
        self.assertEqual(plan[3].tier, PriorityTier.DAILY_TRICKLE)

        # Once daily_searches_24h == 1, NO daily shows are selected
        plan2 = build_search_plan(units, {}, cfg, daily_searches_24h=1, now=now)
        self.assertTrue(all(not p.unit.is_daily for p in plan2))

    def test_planner_skips_cooling_down_and_active_targets_and_spreads_across_series(self) -> None:
        cfg = Config(max_searches_per_cycle=5)
        now = 1_700_000_000.0
        units = [
            _unit("sonarr:season:10:1", target_id=10, missing=2, total=10),
            _unit("sonarr:season:10:2", target_id=10, missing=2, total=10),  # same series -> only 1 per cycle
            _unit("sonarr:season:20:1", target_id=20, missing=2, total=10),  # cooling down
            _unit("sonarr:season:30:1", target_id=30, missing=2, total=10),  # active in queue
        ]
        states = {
            "sonarr:season:20:1": UnitState(
                "sonarr:season:20:1", attempts=1, last_missing=2, last_searched_at=now - 10, next_eligible_at=now + 3600
            ),
        }
        plan = build_search_plan(units, states, cfg, active_target_keys={("sonarr", 30)}, now=now)
        self.assertEqual([p.unit.key for p in plan], ["sonarr:season:10:1"])
        self.assertEqual(classify_tier(units[0], cfg), PriorityTier.FINISH_LINE)

    def test_planner_supports_generic_per_service_quotas(self) -> None:
        cfg = Config(max_searches_per_cycle=3)
        now = 1_700_000_000.0
        units = [
            _unit("sonarr:season:1:1", service="sonarr", target_id=1, missing=1, total=10),
            _unit("sonarr:season:2:1", service="sonarr", target_id=2, missing=1, total=10),
            _unit("sonarr:season:3:1", service="sonarr", target_id=3, missing=1, total=10),
            _unit("lidarr:album:10", service="lidarr", kind=UnitKind.MOVIE, target_id=10, missing=1, total=1),
            _unit("lidarr:album:11", service="lidarr", kind=UnitKind.MOVIE, target_id=11, missing=1, total=1),
        ]
        plan = build_search_plan(units, {}, cfg, service_quotas={"lidarr": (1, 1)}, now=now)
        services = [p.unit.service for p in plan]
        self.assertEqual(services.count("lidarr"), 1)
        self.assertEqual(services.count("sonarr"), 2)


if __name__ == "__main__":
    unittest.main()
