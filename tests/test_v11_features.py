from __future__ import annotations

from pathlib import Path
import tempfile
from typing import Any
import unittest

from tendd.app.pipeline import run_pass
from tendd.domain.config import Config
from tendd.domain.models import GuardCheck, PriorityTier, QueueRelease, TorrentHealth, TriageKind, UnitKind, WorkUnit
from tendd.engine.ledger import Ledger
from tendd.engine.planner import build_search_plan
from tendd.engine.triage import classify_release


class V11FeatureTests(unittest.TestCase):
    def test_malware_trap_immediate_purge_and_stalled_torrent_3_strikes(self) -> None:
        cfg = Config(stalled_torrent_strikes=3, block_malware_torrents=True)
        rel = QueueRelease(
            service="sonarr",
            download_id="deadbeef",
            queue_ids=(1,),
            title="Show.S01E01.1080p",
            protocol="torrent",
            status="downloading",
            tracked_status="ok",
            tracked_state="downloading",
            output_path="",
            target_id=10,
        )

        # Malware .lnk/.exe -> immediate 1-strike purge even while status=ok!
        mal = TorrentHealth("deadbeef", "downloading", 1000, 5, 0.2, ("Show.S01E01.mkv.lnk",))
        d_mal = classify_release(rel, cfg, torrent_health=mal, stalled_strikes=0)
        self.assertEqual(d_mal.kind, TriageKind.MALWARE_TRAP)
        self.assertTrue(d_mal.remove_from_client and d_mal.blocklist)

        # Stalled 0-seed torrent: strikes 1 and 2 stay ACTIVE_OK, strike 3 purges!
        stalled = TorrentHealth("deadbeef", "stalledDL", 0, 0, 0.1, ("Show.S01E01.mkv",))
        self.assertEqual(classify_release(rel, cfg, torrent_health=stalled, stalled_strikes=1).kind, TriageKind.ACTIVE_OK)
        self.assertEqual(classify_release(rel, cfg, torrent_health=stalled, stalled_strikes=2).kind, TriageKind.ACTIVE_OK)
        d_s3 = classify_release(rel, cfg, torrent_health=stalled, stalled_strikes=3)
        self.assertEqual(d_s3.kind, TriageKind.STALLED_OR_FAILED)
        self.assertTrue(d_s3.remove_from_client and d_s3.blocklist)

    def test_planner_watch_boost_radarr_fairness_and_cutoff_upgrade_tier(self) -> None:
        cfg = Config(
            max_searches_per_cycle=4,
            min_radarr_searches_per_cycle=1,
            max_radarr_searches_per_cycle=2,
            max_upgrade_searches_per_day=2,
            watched_boost_points=40.0,
        )
        now = 1_700_000_000.0
        units = [
            WorkUnit("sonarr:ep:1", "sonarr", UnitKind.EPISODE, "Random S01", 1, "Random Show", 1, (1,), 1, 20),
            WorkUnit("sonarr:ep:2", "sonarr", UnitKind.EPISODE, "Barry S03", 2, "Barry", 3, (2,), 1, 8),
            WorkUnit("sonarr:ep:3", "sonarr", UnitKind.EPISODE, "Frasier S04", 3, "Frasier", 4, (3,), 1, 24),
            WorkUnit("sonarr:ep:4", "sonarr", UnitKind.EPISODE, "Lost S02", 4, "Lost", 2, (4,), 1, 22),
            WorkUnit("radarr:movie:55", "radarr", UnitKind.MOVIE, "Dune (2021)", 55, "Dune", None, (), 1, 1),
            WorkUnit(
                "sonarr:upgrade:season:9:1",
                "sonarr",
                UnitKind.SEASON,
                "[Upgrade] Scrubs S01",
                9,
                "Scrubs",
                1,
                (),
                3,
                3,
                is_upgrade=True,
            ),
        ]
        plan = build_search_plan(units, {}, cfg, watched_titles={"barry"}, now=now)
        keys = [p.unit.key for p in plan]

        # 1) Barry (actively watched in Jellyfin!) jumps to #1 ahead of higher-completion Frasier/Lost
        self.assertEqual(keys[0], "sonarr:ep:2")
        self.assertTrue(plan[0].watched_boost)
        # 2) Radarr fairness guarantees Dune gets 1 slot even though Sonarr had 4 T1 finish-line seasons!
        self.assertIn("radarr:movie:55", keys)
        # 3) Cutoff upgrade does NOT steal a slot while missing T1/T2 items fill the cycle
        self.assertNotIn("sonarr:upgrade:season:9:1", keys)

        # When only upgrades are left, T4 cutoff upgrades run up to their daily cap
        plan_up = build_search_plan([units[-1]], {}, cfg, upgrade_searches_24h=0, now=now)
        self.assertEqual(len(plan_up), 1)
        self.assertEqual(plan_up[0].tier, PriorityTier.CUTOFF_UPGRADE)
        self.assertEqual(build_search_plan([units[-1]], {}, cfg, upgrade_searches_24h=2, now=now), [])

    def test_indexer_recovery_resets_backoffs_of_units_searched_during_outage(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            now = 1_700_000_000.0
            unit = WorkUnit("sonarr:season:7:2", "sonarr", UnitKind.SEASON, "Curb S02", 7, "Curb", 2, (), 2, 10)

            class _Ad:
                name = "sonarr"

                def __init__(self) -> None:
                    self.searched: list[str] = []

                def list_missing_units(self) -> list[WorkUnit]:
                    return [unit]

                def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
                    return []

                def list_queue(self) -> list[QueueRelease]:
                    return []

                def list_active_commands(self) -> int:
                    return 0

                def inspect_manual_import(self, _rel: QueueRelease) -> list[Any]:
                    return []

                def trigger_search(self, u: WorkUnit) -> dict[str, Any]:
                    self.searched.append(u.key)
                    return {"id": 1}

                def execute_manual_import(self, _files: Any) -> dict[str, Any]:
                    return {}

                def remove_queue_release(self, *_a: Any, **_kw: Any) -> None:
                    pass

            class _Prowlarr:
                def __init__(self, failing: list[str], healthy: list[str]) -> None:
                    self._f, self._h = failing, healthy

                def indexer_summary(self) -> dict[str, Any]:
                    return {
                        "enabled_count": len(self._f) + len(self._h),
                        "healthy_count": len(self._h),
                        "healthy_names": self._h,
                        "failing_names": self._f,
                        "healthy_usenet": len(self._h),
                        "healthy_torrent": 0,
                    }

            ad = _Ad()
            cfg = Config(apply=True, state_dir=str(tmp_path), require_healthy_indexer=True, backoff_jitter_frac=0.0)
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            with Ledger(tmp_path / "tendd.db") as ledger:
                # Pass 1: Tabula Rasa is failing -> unit searched, enters 24h backoff tagged with Tabula Rasa
                run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    prowlarr=_Prowlarr(["Tabula Rasa"], ["NZBgeek"]),
                    now=now,
                    storage_guard_fn=ok_storage,
                )
                self.assertEqual(len(ad.searched), 1)
                self.assertEqual(ledger.get_unit_state(unit.key).attempts, 1)

                # Pass 2 (1 hour later): Tabula Rasa recovers -> backoff auto-resets AND unit is immediately re-searched!
                rep2 = run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    prowlarr=_Prowlarr([], ["NZBgeek", "Tabula Rasa"]),
                    now=now + 3600,
                    storage_guard_fn=ok_storage,
                )
                self.assertEqual(rep2.recovered_indexers, ["Tabula Rasa"])
                self.assertEqual(rep2.backoffs_reset_on_recovery, 1)
                self.assertEqual(len(ad.searched), 2)


if __name__ == "__main__":
    unittest.main()
