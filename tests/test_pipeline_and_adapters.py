from __future__ import annotations

from pathlib import Path
import tempfile
from typing import Any
import unittest

from keeparr.adapters.base import ArrClientError
from keeparr.adapters.clients import QbitClient
from keeparr.adapters.radarr import RadarrAdapter
from keeparr.adapters.sonarr import SonarrAdapter
from keeparr.config import Config
from keeparr.ledger import Ledger
from keeparr.models import GuardCheck, ManualImportCandidate, QueueRelease, TorrentHealth, TriageKind, UnitKind, WorkUnit
from keeparr.pipeline import run_pass


class _FakeAdapter:
    def __init__(
        self,
        name: str,
        units: list[WorkUnit],
        queue: list[QueueRelease] | None = None,
        manual_candidates: list[ManualImportCandidate] | None = None,
    ) -> None:
        self.name = name
        self._units = units
        self._queue = queue or []
        self._manual = manual_candidates or []
        self.searched: list[str] = []
        self.removed: list[tuple[str, bool, bool]] = []
        self.imported: list[int] = []

    def list_missing_units(self) -> list[WorkUnit]:
        return list(self._units)

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        return []

    def list_queue(self) -> list[QueueRelease]:
        return list(self._queue)

    def list_active_commands(self) -> int:
        return 0

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        return list(self._manual)

    def trigger_search(self, unit: WorkUnit) -> dict[str, Any]:
        self.searched.append(unit.key)
        return {"id": 999}

    def execute_manual_import(self, files: tuple[ManualImportCandidate, ...]) -> dict[str, Any]:
        self.imported.append(len(files))
        return {"id": 888}

    def remove_queue_release(
        self,
        release: QueueRelease,
        *,
        remove_from_client: bool,
        blocklist: bool,
        skip_redownload: bool = True,
    ) -> None:
        self.removed.append((release.download_id, remove_from_client, blocklist))


class _FakeProwlarr:
    def __init__(self, healthy: int) -> None:
        self._healthy = healthy

    def indexer_summary(self) -> dict[str, Any]:
        return {
            "enabled_count": 2,
            "healthy_count": self._healthy,
            "healthy_names": ["NZBgeek"] if self._healthy else [],
            "failing_names": ["Tabula Rasa"] if self._healthy < 2 else [],
            "healthy_usenet": self._healthy,
            "healthy_torrent": 0,
        }


class _FakeQbitOracle:
    def __init__(self, torrents: dict[str, TorrentHealth]) -> None:
        self._torrents = torrents

    def active_downloading_count(self) -> int:
        return 0

    def inspect_torrents(self, include_files: bool = True) -> dict[str, TorrentHealth]:
        return dict(self._torrents)


class PipelineAndAdapterTests(unittest.TestCase):
    def test_shadow_mode_never_mutates_and_live_mode_executes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            now = 1_700_000_000.0
            unit = WorkUnit("sonarr:season:7:2", "sonarr", UnitKind.SEASON, "Curb S02", 7, "Curb", 2, (), 2, 10)
            ghost = QueueRelease(
                service="sonarr",
                download_id="SAB_ghost",
                queue_ids=(11, 12),
                title="Death.Note.S01",
                protocol="usenet",
                status="completed",
                tracked_status="warning",
                tracked_state="importPending",
                output_path="/merged/Downloads/Complete/Death.Note.S01",
                target_id=99,
                messages=("No files found are eligible for import",),
                added_epoch=now - 10_000.0,
                episode_count=2,
            )
            ad = _FakeAdapter("sonarr", [unit], [ghost])
            cfg = Config(apply=False, state_dir=str(tmp_path), require_healthy_indexer=True)
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            with Ledger(tmp_path / "keeparr.db") as ledger:
                rep_shadow = run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    prowlarr=_FakeProwlarr(1),
                    now=now,
                    path_exists_fn=lambda _: False,
                    storage_guard_fn=ok_storage,
                )
                self.assertFalse(rep_shadow.apply)
                self.assertEqual(ad.searched, [])
                self.assertEqual(ad.removed, [])
                self.assertEqual(len(rep_shadow.searches_executed), 1)
                self.assertEqual(rep_shadow.searches_executed[0]["action"], "would_search")
                self.assertEqual(rep_shadow.triage_executed[0]["action"], "would_ghost_missing_path")
                self.assertEqual(ledger.get_unit_state("sonarr:season:7:2").attempts, 0)

                rep_live = run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    prowlarr=_FakeProwlarr(1),
                    apply_override=True,
                    now=now + 60,
                    path_exists_fn=lambda _: False,
                    storage_guard_fn=ok_storage,
                )
                self.assertTrue(rep_live.apply)
                self.assertEqual(ad.searched, ["sonarr:season:7:2"])
                self.assertEqual(ad.removed, [("SAB_ghost", True, True)])
                self.assertEqual(ledger.get_unit_state("sonarr:season:7:2").attempts, 1)

    def test_shadow_mode_previews_stalled_strikes_without_mutating_db_and_read_only_plan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            db = tmp_path / "keeparr.db"
            now = 1_700_000_000.0
            rel = QueueRelease(
                service="sonarr",
                download_id="deadbeef",
                queue_ids=(1,),
                title="Stalled.Show.S01E01",
                protocol="torrent",
                status="downloading",
                tracked_status="ok",
                tracked_state="downloading",
                output_path="",
                target_id=10,
            )
            unit = WorkUnit("sonarr:season:10:1", "sonarr", UnitKind.SEASON, "Stalled Show S01", 10, "Stalled Show", 1, (), 2, 10)
            cfg = Config(apply=False, state_dir=str(tmp_path), stalled_torrent_strikes=3, require_healthy_indexer=False)
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            with Ledger(db) as ledger:
                # Seed 2 existing strikes in persistent state
                ledger.record_stalled_strike("deadbeef", now=now - 3600)
                ledger.record_stalled_strike("deadbeef", now=now - 1800)
                self.assertEqual(ledger.get_stalled_strikes("deadbeef"), 2)

                # Shadow pass with stalled torrent previews 3rd strike -> would_stalled_or_failed, DB remains at 2
                stalled_qbit = _FakeQbitOracle(
                    {"deadbeef": TorrentHealth("deadbeef", "stalledDL", 0, 0, 0.1, ("ep01.mkv",))}
                )
                ad = _FakeAdapter("sonarr", [unit], [rel])
                rep_stalled = run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    qbit=stalled_qbit,  # type: ignore[arg-type]
                    now=now,
                    storage_guard_fn=ok_storage,
                )
                self.assertEqual(rep_stalled.triage_decisions[0].kind, TriageKind.STALLED_OR_FAILED)
                self.assertEqual(rep_stalled.triage_executed[0]["action"], "would_stalled_or_failed")
                self.assertEqual(ledger.get_stalled_strikes("deadbeef"), 2)

                # Shadow pass with healthy torrent MUST NOT clear persistent strike counter
                healthy_qbit = _FakeQbitOracle(
                    {"deadbeef": TorrentHealth("deadbeef", "downloading", 50000, 4, 0.5, ("ep01.mkv",))}
                )
                run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    qbit=healthy_qbit,  # type: ignore[arg-type]
                    now=now + 60,
                    storage_guard_fn=ok_storage,
                )
                self.assertEqual(ledger.get_stalled_strikes("deadbeef"), 2)

            # read_only=True pass must succeed against a strict SQLite PRAGMA query_only=ON connection!
            with Ledger(db, initialize=False, read_only=True) as ro_ledger:
                rep_ro = run_pass(
                    Config(apply=True, state_dir=str(tmp_path), stalled_torrent_strikes=3, require_healthy_indexer=False),
                    ro_ledger,
                    adapters=[_FakeAdapter("sonarr", [unit], [rel])],
                    qbit=_FakeQbitOracle(
                        {"deadbeef": TorrentHealth("deadbeef", "stalledDL", 0, 0, 0.1, ("ep01.mkv",))}
                    ),  # type: ignore[arg-type]
                    read_only=True,
                    now=now + 120,
                    storage_guard_fn=ok_storage,
                )
                self.assertFalse(rep_ro.apply)
                self.assertEqual(rep_ro.triage_decisions[0].kind, TriageKind.STALLED_OR_FAILED)

    def test_indexer_outage_skips_searches_without_advancing_backoff(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            now = 1_700_000_000.0
            unit = WorkUnit("sonarr:season:7:2", "sonarr", UnitKind.SEASON, "Curb S02", 7, "Curb", 2, (), 2, 10)
            ad = _FakeAdapter("sonarr", [unit])
            cfg = Config(apply=True, state_dir=str(tmp_path), require_healthy_indexer=True)
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            with Ledger(tmp_path / "keeparr.db") as ledger:
                rep = run_pass(
                    cfg,
                    ledger,
                    adapters=[ad],
                    prowlarr=_FakeProwlarr(0),
                    now=now,
                    storage_guard_fn=ok_storage,
                )
                self.assertFalse(rep.guards_ok)
                self.assertIsNotNone(rep.skipped_reason)
                self.assertEqual(ad.searched, [])
                self.assertEqual(ledger.get_unit_state("sonarr:season:7:2").attempts, 0)

    def test_sonarr_and_radarr_shared_manual_import_rejects_library_paths(self) -> None:
        """Guard against *arr's fallback that lists existing library files when download folder is missing."""

        class _FakeHttp:
            def __init__(self, payload: Any) -> None:
                self._payload = payload
                self.closed = False
                self.deleted: list[tuple[str, dict | None, dict | None]] = []

            def get_json(self, path: str, params: dict | None = None) -> Any:
                return self._payload

            def delete(self, path: str, params: dict | None = None, *, json_body: dict | None = None) -> None:
                self.deleted.append((path, params, json_body))

            def close(self) -> None:
                self.closed = True

        sonarr_http = _FakeHttp(
            [
                {
                    "path": "/merged/TV/Cowboy Bebop/Season 1/S01E01.mkv",
                    "series": {"id": 211},
                    "seasonNumber": 1,
                    "episodes": [{"id": 1001}],
                    "quality": {},
                    "languages": [],
                    "rejections": [],
                }
            ]
        )
        with SonarrAdapter(Config(), http=sonarr_http) as ad:  # type: ignore[arg-type]
            rel = QueueRelease(
                service="sonarr",
                download_id="SAB_cb",
                queue_ids=(1,),
                title="Cowboy Bebop",
                protocol="usenet",
                status="completed",
                tracked_status="warning",
                tracked_state="importBlocked",
                output_path="/merged/Downloads/Complete/Cowboy.Bebop",
                target_id=211,
            )
            self.assertEqual(ad.inspect_manual_import(rel), [])
        self.assertTrue(sonarr_http.closed)

        radarr_http = _FakeHttp(
            [
                {
                    "path": "/merged/Downloads/Complete/Dune/Dune.2021.mkv",
                    "movie": {"id": 55},
                    "quality": {"quality": {"id": 7}},
                    "languages": [{"id": 1}],
                    "rejections": [],
                }
            ]
        )
        with RadarrAdapter(Config(), http=radarr_http) as rad:  # type: ignore[arg-type]
            mrel = QueueRelease(
                service="radarr",
                download_id="SAB_dune",
                queue_ids=(7,),
                title="Dune (2021)",
                protocol="usenet",
                status="completed",
                tracked_status="warning",
                tracked_state="importBlocked",
                output_path="/merged/Downloads/Complete/Dune",
                target_id=55,
            )
            cands = rad.inspect_manual_import(mrel)
            self.assertEqual(len(cands), 1)
            self.assertEqual(cands[0].target_id, 55)
            rad.remove_queue_release(mrel, remove_from_client=True, blocklist=False)
            self.assertEqual(len(radarr_http.deleted), 1)
        self.assertTrue(radarr_http.closed)

    def test_qbit_client_scrubs_secrets_and_closes_session(self) -> None:
        class _FakeSession:
            def __init__(self) -> None:
                self.closed = False

            def post(self, *args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("auth failed for password=SuperSecret99&token=TokVal123 with SuperSecret99")

            def get(self, *args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("unexpected get")

            def close(self) -> None:
                self.closed = True

        fake_sess = _FakeSession()
        cfg = Config(qbit_url="http://qbit:8080", qbit_user="admin", qbit_pass="SuperSecret99")
        with QbitClient(cfg, session=fake_sess) as qbit:  # type: ignore[arg-type]
            with self.assertRaises(ArrClientError) as ctx:
                qbit.active_downloading_count()
            msg = str(ctx.exception)
            self.assertNotIn("SuperSecret99", msg)
            self.assertNotIn("TokVal123", msg)
            self.assertIn("REDACTED", msg)
        self.assertTrue(fake_sess.closed)


if __name__ == "__main__":
    unittest.main()
