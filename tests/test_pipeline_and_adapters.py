from __future__ import annotations

from pathlib import Path
import sqlite3
import tempfile
from typing import Any
import unittest

from requests.adapters import BaseAdapter

from tendd.adapters.base import ArrClientError, HttpClient, inspect_arr_manual_import, path_inside
from tendd.adapters.clients import ProwlarrClient, QbitClient
from tendd.adapters.notify import send_alert
from tendd.adapters.radarr import RadarrAdapter
from tendd.adapters.sonarr import SonarrAdapter
from tendd.app.pipeline import _triage_adapter_queue, run_pass
from tendd.domain.config import Config
from tendd.domain.models import CycleReport, GuardCheck, ManualImportCandidate, QueueRelease, TorrentHealth, TriageKind, UnitKind, WorkUnit
from tendd.engine.ledger import Ledger
from unittest.mock import patch
import requests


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

            with Ledger(tmp_path / "tendd.db") as ledger:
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
            db = tmp_path / "tendd.db"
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
                    qbit=stalled_qbit,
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
                    qbit=healthy_qbit,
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
                    ),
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

            with Ledger(tmp_path / "tendd.db") as ledger:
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

    def test_qbit_rejects_http_200_fails_login_and_prowlarr_handles_null_names(self) -> None:
        class _Resp:
            status_code = 200
            text = "Fails."

            def raise_for_status(self) -> None:
                pass

        class _AuthFailSession:
            def post(self, *args: Any, **kwargs: Any) -> _Resp:
                return _Resp()

            def get(self, *args: Any, **kwargs: Any) -> Any:
                raise AssertionError("get should not run after rejected login")

            def close(self) -> None:
                pass

        cfg = Config(qbit_url="http://qbit:8080", qbit_user="admin", qbit_pass="wrong")
        with QbitClient(cfg, session=_AuthFailSession()) as qbit:  # type: ignore[arg-type]
            with self.assertRaises(ArrClientError) as ctx:
                qbit.active_downloading_count()
            self.assertIn("authentication rejected", str(ctx.exception))

        class _ProwlarrHttp:
            def get_json(self, path: str, params: dict | None = None) -> Any:
                if path == "/api/v1/indexer":
                    return [{"id": 7, "enable": True, "name": None, "protocol": "usenet"}]
                return [{"indexerId": 7}]

            def close(self) -> None:
                pass

        with ProwlarrClient(Config(), http=_ProwlarrHttp()) as pr:  # type: ignore[arg-type]
            summary = pr.indexer_summary()
            self.assertEqual(summary["failing_names"], ["indexer-7"])

    def test_sonarr_caches_tag_map_and_ignores_future_unaired_episodes(self) -> None:
        class _SonarrHttp:
            def __init__(self) -> None:
                self.calls: list[str] = []

            def get_json(self, path: str, params: dict | None = None) -> Any:
                self.calls.append(path)
                if path == "/api/v3/tag":
                    return [{"id": 1, "label": "drama"}]
                if path == "/api/v3/series":
                    return [
                        {
                            "id": 42,
                            "title": "Airing Show",
                            "monitored": True,
                            "seriesType": "standard",
                            "tags": [1],
                            "seasons": [
                                {"seasonNumber": 1, "monitored": True, "statistics": {"episodeCount": 5, "episodeFileCount": 4}}
                            ],
                        }
                    ]
                if path == "/api/v3/episode":
                    return [
                        {"id": 101, "seasonNumber": 1, "monitored": True, "hasFile": False, "airDateUtc": "2023-11-01T00:00:00Z"},
                        {"id": 102, "seasonNumber": 1, "monitored": True, "hasFile": False, "airDateUtc": "2099-01-01T00:00:00Z"},
                    ]
                if path == "/api/v3/wanted/cutoff":
                    return {"records": [{"seriesId": 42, "seasonNumber": 1, "series": {"id": 42, "title": "Airing Show", "tags": [1]}}]}
                raise AssertionError(f"unexpected path: {path}")

            def close(self) -> None:
                pass

        http = _SonarrHttp()
        with SonarrAdapter(Config(enable_cutoff_upgrades=True), http=http) as ad:  # type: ignore[arg-type]
            missing = ad.list_missing_units(now=1_700_000_000.0)
            upgrades = ad.list_cutoff_upgrade_units()
            self.assertEqual(len(missing), 1)
            self.assertEqual(missing[0].kind, UnitKind.EPISODE)
            self.assertEqual(missing[0].episode_ids, (101,))
            self.assertEqual(len(upgrades), 1)
            # Tag map fetched ONCE across both list_missing_units and list_cutoff_upgrade_units
            self.assertEqual(http.calls.count("/api/v3/tag"), 1)
        # The filesystem root must never count as a containing download folder (manual-import safety)
        self.assertFalse(path_inside("/a/b", "/"))

    def test_triage_still_alerts_human_review_after_action_cap_and_notify_scrubs_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            now = 1_700_000_000.0
            r_fail = QueueRelease(
                service="sonarr",
                download_id="dl_fail",
                queue_ids=(1,),
                title="Fail.S01",
                protocol="usenet",
                status="failed",
                tracked_status="error",
                tracked_state="failedPending",
                output_path="",
                target_id=10,
                messages=("Unpack failed",),
                added_epoch=now - 5000,
            )
            r_review = QueueRelease(
                service="sonarr",
                download_id="dl_rev",
                queue_ids=(2,),
                title="Review.S01",
                protocol="usenet",
                status="completed",
                tracked_status="warning",
                tracked_state="importBlocked",
                output_path="/downloads/rev",
                target_id=20,
                messages=("Automatic import is not possible.",),
                added_epoch=now - 5000,
            )
            ad = _FakeAdapter("sonarr", [], [r_fail, r_review])
            cfg = Config(
                apply=True,
                state_dir=str(tmp_path),
                max_triage_actions_per_cycle=1,
                require_healthy_indexer=False,
                notify_webhook_url="https://ntfy.example/topic?token=TopSecret99",
            )
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            alerts: list[str] = []
            with Ledger(tmp_path / "tendd.db") as ledger:
                with patch("tendd.app.pipeline.send_alert", side_effect=lambda *a, **kw: alerts.append(kw["alert_key"]) or True):
                    rep = run_pass(
                        cfg,
                        ledger,
                        adapters=[ad],
                        now=now,
                        path_exists_fn=lambda _: True,
                        storage_guard_fn=ok_storage,
                    )
                self.assertEqual(len(rep.triage_executed), 1)
                self.assertIn("human_review:1", alerts)

                # Verify notify.send_alert scrubs webhook secrets from warning logs
                with patch("tendd.adapters.notify.requests.post", side_effect=requests.ConnectionError("failed url=https://ntfy.example/topic?token=TopSecret99")):
                    with self.assertLogs("tendd.adapters.notify", level="WARNING") as logs:
                        sent = send_alert(cfg, ledger, alert_key="k1", title="t", body="b", now=now)
                self.assertFalse(sent)
                joined = "\n".join(logs.output)
                self.assertNotIn("TopSecret99", joined)
                self.assertIn("REDACTED", joined)

    def test_partial_adapter_outage_does_not_wipe_stalled_strikes(self) -> None:
        class _FailingAdapter(_FakeAdapter):
            def list_missing_units(self) -> list[WorkUnit]:
                raise ArrClientError("sonarr temporarily unreachable")

        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            now = 1_700_000_000.0
            cfg = Config(apply=True, state_dir=str(tmp_path), require_healthy_indexer=False)
            ok_storage = lambda _: GuardCheck("storage", True, "ok")

            with Ledger(tmp_path / "tendd.db") as ledger:
                ledger.record_stalled_strike("sonarr_stalled_hash", now=now - 1800)
                ledger.record_stalled_strike("sonarr_stalled_hash", now=now - 900)
                self.assertEqual(ledger.get_stalled_strikes("sonarr_stalled_hash"), 2)

                rep = run_pass(
                    cfg,
                    ledger,
                    adapters=[_FailingAdapter("sonarr", []), _FakeAdapter("radarr", [])],
                    now=now,
                    storage_guard_fn=ok_storage,
                )
                self.assertTrue(rep.errors)
                self.assertEqual(ledger.get_stalled_strikes("sonarr_stalled_hash"), 2)


_NOW = 1_700_000_000.0


def _ok_storage(_cfg: Config) -> GuardCheck:
    return GuardCheck("storage", True, "ok")


def _season_unit(key: str = "sonarr:season:7:2", target_id: int = 7) -> WorkUnit:
    return WorkUnit(key, "sonarr", UnitKind.SEASON, "Curb S02", target_id, "Curb", 2, (), 2, 10)


def _failed_release(download_id: str = "dl1", target_id: int = 10) -> QueueRelease:
    return QueueRelease(
        service="sonarr",
        download_id=download_id,
        queue_ids=(1,),
        title="Fail.S01",
        protocol="usenet",
        status="failed",
        tracked_status="error",
        tracked_state="failedPending",
        output_path="",
        target_id=target_id,
        messages=("Unpack failed",),
        added_epoch=_NOW - 5000,
    )


class _RouteTransport(BaseAdapter):
    """requests transport answering HTTP 200 with canned bodies keyed by (method, path)."""

    def __init__(self, routes: dict[tuple[str, str], bytes]) -> None:
        super().__init__()
        self.routes = routes

    def send(
        self,
        request: requests.PreparedRequest,
        stream: bool = False,
        timeout: Any = None,
        verify: Any = True,
        cert: Any = None,
        proxies: Any = None,
    ) -> requests.Response:
        resp = requests.Response()
        resp.status_code = 200
        resp._content = self.routes.get((request.method or "GET", request.path_url.split("?", 1)[0]), b"[]")
        resp.url = request.url or ""
        resp.request = request
        return resp

    def close(self) -> None:
        pass


class _Prowlarr:
    def __init__(self, healthy: list[str], failing: list[str]) -> None:
        self._h, self._f = healthy, failing

    def indexer_summary(self) -> dict[str, Any]:
        return {
            "enabled_count": len(self._h) + len(self._f),
            "healthy_count": len(self._h),
            "healthy_names": list(self._h),
            "failing_names": list(self._f),
            "healthy_usenet": len(self._h),
            "healthy_torrent": 0,
        }


class ReviewRegressionTests(unittest.TestCase):
    """Regressions found reviewing the SOLID/clean-code audit refactor."""

    def test_non_http_error_from_queue_removal_does_not_abort_pass(self) -> None:
        class _KeyErrorAdapter(_FakeAdapter):
            def remove_queue_release(self, release: QueueRelease, **_kw: Any) -> None:
                raise KeyError("ids")

        with tempfile.TemporaryDirectory() as td:
            cfg = Config(apply=True, state_dir=td, require_healthy_indexer=False)
            ad = _KeyErrorAdapter("sonarr", [_season_unit()], [_failed_release()])
            with Ledger(Path(td) / "tendd.db") as ledger:
                rep = run_pass(cfg, ledger, adapters=[ad], now=_NOW, storage_guard_fn=_ok_storage)
                self.assertEqual(len(rep.errors), 1)
                self.assertIn("failed for Fail.S01", rep.errors[0])
                self.assertEqual(rep.triage_executed, [])
                self.assertEqual(ledger.target_triage_count("sonarr", 10, now=_NOW), 0)
                self.assertEqual(ad.searched, ["sonarr:season:7:2"])
                self.assertIsNotNone(ledger.load_json("last_report"))

    def test_record_failure_after_upstream_triage_is_reported_and_pass_continues(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(apply=True, state_dir=td, require_healthy_indexer=False)
            ad = _FakeAdapter("sonarr", [_season_unit()], [_failed_release()])
            with Ledger(Path(td) / "tendd.db") as ledger:
                with patch.object(ledger, "record_triage", side_effect=sqlite3.OperationalError("database is locked")):
                    rep = run_pass(
                        cfg, ledger, adapters=[ad], now=_NOW, storage_guard_fn=_ok_storage, path_exists_fn=lambda _p: True
                    )
                # The queue item WAS removed upstream: that must be visible, not reported as a plain failure
                self.assertEqual(ad.removed, [("dl1", True, True)])
                self.assertEqual([t["action"] for t in rep.triage_executed], ["stalled_or_failed"])
                self.assertEqual(len(rep.errors), 1)
                self.assertIn("executed upstream", rep.errors[0])
                self.assertIn("recording it failed: database is locked", rep.errors[0])
                self.assertEqual(ad.searched, ["sonarr:season:7:2"])
                self.assertIsNotNone(ledger.load_json("last_report"))

    def test_each_triage_bookkeeping_step_runs_even_if_another_fails(self) -> None:
        """A failed release on a backed-off target: record, strike clear and re-search reset are independent."""
        for failing_step in ("record_triage", "clear_stalled_strike", "reset_unit_backoff"):
            with self.subTest(failing_step=failing_step), tempfile.TemporaryDirectory() as td:
                cfg = Config(apply=True, state_dir=td, require_healthy_indexer=False)
                units = [_season_unit("sonarr:season:10:1", 10), _season_unit("sonarr:season:10:2", 10)]
                ad = _FakeAdapter("sonarr", units, [_failed_release("dl1", 10)])
                with Ledger(Path(td) / "tendd.db") as ledger:
                    for u in units:
                        ledger.sync_unit(u.key, "sonarr", "season", u.title, 10, False, 2, now=_NOW - 60)
                        ledger.record_search(u.key, "sonarr", False, (24,), 0.0, False, "x", now=_NOW - 60)
                    ledger.record_stalled_strike("dl1", now=_NOW - 60)
                    with patch.object(
                        ledger, failing_step, side_effect=sqlite3.OperationalError("database is locked")
                    ) as failing:
                        rep = run_pass(cfg, ledger, adapters=[ad], now=_NOW, storage_guard_fn=_ok_storage)
                    # A failing step is attempted once per item (no busy-timeout per unit on a locked DB)
                    self.assertEqual(failing.call_count, 1)

                    self.assertEqual(ad.removed, [("dl1", True, True)])
                    self.assertEqual(len(rep.triage_executed), 1)
                    self.assertEqual(len(rep.errors), 1)
                    self.assertIn("executed upstream", rep.errors[0])
                    recorded = ledger.target_triage_count("sonarr", 10, now=_NOW)
                    self.assertEqual(recorded, 0 if failing_step == "record_triage" else 1)
                    strikes = ledger.get_stalled_strikes("dl1")
                    self.assertEqual(strikes, 1 if failing_step == "clear_stalled_strike" else 0)
                    # Release was removed with skip_redownload + blocklist: the target must be re-searched now
                    if failing_step == "reset_unit_backoff":
                        self.assertEqual(ad.searched, [])
                    else:
                        self.assertEqual(len(ad.searched), 1)  # planner: one search per series per pass
                        for u in units:
                            if u.key not in ad.searched:
                                state = ledger.get_unit_state(u.key)
                                assert state is not None
                                self.assertEqual(state.attempts, 0)  # backoff reset, eligible next pass

    def test_triage_strike_bookkeeping_is_one_atomic_transaction(self) -> None:
        def _stalled(download_id: str) -> QueueRelease:
            return QueueRelease(
                service="sonarr",
                download_id=download_id,
                queue_ids=(1,),
                title=download_id,
                protocol="torrent",
                status="downloading",
                tracked_status="ok",
                tracked_state="downloading",
                output_path="",
                target_id=1,
            )

        torrents = {d: TorrentHealth(d, "stalledDL", 0, 0, 0.1, ()) for d in ("aa", "bb")}
        with tempfile.TemporaryDirectory() as td:
            with Ledger(Path(td) / "tendd.db") as ledger:
                real_strike = ledger.record_stalled_strike

                def _second_fails(download_id: str, now: float | None = None) -> int:
                    if download_id == "bb":
                        raise sqlite3.OperationalError("disk I/O error")
                    return real_strike(download_id, now=now)

                with patch.object(ledger, "record_stalled_strike", side_effect=_second_fails):
                    with self.assertRaises(sqlite3.OperationalError):
                        _triage_adapter_queue(
                            _FakeAdapter("sonarr", []),
                            [_stalled("aa"), _stalled("bb")],
                            Config(apply=True, state_dir=td),
                            ledger,
                            torrents,
                            CycleReport(started_at=_NOW, apply=True),
                            set(),
                            set(),
                            apply=True,
                            read_only=False,
                            now=_NOW,
                            path_exists_fn=lambda _p: True,
                        )
                # All-or-nothing: the strike recorded for "aa" was rolled back with the failed batch
                self.assertEqual(ledger.get_stalled_strikes("aa"), 0)

    def test_record_search_failure_does_not_skip_remaining_searches(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(apply=True, state_dir=td, require_healthy_indexer=False)
            ad = _FakeAdapter("sonarr", [_season_unit("sonarr:season:1:2", 1), _season_unit("sonarr:season:2:2", 2)])
            with Ledger(Path(td) / "tendd.db") as ledger:
                real_record = ledger.record_search
                calls = {"n": 0}

                def _flaky(*args: Any, **kwargs: Any) -> float:
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise sqlite3.OperationalError("database is locked")
                    return real_record(*args, **kwargs)

                with patch.object(ledger, "record_search", side_effect=_flaky):
                    rep = run_pass(cfg, ledger, adapters=[ad], now=_NOW, storage_guard_fn=_ok_storage)
                self.assertEqual(len(ad.searched), 2)
                self.assertEqual(len(rep.errors), 1)
                self.assertIn("triggered", rep.errors[0])
                self.assertEqual(len(rep.searches_executed), 2)
                self.assertEqual([s["action"] for s in rep.searches_executed], ["searched", "searched"])
                self.assertIn(rep.searches_executed[0]["key"], rep.errors[0])
                self.assertIsNone(rep.searches_executed[0]["next_eligible_at"])
                self.assertIsInstance(rep.searches_executed[1]["next_eligible_at"], int)
                self.assertIsNotNone(ledger.load_json("last_report"))

    def test_http_and_qbit_clients_wrap_every_failure_in_arr_client_error(self) -> None:
        http = HttpClient("http://sonarr", headers={"X-Api-Key": "k"})
        with patch.object(http.session, "request", side_effect=TypeError("boom apikey=Hunter2")):
            with self.assertRaises(ArrClientError) as ctx:
                http.get_json("/api/v3/series")
        self.assertNotIn("Hunter2", str(ctx.exception))
        http.close()

        class _OsErrorSession:
            def get(self, *args: Any, **kwargs: Any) -> Any:
                raise OSError("socket closed")

            def close(self) -> None:
                pass

        with QbitClient(Config(qbit_url="http://qbit:8080"), session=_OsErrorSession()) as qbit:  # type: ignore[arg-type]
            with self.assertRaises(ArrClientError):
                qbit.active_downloading_count()

    def test_send_alert_never_raises(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td, notify_webhook_url="https://ntfy.example/topic")
            with Ledger(Path(td) / "tendd.db") as ledger:
                with patch("tendd.adapters.notify.requests.post", side_effect=KeyError("unexpected")):
                    self.assertFalse(send_alert(cfg, ledger, alert_key="a", title="t", body="b", now=_NOW))
                errors: list[str] = []
                with patch.object(ledger, "can_notify", side_effect=sqlite3.OperationalError("database is locked")):
                    self.assertFalse(send_alert(cfg, ledger, alert_key="b", title="t", body="b", now=_NOW, errors=errors))
                self.assertEqual(errors, ["alert b could not be sent: database is locked"])

    def test_malware_alert_webhook_outage_is_log_only_but_ledger_error_is_reported(self) -> None:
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
        qbit = _FakeQbitOracle({"deadbeef": TorrentHealth("deadbeef", "downloading", 1000, 5, 0.2, ("x.mkv.lnk",))})
        outage = requests.ConnectionError(
            "HTTPConnectionPool(host='127.0.0.1', port=9): Max retries exceeded with url: /s3cret-topic-xyz"
        )
        scenarios: list[tuple[str, Any, list[str]]] = [
            # Webhook unreachable: log only, like base -> rc 0, no consecutive-failure / unhealthy cascade
            ("webhook_outage", patch("tendd.adapters.notify.requests.post", side_effect=outage), []),
            # Ledger error in the cooldown check: surfaced (base exited 2 here too)
            (
                "ledger_error",
                patch.object(Ledger, "can_notify", side_effect=sqlite3.OperationalError("database is locked")),
                ["alert malware:deadbeef could not be sent: database is locked"],
            ),
        ]
        for name, failure, want_errors in scenarios:
            with self.subTest(name), tempfile.TemporaryDirectory() as td:
                cfg = Config(
                    apply=True,
                    state_dir=td,
                    require_healthy_indexer=False,
                    block_malware_torrents=True,
                    notify_webhook_url="http://127.0.0.1:9/s3cret-topic-xyz",
                )
                ad = _FakeAdapter("sonarr", [], [rel])
                with Ledger(Path(td) / "tendd.db") as ledger:
                    with failure, self.assertLogs("tendd.adapters.notify", level="WARNING"):
                        rep = run_pass(cfg, ledger, adapters=[ad], qbit=qbit, now=_NOW, storage_guard_fn=_ok_storage)
                    self.assertEqual(ad.removed, [("deadbeef", True, True)])
                    self.assertEqual(ledger.target_triage_count("sonarr", 10, now=_NOW), 1)
                    self.assertEqual(rep.errors, want_errors)
                    self.assertNotIn("s3cret-topic-xyz", str(ledger.load_json("last_report")))

    def test_webhook_failure_log_redacts_url_path_query_and_userinfo(self) -> None:
        url = "https://alice:pa55word@ntfy.example/s3cret-topic-xyz?auth=QueryTok"
        exc = requests.ConnectionError(
            "HTTPSConnectionPool(host='ntfy.example', port=443): Max retries exceeded with url: "
            "/s3cret-topic-xyz?auth=QueryTok (Caused by NewConnectionError('Failed to establish a new connection: "
            f"[Errno 111] Connection refused')) while posting to {url}"
        )
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td, notify_webhook_url=url)
            with Ledger(Path(td) / "tendd.db") as ledger:
                errors: list[str] = []
                with patch("tendd.adapters.notify.requests.post", side_effect=exc):
                    with self.assertLogs("tendd.adapters.notify", level="WARNING") as logs:
                        sent = send_alert(cfg, ledger, alert_key="k", title="t", body="b", now=_NOW, errors=errors)
        self.assertFalse(sent)
        self.assertEqual(errors, [])
        joined = "\n".join(logs.output)
        for secret in ("s3cret-topic-xyz", "QueryTok", "alice", "pa55word"):
            self.assertNotIn(secret, joined)
        self.assertIn("Connection refused", joined)  # diagnostics survive redaction

    def test_empty_http_200_body_fails_get_and_does_not_prune_tracked_units(self) -> None:
        http = HttpClient("http://sonarr", headers={"X-Api-Key": "k"})
        http.session.mount(
            "http://",
            _RouteTransport(
                {
                    ("GET", "/api/v3/tag"): b"[]",
                    ("GET", "/api/v3/series"): b"",
                    ("GET", "/api/v3/queue"): b'{"records":[],"totalRecords":0}',
                    ("GET", "/api/v3/command"): b"[]",
                    ("POST", "/api/v3/command"): b"",
                }
            ),
        )
        with self.assertRaises(ArrClientError):
            http.get_json("/api/v3/series")
        # POST keeps its pre-refactor contract: an empty acknowledgement body is {}
        self.assertEqual(http.post_json("/api/v3/command", {"name": "x"}), {})

        with tempfile.TemporaryDirectory() as td:
            cfg = Config(
                apply=True,
                state_dir=td,
                require_healthy_indexer=False,
                enable_cutoff_upgrades=False,
                sonarr_url="http://sonarr",
                sonarr_api_key="k",
            )
            with Ledger(Path(td) / "tendd.db") as ledger:
                ledger.sync_unit("sonarr:season:42:1", "sonarr", "season", "Show S01", 42, False, 5, now=_NOW - 10)
                ledger.record_search("sonarr:season:42:1", "sonarr", False, (24,), 0.0, False, "x", now=_NOW - 10)
                rep = run_pass(cfg, ledger, adapters=[SonarrAdapter(cfg, http=http)], now=_NOW, storage_guard_fn=_ok_storage)
                state = ledger.get_unit_state("sonarr:season:42:1")
                self.assertIsNotNone(state)
                assert state is not None
                self.assertEqual(state.attempts, 1)
                self.assertTrue(any("sonarr sync failed" in e for e in rep.errors))
        http.close()

    def test_manual_import_never_treats_root_output_path_as_download_folder(self) -> None:
        self.assertFalse(path_inside("/media/TV/Show/S01E01.mkv", "/"))
        self.assertTrue(path_inside("/dl/Show/S01E01.mkv", "/dl/Show/"))
        self.assertFalse(path_inside("/dl/ShowX/S01E01.mkv", "/dl/Show"))

        class _LibraryFallbackHttp:
            def get_json(self, path: str, params: dict | None = None) -> Any:
                return [
                    {
                        "path": "/media/TV/Show/Season 1/S01E01.mkv",
                        "series": {"id": 5},
                        "seasonNumber": 1,
                        "episodes": [{"id": 9}],
                        "quality": {},
                        "languages": [],
                        "rejections": [],
                    }
                ]

        rel = QueueRelease(
            service="sonarr",
            download_id="d",
            queue_ids=(1,),
            title="t",
            protocol="usenet",
            status="completed",
            tracked_status="warning",
            tracked_state="importBlocked",
            output_path="/",
            target_id=5,
        )
        cands = inspect_arr_manual_import(
            _LibraryFallbackHttp(),  # type: ignore[arg-type]
            rel,
            id_param="seriesId",
            entity_key="series",
            require_episodes=True,
        )
        self.assertEqual(cands, [])

    def test_shadow_mode_tracks_each_indexer_failure_and_recovery_once(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(apply=False, state_dir=td, require_healthy_indexer=True)
            with Ledger(Path(td) / "tendd.db") as ledger:
                steps = [
                    (["B"], ["A"], [], ["A"]),
                    (["A"], ["B"], ["A"], ["B"]),
                    (["A"], ["B"], [], ["B"]),
                    (["A", "B"], [], ["B"], []),
                ]
                for i, (healthy, failing, want_recovered, want_stored) in enumerate(steps):
                    rep = run_pass(
                        cfg,
                        ledger,
                        adapters=[_FakeAdapter("sonarr", [])],
                        prowlarr=_Prowlarr(healthy, failing),
                        now=_NOW + i * 60,
                        storage_guard_fn=_ok_storage,
                    )
                    self.assertEqual(rep.recovered_indexers, want_recovered, f"pass {i}")
                    self.assertEqual(ledger.load_json("last_failing_indexers"), want_stored, f"pass {i}")

    def test_recovery_seen_in_shadow_mode_resets_backoffs_on_next_apply_pass(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(apply=True, state_dir=td, require_healthy_indexer=True, backoff_jitter_frac=0.0)
            unit = _season_unit()
            ad = _FakeAdapter("sonarr", [unit])
            with Ledger(Path(td) / "tendd.db") as ledger:

                def _pass(offset: float, healthy: list[str], failing: list[str], apply: bool) -> Any:
                    return run_pass(
                        cfg,
                        ledger,
                        adapters=[ad],
                        prowlarr=_Prowlarr(healthy, failing),
                        apply_override=apply,
                        now=_NOW + offset,
                        storage_guard_fn=_ok_storage,
                    )

                _pass(0, ["B"], ["A"], True)  # searched while A failing -> 24h backoff tagged with A
                self.assertEqual(ad.searched, [unit.key])

                shadow = _pass(3600, ["A", "B"], [], False)
                self.assertEqual(shadow.recovered_indexers, ["A"])
                self.assertEqual(shadow.backoffs_reset_on_recovery, 0)
                state = ledger.get_unit_state(unit.key)
                assert state is not None
                self.assertEqual(state.attempts, 1)  # shadow mode never touches backoffs

                self.assertEqual(_pass(7200, ["A", "B"], [], False).recovered_indexers, [])

                live = _pass(10800, ["A", "B"], [], True)
                self.assertEqual(live.recovered_indexers, ["A"])  # report names what the reset acted on
                self.assertEqual(live.backoffs_reset_on_recovery, 1)
                self.assertEqual(ad.searched, [unit.key, unit.key])
                self.assertEqual(ledger.load_json("pending_recovered_indexers"), [])

    def test_triage_holds_no_db_write_lock_during_manual_import_inspection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "tendd.db"
            cfg = Config(apply=True, state_dir=td, require_healthy_indexer=False)
            stalled = QueueRelease(
                service="sonarr",
                download_id="aa",
                queue_ids=(1,),
                title="T1",
                protocol="torrent",
                status="downloading",
                tracked_status="ok",
                tracked_state="downloading",
                output_path="",
                target_id=1,
            )
            blocked = QueueRelease(
                service="sonarr",
                download_id="bb",
                queue_ids=(2,),
                title="T2",
                protocol="usenet",
                status="completed",
                tracked_status="warning",
                tracked_state="importBlocked",
                output_path="/dl/T2",
                target_id=2,
                added_epoch=_NOW - 100,
            )
            concurrent: list[str] = []

            class _ProbingAdapter(_FakeAdapter):
                def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
                    other = sqlite3.connect(str(db), timeout=0.3)
                    try:
                        other.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('probe', '1')")
                        other.commit()
                        concurrent.append("ok")
                    except sqlite3.OperationalError as exc:
                        concurrent.append(f"failed: {exc}")
                    finally:
                        other.close()
                    return []

            qbit = _FakeQbitOracle({"aa": TorrentHealth("aa", "stalledDL", 0, 0, 0.1, ())})
            with Ledger(db) as ledger:
                run_pass(
                    cfg,
                    ledger,
                    adapters=[_ProbingAdapter("sonarr", [], [stalled, blocked])],
                    qbit=qbit,
                    now=_NOW,
                    storage_guard_fn=_ok_storage,
                    path_exists_fn=lambda _p: True,
                )
                self.assertEqual(concurrent, ["ok"])
                self.assertEqual(ledger.get_stalled_strikes("aa"), 1)

    def test_send_alert_post_delivery_bookkeeping_failure_reports_delivered_and_returns_true(self) -> None:
        class _OkResp:
            def raise_for_status(self) -> None:
                pass

        for failing_method in ("mark_notified", "record_audit"):
            with self.subTest(failing_method=failing_method), tempfile.TemporaryDirectory() as td:
                cfg = Config(state_dir=td, notify_webhook_url="https://ntfy.example/s3cret-topic")
                errors: list[str] = []
                with Ledger(Path(td) / "tendd.db") as ledger:
                    with (
                        patch("tendd.adapters.notify.requests.post", return_value=_OkResp()),
                        patch.object(
                            ledger,
                            failing_method,
                            side_effect=sqlite3.OperationalError("database is locked for /s3cret-topic"),
                        ),
                        self.assertLogs("tendd.adapters.notify", level="WARNING") as logs,
                    ):
                        sent = send_alert(
                            cfg,
                            ledger,
                            alert_key="k_post",
                            title="Alert title",
                            body="Alert body",
                            now=_NOW,
                            errors=errors,
                        )
                self.assertTrue(sent)
                self.assertEqual(
                    errors,
                    ["alert k_post delivered but ledger bookkeeping failed: database is locked for REDACTED"],
                )
                joined = "\n".join(logs.output)
                self.assertIn("delivered", joined)
                self.assertIn("bookkeeping failed", joined)
                self.assertNotIn("could not be sent", joined)
                self.assertNotIn("s3cret-topic", joined)

    def test_pipeline_alert_errors_wiring_preserves_webhook_outage_isolation(self) -> None:
        class _OkResp:
            def raise_for_status(self) -> None:
                pass

        review_rel = QueueRelease(
            service="sonarr",
            download_id="dl_rev",
            queue_ids=(1,),
            title="Review.S01",
            protocol="usenet",
            status="completed",
            tracked_status="warning",
            tracked_state="importBlocked",
            output_path="/downloads/rev",
            target_id=20,
            messages=("Automatic import is not possible.",),
            added_epoch=_NOW - 5000,
        )
        scenarios: list[tuple[str, list[QueueRelease], Any, Any, str]] = [
            ("indexer_outage", [], _Prowlarr(["A"], ["B"]), _ok_storage, "indexer_failing:B"),
            ("human_review", [review_rel], None, _ok_storage, "human_review:1"),
            (
                "storage_guard",
                [],
                None,
                lambda _c: GuardCheck("storage", False, "low disk"),
                "guard_storage_failed",
            ),
        ]
        for name, queue, prowlarr, storage_fn, expected_key in scenarios:
            with self.subTest(scenario=name, mode="webhook_outage"), tempfile.TemporaryDirectory() as td:
                cfg = Config(
                    apply=True,
                    state_dir=td,
                    require_healthy_indexer=prowlarr is not None,
                    notify_webhook_url="https://ntfy.example/s3cret-topic",
                )
                with Ledger(Path(td) / "tendd.db") as ledger:
                    with (
                        patch("tendd.adapters.notify.requests.post", side_effect=requests.ConnectionError("down")),
                        self.assertLogs("tendd.adapters.notify", level="WARNING"),
                    ):
                        rep = run_pass(
                            cfg,
                            ledger,
                            adapters=[_FakeAdapter("sonarr", [], queue)],
                            prowlarr=prowlarr,
                            now=_NOW,
                            path_exists_fn=lambda _p: True,
                            storage_guard_fn=storage_fn,
                        )
                self.assertEqual(rep.errors, [])

            with self.subTest(scenario=name, mode="bookkeeping_error"), tempfile.TemporaryDirectory() as td:
                cfg = Config(
                    apply=True,
                    state_dir=td,
                    require_healthy_indexer=prowlarr is not None,
                    notify_webhook_url="https://ntfy.example/s3cret-topic",
                )
                with Ledger(Path(td) / "tendd.db") as ledger:
                    with (
                        patch("tendd.adapters.notify.requests.post", return_value=_OkResp()),
                        patch.object(
                            ledger,
                            "mark_notified",
                            side_effect=sqlite3.OperationalError("database is locked"),
                        ),
                        self.assertLogs("tendd.adapters.notify", level="WARNING"),
                    ):
                        rep = run_pass(
                            cfg,
                            ledger,
                            adapters=[_FakeAdapter("sonarr", [], queue)],
                            prowlarr=prowlarr,
                            now=_NOW,
                            path_exists_fn=lambda _p: True,
                            storage_guard_fn=storage_fn,
                        )
                self.assertEqual(
                    rep.errors,
                    [f"alert {expected_key} delivered but ledger bookkeeping failed: database is locked"],
                )

    def test_radarr_skips_movies_with_missing_or_zero_id(self) -> None:
        movies = [
            {"title": "Missing ID", "monitored": True, "hasFile": False, "isAvailable": True},
            {"id": None, "title": "Null ID", "monitored": True, "hasFile": False, "isAvailable": True},
            {"id": 0, "title": "Zero ID", "monitored": True, "hasFile": False, "isAvailable": True},
            {"id": -3, "title": "Negative ID", "monitored": True, "hasFile": False, "isAvailable": True},
            {"id": 42, "title": "Valid Movie", "year": 2024, "monitored": True, "hasFile": False, "isAvailable": True},
        ]

        class _RadarrHttp:
            def get_json(self, path: str, params: dict | None = None) -> Any:
                if path == "/api/v3/tag":
                    return []
                if path == "/api/v3/movie":
                    return movies
                if path == "/api/v3/wanted/cutoff":
                    return {"records": movies}
                raise AssertionError(f"unexpected path: {path}")

            def close(self) -> None:
                pass

        with RadarrAdapter(Config(enable_cutoff_upgrades=True), http=_RadarrHttp()) as rad:  # type: ignore[arg-type]
            missing = rad.list_missing_units()
            upgrades = rad.list_cutoff_upgrade_units()
        self.assertEqual([u.key for u in missing], ["radarr:movie:42"])
        self.assertEqual([u.key for u in upgrades], ["radarr:upgrade:movie:42"])


if __name__ == "__main__":
    unittest.main()
