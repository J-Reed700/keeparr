from __future__ import annotations

from pathlib import Path
from typing import Any

from keeparr.adapters.sonarr import SonarrAdapter
from keeparr.config import Config
from keeparr.ledger import Ledger
from keeparr.models import GuardCheck, ManualImportCandidate, QueueRelease, TriageKind, UnitKind, WorkUnit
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

    def health(self) -> list[dict[str, Any]]:
        return []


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


def test_shadow_mode_never_mutates_and_live_mode_executes(tmp_path: Path) -> None:
    now = 1_700_000_000.0
    unit = WorkUnit("sonarr:season:7:2", "sonarr", UnitKind.SEASON, "Curb S02", 7, 2, (), 2, 10)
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
        # Shadow pass: ZERO mutations, ZERO backoff advancement
        rep_shadow = run_pass(
            cfg,
            ledger,
            adapters=[ad],
            prowlarr=_FakeProwlarr(1),
            now=now,
            path_exists_fn=lambda _: False,
            storage_guard_fn=ok_storage,
        )
        assert rep_shadow.apply is False
        assert ad.searched == []
        assert ad.removed == []
        assert len(rep_shadow.searches_executed) == 1
        assert rep_shadow.searches_executed[0]["action"] == "would_search"
        assert rep_shadow.triage_executed[0]["action"] == "would_ghost_missing_path"
        assert ledger.get_unit_state("sonarr:season:7:2").attempts == 0

        # Live pass: executes search + ghost removal, advances backoff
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
        assert rep_live.apply is True
        assert ad.searched == ["sonarr:season:7:2"]
        assert ad.removed == [("SAB_ghost", True, True)]
        assert ledger.get_unit_state("sonarr:season:7:2").attempts == 1


def test_indexer_outage_skips_searches_without_advancing_backoff(tmp_path: Path) -> None:
    now = 1_700_000_000.0
    unit = WorkUnit("sonarr:season:7:2", "sonarr", UnitKind.SEASON, "Curb S02", 7, 2, (), 2, 10)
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
        assert not rep.guards_ok
        assert rep.skipped_reason is not None
        assert ad.searched == []
        assert ledger.get_unit_state("sonarr:season:7:2").attempts == 0


def test_sonarr_manual_import_rejects_library_paths_outside_output_path() -> None:
    """Guard against Sonarr's fallback that lists existing /merged/TV files when download folder is missing."""

    class _FakeHttp:
        def get_json(self, path: str, params: dict | None = None) -> Any:
            return [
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

    ad = SonarrAdapter(Config(), http=_FakeHttp())  # type: ignore[arg-type]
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
    assert ad.inspect_manual_import(rel) == []
