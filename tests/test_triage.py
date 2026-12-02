from __future__ import annotations

from keeparr.config import Config
from keeparr.models import ManualImportCandidate, QueueRelease, TriageKind
from keeparr.triage import classify_release


def _rel(**overrides) -> QueueRelease:
    base = dict(
        service="sonarr",
        download_id="SABnzbd_nzo_abc",
        queue_ids=(1, 2),
        title="Death.Note.S01.1080p",
        protocol="usenet",
        status="completed",
        tracked_status="warning",
        tracked_state="importPending",
        output_path="/merged/Downloads/Complete/Death.Note.S01",
        target_id=42,
        messages=("No files found are eligible for import in /merged/Downloads/Complete/Death.Note.S01",),
        added_epoch=1_000_000.0,
        episode_count=2,
    )
    base.update(overrides)
    return QueueRelease(**base)


def test_healthy_active_download_untouched() -> None:
    cfg = Config()
    rel = _rel(status="downloading", tracked_status="ok", tracked_state="downloading", messages=())
    d = classify_release(rel, cfg, now=1_000_000.0 + 36000)
    assert d.kind == TriageKind.ACTIVE_OK
    assert not d.is_actionable


def test_ghost_missing_path_distinguishes_empty_import_vs_id_mismatch() -> None:
    cfg = Config(empty_import_grace_hours=2.0)
    now = 1_000_000.0 + 10_000.0

    # Empty import + folder gone -> ghost_missing_path WITH blocklist=True
    d_empty = classify_release(_rel(), cfg, now=now, path_exists_fn=lambda _: False)
    assert d_empty.kind == TriageKind.GHOST_MISSING_PATH
    assert d_empty.remove_from_client is True
    assert d_empty.blocklist is True

    # ID-mismatch blocked + folder gone -> ghost_missing_path WITH blocklist=False (don't burn good release)
    rel_id = _rel(
        tracked_state="importBlocked",
        messages=("Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible.",),
    )
    d_id = classify_release(rel_id, cfg, now=now, path_exists_fn=lambda _: False)
    assert d_id.kind == TriageKind.GHOST_MISSING_PATH
    assert d_id.remove_from_client is True
    assert d_id.blocklist is False

    # Within grace window -> leave alone
    d_young = classify_release(rel_id, cfg, now=1_000_000.0 + 600.0, path_exists_fn=lambda _: False)
    assert d_young.kind == TriageKind.ACTIVE_OK


def test_import_blocked_on_disk_uses_auto_manual_import_when_verified() -> None:
    cfg = Config(auto_manual_import=True)
    now = 1_000_000.0 + 10_000.0
    rel = _rel(
        tracked_state="importBlocked",
        messages=("release was matched to series by ID. Automatic import is not possible.",),
    )
    cand = ManualImportCandidate(
        path="/merged/Downloads/Complete/Death.Note.S01/ep01.mkv",
        target_id=42,
        season_number=1,
        episode_ids=(101,),
        quality={"quality": {"id": 7}},
        languages=[{"id": 1}],
        release_group="grp",
        download_id="SABnzbd_nzo_abc",
    )

    d_auto = classify_release(rel, cfg, now=now, path_exists_fn=lambda _: True, manual_import_fn=lambda _: [cand])
    assert d_auto.kind == TriageKind.AUTO_MANUAL_IMPORT
    assert len(d_auto.manual_import_files) == 1

    # Ambiguous / rejected -> HUMAN_REVIEW (never deletes!)
    d_human = classify_release(rel, cfg, now=now, path_exists_fn=lambda _: True, manual_import_fn=lambda _: [])
    assert d_human.kind == TriageKind.HUMAN_REVIEW
    assert not d_human.is_actionable


def test_failed_download_respects_retry_cap() -> None:
    cfg = Config(max_triage_retries_per_target=3)
    rel = _rel(status="failed", tracked_status="error", tracked_state="failedPending", messages=("Unpack failed",))

    d_ok = classify_release(rel, cfg, prior_target_retries=2)
    assert d_ok.kind == TriageKind.STALLED_OR_FAILED
    assert d_ok.blocklist is True

    d_capped = classify_release(rel, cfg, prior_target_retries=3)
    assert d_capped.kind == TriageKind.HUMAN_REVIEW
