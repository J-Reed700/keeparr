from __future__ import annotations

import unittest

from tendd.domain.config import Config
from tendd.domain.models import ManualImportCandidate, QueueRelease, TorrentHealth, TriageKind
from tendd.engine.triage import (
    _retry_or_escalate,
    _rule_fallback_stalled,
    _rule_malware_trap,
    _rule_qbit_stalled,
    classify_release,
)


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


class TriageTests(unittest.TestCase):
    def test_healthy_active_download_untouched(self) -> None:
        cfg = Config()
        rel = _rel(status="downloading", tracked_status="ok", tracked_state="downloading", messages=())
        d = classify_release(rel, cfg, now=1_000_000.0 + 36000)
        self.assertEqual(d.kind, TriageKind.ACTIVE_OK)
        self.assertFalse(d.is_actionable)

    def test_ghost_missing_path_distinguishes_empty_import_vs_id_mismatch(self) -> None:
        cfg = Config(empty_import_grace_hours=2.0)
        now = 1_000_000.0 + 10_000.0

        # Empty import + folder gone -> ghost_missing_path WITH blocklist=True
        d_empty = classify_release(_rel(), cfg, now=now, path_exists_fn=lambda _: False)
        self.assertEqual(d_empty.kind, TriageKind.GHOST_MISSING_PATH)
        self.assertTrue(d_empty.remove_from_client)
        self.assertTrue(d_empty.blocklist)
        self.assertTrue(d_empty.trigger_research)

        # ID-mismatch blocked + folder gone -> ghost_missing_path WITH blocklist=False
        rel_id = _rel(
            tracked_state="importBlocked",
            messages=(
                "Found matching series via grab history, but release was matched to series by ID. "
                "Automatic import is not possible.",
            ),
        )
        d_id = classify_release(rel_id, cfg, now=now, path_exists_fn=lambda _: False)
        self.assertEqual(d_id.kind, TriageKind.GHOST_MISSING_PATH)
        self.assertTrue(d_id.remove_from_client)
        self.assertFalse(d_id.blocklist)

        # Within grace window -> leave alone
        d_young = classify_release(rel_id, cfg, now=1_000_000.0 + 600.0, path_exists_fn=lambda _: False)
        self.assertEqual(d_young.kind, TriageKind.ACTIVE_OK)

    def test_import_blocked_on_disk_uses_auto_manual_import_when_verified(self) -> None:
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
        self.assertEqual(d_auto.kind, TriageKind.AUTO_MANUAL_IMPORT)
        self.assertEqual(len(d_auto.manual_import_files), 1)
        self.assertFalse(d_auto.trigger_research)

        # Ambiguous / rejected -> HUMAN_REVIEW (never deletes!)
        d_human = classify_release(rel, cfg, now=now, path_exists_fn=lambda _: True, manual_import_fn=lambda _: [])
        self.assertEqual(d_human.kind, TriageKind.HUMAN_REVIEW)
        self.assertFalse(d_human.is_actionable)

    def test_failed_download_respects_retry_cap(self) -> None:
        cfg = Config(max_triage_retries_per_target=3)
        rel = _rel(status="failed", tracked_status="error", tracked_state="failedPending", messages=("Unpack failed",))

        d_ok = classify_release(rel, cfg, prior_target_retries=2)
        self.assertEqual(d_ok.kind, TriageKind.STALLED_OR_FAILED)
        self.assertTrue(d_ok.blocklist)

        d_capped = classify_release(rel, cfg, prior_target_retries=3)
        self.assertEqual(d_capped.kind, TriageKind.HUMAN_REVIEW)

    def test_rule_helpers_and_retry_escalation(self) -> None:
        cfg = Config(max_triage_retries_per_target=2, stalled_torrent_strikes=3, stalled_download_grace_hours=24.0)
        rel = _rel(
            status="downloading",
            tracked_status="warning",
            tracked_state="downloading",
            messages=(),
            size_left_bytes=500_000,
        )

        # Shared _retry_or_escalate helper enforces cap uniformly
        d_act = _retry_or_escalate(
            rel,
            cfg,
            prior_target_retries=1,
            kind=TriageKind.EMPTY_IMPORT,
            action_reason="empty",
            cap_label="empty import",
        )
        self.assertEqual(d_act.kind, TriageKind.EMPTY_IMPORT)
        self.assertTrue(d_act.trigger_research)

        d_esc = _retry_or_escalate(
            rel,
            cfg,
            prior_target_retries=2,
            kind=TriageKind.EMPTY_IMPORT,
            action_reason="empty",
            cap_label="empty import",
        )
        self.assertEqual(d_esc.kind, TriageKind.HUMAN_REVIEW)
        self.assertIn("2/2", d_esc.reason)

        # Malware rule helper ignores clean files and catches dangerous extensions
        clean_th = TorrentHealth("abc", "downloading", 1000, 3, 0.5, ("video.mkv", "subs.srt"))
        self.assertIsNone(_rule_malware_trap(rel, cfg, clean_th))
        bad_th = TorrentHealth("abc", "downloading", 1000, 3, 0.5, ("video.mkv.exe",))
        self.assertEqual(_rule_malware_trap(rel, cfg, bad_th).kind, TriageKind.MALWARE_TRAP)

        # qBit stalled rule helper escalates when retry cap reached
        stalled_th = TorrentHealth("abc", "stalledDL", 0, 0, 0.1, ("video.mkv",))
        self.assertEqual(
            _rule_qbit_stalled(rel, cfg, stalled_th, stalled_strikes=3, prior_target_retries=2).kind,
            TriageKind.HUMAN_REVIEW,
        )

        # Fallback stalled rule helper respects grace window and retry cap
        self.assertIsNone(_rule_fallback_stalled(rel, cfg, age_hours=12.0, prior_target_retries=0))
        self.assertEqual(
            _rule_fallback_stalled(rel, cfg, age_hours=25.0, prior_target_retries=0).kind,
            TriageKind.STALLED_OR_FAILED,
        )
        self.assertEqual(
            _rule_fallback_stalled(rel, cfg, age_hours=25.0, prior_target_retries=2).kind,
            TriageKind.HUMAN_REVIEW,
        )

    def test_classify_release_short_circuits_before_disk_and_manual_import_io(self) -> None:
        cfg = Config(block_malware_torrents=True, auto_manual_import=True, check_paths_on_disk=True)
        rel = _rel(tracked_state="importBlocked", messages=("Automatic import is not possible.",))
        io_calls: list[str] = []

        def _fail_exists(_path: str) -> bool:
            io_calls.append("path_exists")
            return True

        def _fail_manual(_rel: QueueRelease) -> list[ManualImportCandidate]:
            io_calls.append("manual_import")
            return []

        mal = TorrentHealth("abc", "downloading", 1000, 3, 0.2, ("Show.S01E01.mkv.exe",))
        decision = classify_release(
            rel,
            cfg,
            now=1_000_000.0 + 10_000.0,
            path_exists_fn=_fail_exists,
            manual_import_fn=_fail_manual,
            torrent_health=mal,
        )
        self.assertEqual(decision.kind, TriageKind.MALWARE_TRAP)
        self.assertEqual(io_calls, [])


if __name__ == "__main__":
    unittest.main()
