"""Pure policy-driven queue triage engine.

Classifies every release in Sonarr/Radarr's queue into safe automated remediation vs human review:
- MALWARE_TRAP: torrent contains executable/shortcut/fake-media extensions (.exe, .lnk, .zipx, etc.) -> immediate remove + blocklist.
- GHOST_MISSING_PATH: outputPath vanished on disk -> remove from client (blocklist only if empty-import).
- EMPTY_IMPORT: completed download with no eligible video files past grace window -> remove + blocklist.
- STALLED_OR_FAILED: failed Usenet/torrent OR qBit stalledDL/metaDL hitting `stalled_torrent_strikes` -> remove + blocklist.
- AUTO_MANUAL_IMPORT: importBlocked with files on disk passing strict inside-outputPath zero-rejection validation.
- HUMAN_REVIEW: anything ambiguous or exceeding retry cap — never blindly deleted!
"""

from __future__ import annotations

import os
import time
from typing import Callable

from keeparr.config import Config
from keeparr.models import ManualImportCandidate, QueueRelease, TorrentHealth, TriageDecision, TriageKind

EMPTY_IMPORT_MARKERS = (
    "no files found are eligible for import",
    "no video files were found",
    "sample only",
    "contains no valid video",
)

ID_MISMATCH_MARKERS = (
    "matched to series by id",
    "matched to movie by id",
    "automatic import is not possible",
)

FAILED_MARKERS = (
    "download failed",
    "unpack failed",
    "repair failed",
    "missing articles",
    "out of your server's retention",
    "encrypted",
    "password protected",
)

MALWARE_EXTENSIONS = (
    ".exe",
    ".lnk",
    ".zipx",
    ".scr",
    ".bat",
    ".msi",
    ".vbs",
    ".ps1",
    ".pif",
    ".cmd",
    ".com",
)

STALLED_QBIT_STATES = ("stalleddl", "metadl", "error", "missingfiles")


def _msg_matches(messages: tuple[str, ...], needles: tuple[str, ...]) -> bool:
    joined = " | ".join(messages).lower()
    return any(n in joined for n in needles)


def detect_malware_files(file_names: tuple[str, ...]) -> list[str]:
    """Return any filenames ending with dangerous executable/shortcut extensions."""
    bad = []
    for name in file_names:
        low = name.strip().lower()
        if any(low.endswith(ext) for ext in MALWARE_EXTENSIONS):
            bad.append(name)
    return bad


def is_qbit_stalled(torrent: TorrentHealth) -> bool:
    """True when qBittorrent reports a dead/stalled incomplete download making 0 progress."""
    return (
        torrent.progress < 1.0
        and torrent.state.lower() in STALLED_QBIT_STATES
        and torrent.dlspeed <= 0
        and torrent.num_seeds <= 0
    )


def classify_release(
    release: QueueRelease,
    cfg: Config,
    *,
    now: float | None = None,
    path_exists_fn: Callable[[str], bool] = os.path.exists,
    manual_import_fn: Callable[[QueueRelease], list[ManualImportCandidate]] | None = None,
    prior_target_retries: int = 0,
    torrent_health: TorrentHealth | None = None,
    stalled_strikes: int = 0,
) -> TriageDecision:
    """Pure classification of one QueueRelease into a TriageDecision."""
    now = time.time() if now is None else now
    age_hours = (now - release.added_epoch) / 3600.0 if release.added_epoch > 0 else 999.0

    # 0. Immediate 1-strike malware trap detection on torrent file lists
    if cfg.block_malware_torrents and torrent_health is not None and torrent_health.file_names:
        bad_files = detect_malware_files(torrent_health.file_names)
        if bad_files:
            return TriageDecision(
                release=release,
                kind=TriageKind.MALWARE_TRAP,
                reason=f"malware/fake-media file detected in torrent: {', '.join(bad_files[:3])}",
                remove_from_client=True,
                blocklist=True,
                trigger_research=True,
            )

    # 1. Strike-based stalled torrent detection (catches dead swarms even while *arr says 'ok')
    if torrent_health is not None and is_qbit_stalled(torrent_health):
        if stalled_strikes >= cfg.stalled_torrent_strikes:
            if prior_target_retries >= cfg.max_triage_retries_per_target:
                return TriageDecision(
                    release=release,
                    kind=TriageKind.HUMAN_REVIEW,
                    reason=f"stalled torrent hit retry cap ({prior_target_retries}/{cfg.max_triage_retries_per_target})",
                )
            return TriageDecision(
                release=release,
                kind=TriageKind.STALLED_OR_FAILED,
                reason=f"qBittorrent {torrent_health.state} (0 seeds, 0 B/s) reached {stalled_strikes}/{cfg.stalled_torrent_strikes} strikes",
                remove_from_client=True,
                blocklist=True,
                trigger_research=True,
            )
        return TriageDecision(
            release=release,
            kind=TriageKind.ACTIVE_OK,
            reason=f"qBittorrent {torrent_health.state} strike {stalled_strikes}/{cfg.stalled_torrent_strikes}",
        )

    # 2. Actively healthy downloads — never touch
    if release.tracked_status == "ok" and release.tracked_state in ("downloading", "importing", ""):
        return TriageDecision(release=release, kind=TriageKind.ACTIVE_OK, reason="healthy active download")

    # 3. Failed downloads (SABnzbd failed / missing articles / encrypted)
    if (
        release.status == "failed"
        or release.tracked_state in ("failed", "failedPending")
        or _msg_matches(release.messages, FAILED_MARKERS)
    ):
        if prior_target_retries >= cfg.max_triage_retries_per_target:
            return TriageDecision(
                release=release,
                kind=TriageKind.HUMAN_REVIEW,
                reason=f"failed download hit retry cap ({prior_target_retries}/{cfg.max_triage_retries_per_target})",
            )
        return TriageDecision(
            release=release,
            kind=TriageKind.STALLED_OR_FAILED,
            reason=f"failed download ({release.tracked_state or release.status})",
            remove_from_client=True,
            blocklist=True,
            trigger_research=True,
        )

    # 4. Completed downloads stuck in importPending / importBlocked
    if release.tracked_state in ("importPending", "importBlocked") or (
        release.status == "completed" and release.tracked_status in ("warning", "error")
    ):
        has_output_path = bool(release.output_path)
        on_disk = path_exists_fn(release.output_path) if (has_output_path and cfg.check_paths_on_disk) else True

        if has_output_path and cfg.check_paths_on_disk and not on_disk:
            if age_hours < cfg.empty_import_grace_hours:
                return TriageDecision(
                    release=release,
                    kind=TriageKind.ACTIVE_OK,
                    reason=f"output path missing but within grace window ({age_hours:.1f}h < {cfg.empty_import_grace_hours}h)",
                )
            bad_release = _msg_matches(release.messages, EMPTY_IMPORT_MARKERS)
            return TriageDecision(
                release=release,
                kind=TriageKind.GHOST_MISSING_PATH,
                reason=f"ghost queue entry: outputPath does not exist on disk ({release.output_path})",
                remove_from_client=True,
                blocklist=bad_release,
                trigger_research=True,
            )

        if _msg_matches(release.messages, EMPTY_IMPORT_MARKERS):
            if age_hours < cfg.empty_import_grace_hours:
                return TriageDecision(
                    release=release,
                    kind=TriageKind.ACTIVE_OK,
                    reason=f"empty import within grace window ({age_hours:.1f}h)",
                )
            if prior_target_retries >= cfg.max_triage_retries_per_target:
                return TriageDecision(
                    release=release,
                    kind=TriageKind.HUMAN_REVIEW,
                    reason=f"empty import hit retry cap ({prior_target_retries}/{cfg.max_triage_retries_per_target})",
                )
            return TriageDecision(
                release=release,
                kind=TriageKind.EMPTY_IMPORT,
                reason="completed download has no eligible video files for import",
                remove_from_client=True,
                blocklist=True,
                trigger_research=True,
            )

        if release.tracked_state == "importBlocked" or _msg_matches(release.messages, ID_MISMATCH_MARKERS):
            if cfg.auto_manual_import and manual_import_fn is not None and on_disk:
                candidates = manual_import_fn(release)
                if candidates:
                    return TriageDecision(
                        release=release,
                        kind=TriageKind.AUTO_MANUAL_IMPORT,
                        reason=f"verified {len(candidates)} unambiguous zero-rejection file(s) inside outputPath",
                        manual_import_files=tuple(candidates),
                    )
            return TriageDecision(
                release=release,
                kind=TriageKind.HUMAN_REVIEW,
                reason=f"importBlocked requires human review ({'; '.join(release.messages[:1]) or release.tracked_state})",
            )

        return TriageDecision(
            release=release,
            kind=TriageKind.HUMAN_REVIEW,
            reason=f"completed warning ({'; '.join(release.messages[:1]) or release.tracked_state})",
        )

    # 5. Fallback stalled downloads (when qBittorrent oracle is unavailable)
    if (
        release.status in ("warning", "queued", "downloading")
        and release.tracked_status in ("warning", "error")
        and release.size_left_bytes > 0
        and age_hours >= cfg.stalled_download_grace_hours
    ):
        if prior_target_retries >= cfg.max_triage_retries_per_target:
            return TriageDecision(
                release=release,
                kind=TriageKind.HUMAN_REVIEW,
                reason=f"stalled download hit retry cap ({prior_target_retries}/{cfg.max_triage_retries_per_target})",
            )
        return TriageDecision(
            release=release,
            kind=TriageKind.STALLED_OR_FAILED,
            reason=f"stalled download ({age_hours:.1f}h old, {release.size_left_bytes} B left)",
            remove_from_client=True,
            blocklist=True,
            trigger_research=True,
        )

    return TriageDecision(release=release, kind=TriageKind.ACTIVE_OK, reason="no triage needed")
