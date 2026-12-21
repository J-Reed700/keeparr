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

from tendd.domain.config import Config
from tendd.domain.models import ManualImportCandidate, QueueRelease, TorrentHealth, TriageDecision, TriageKind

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
    return [name for name in file_names if name.strip().lower().endswith(MALWARE_EXTENSIONS)]


def is_qbit_stalled(torrent: TorrentHealth) -> bool:
    """True when qBittorrent reports a dead/stalled incomplete download making 0 progress."""
    return (
        torrent.progress < 1.0
        and torrent.state.lower() in STALLED_QBIT_STATES
        and torrent.dlspeed <= 0
        and torrent.num_seeds <= 0
    )


def _retry_or_escalate(
    release: QueueRelease,
    cfg: Config,
    *,
    prior_target_retries: int,
    kind: TriageKind,
    action_reason: str,
    cap_label: str,
    remove_from_client: bool = True,
    blocklist: bool = True,
    trigger_research: bool = True,
) -> TriageDecision:
    """Return automated remediation unless the target has exhausted its 24h retry cap."""
    if prior_target_retries >= cfg.max_triage_retries_per_target:
        return TriageDecision(
            release=release,
            kind=TriageKind.HUMAN_REVIEW,
            reason=f"{cap_label} hit retry cap ({prior_target_retries}/{cfg.max_triage_retries_per_target})",
        )
    return TriageDecision(
        release=release,
        kind=kind,
        reason=action_reason,
        remove_from_client=remove_from_client,
        blocklist=blocklist,
        trigger_research=trigger_research,
    )


def _rule_malware_trap(
    release: QueueRelease,
    cfg: Config,
    torrent_health: TorrentHealth | None,
) -> TriageDecision | None:
    if not (cfg.block_malware_torrents and torrent_health is not None and torrent_health.file_names):
        return None
    bad_files = detect_malware_files(torrent_health.file_names)
    if not bad_files:
        return None
    return TriageDecision(
        release=release,
        kind=TriageKind.MALWARE_TRAP,
        reason=f"malware/fake-media file detected in torrent: {', '.join(bad_files[:3])}",
        remove_from_client=True,
        blocklist=True,
        trigger_research=True,
    )


def _rule_qbit_stalled(
    release: QueueRelease,
    cfg: Config,
    torrent_health: TorrentHealth | None,
    *,
    stalled_strikes: int,
    prior_target_retries: int,
) -> TriageDecision | None:
    if torrent_health is None or not is_qbit_stalled(torrent_health):
        return None
    if stalled_strikes >= cfg.stalled_torrent_strikes:
        return _retry_or_escalate(
            release,
            cfg,
            prior_target_retries=prior_target_retries,
            kind=TriageKind.STALLED_OR_FAILED,
            action_reason=(
                f"qBittorrent {torrent_health.state} (0 seeds, 0 B/s) reached "
                f"{stalled_strikes}/{cfg.stalled_torrent_strikes} strikes"
            ),
            cap_label="stalled torrent",
        )
    return TriageDecision(
        release=release,
        kind=TriageKind.ACTIVE_OK,
        reason=f"qBittorrent {torrent_health.state} strike {stalled_strikes}/{cfg.stalled_torrent_strikes}",
    )


def _rule_healthy_active(release: QueueRelease) -> TriageDecision | None:
    if release.tracked_status == "ok" and release.tracked_state in ("downloading", "importing", ""):
        return TriageDecision(release=release, kind=TriageKind.ACTIVE_OK, reason="healthy active download")
    return None


def _rule_failed_download(
    release: QueueRelease,
    cfg: Config,
    *,
    prior_target_retries: int,
) -> TriageDecision | None:
    if not (
        release.status == "failed"
        or release.tracked_state in ("failed", "failedPending")
        or _msg_matches(release.messages, FAILED_MARKERS)
    ):
        return None
    return _retry_or_escalate(
        release,
        cfg,
        prior_target_retries=prior_target_retries,
        kind=TriageKind.STALLED_OR_FAILED,
        action_reason=f"failed download ({release.tracked_state or release.status})",
        cap_label="failed download",
    )


def _rule_completed_import_issue(
    release: QueueRelease,
    cfg: Config,
    *,
    age_hours: float,
    path_exists_fn: Callable[[str], bool],
    manual_import_fn: Callable[[QueueRelease], list[ManualImportCandidate]] | None,
    prior_target_retries: int,
) -> TriageDecision | None:
    is_import_stuck = release.tracked_state in ("importPending", "importBlocked") or (
        release.status == "completed" and release.tracked_status in ("warning", "error")
    )
    if not is_import_stuck:
        return None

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
        return _retry_or_escalate(
            release,
            cfg,
            prior_target_retries=prior_target_retries,
            kind=TriageKind.EMPTY_IMPORT,
            action_reason="completed download has no eligible video files for import",
            cap_label="empty import",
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


def _rule_fallback_stalled(
    release: QueueRelease,
    cfg: Config,
    *,
    age_hours: float,
    prior_target_retries: int,
) -> TriageDecision | None:
    if not (
        release.status in ("warning", "queued", "downloading")
        and release.tracked_status in ("warning", "error")
        and release.size_left_bytes > 0
        and age_hours >= cfg.stalled_download_grace_hours
    ):
        return None
    return _retry_or_escalate(
        release,
        cfg,
        prior_target_retries=prior_target_retries,
        kind=TriageKind.STALLED_OR_FAILED,
        action_reason=f"stalled download ({age_hours:.1f}h old, {release.size_left_bytes} B left)",
        cap_label="stalled download",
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

    rules: tuple[Callable[[], TriageDecision | None], ...] = (
        lambda: _rule_malware_trap(release, cfg, torrent_health),
        lambda: _rule_qbit_stalled(
            release, cfg, torrent_health, stalled_strikes=stalled_strikes, prior_target_retries=prior_target_retries
        ),
        lambda: _rule_healthy_active(release),
        lambda: _rule_failed_download(release, cfg, prior_target_retries=prior_target_retries),
        lambda: _rule_completed_import_issue(
            release,
            cfg,
            age_hours=age_hours,
            path_exists_fn=path_exists_fn,
            manual_import_fn=manual_import_fn,
            prior_target_retries=prior_target_retries,
        ),
        lambda: _rule_fallback_stalled(
            release, cfg, age_hours=age_hours, prior_target_retries=prior_target_retries
        ),
    )
    for rule in rules:
        decision = rule()
        if decision is not None:
            return decision

    return TriageDecision(release=release, kind=TriageKind.ACTIVE_OK, reason="no triage needed")
