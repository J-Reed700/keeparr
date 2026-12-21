"""Single-pass pipeline orchestrator: Guards -> Recovery -> Sync -> Triage -> Plan -> Act -> Persist."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from contextlib import nullcontext
import logging
import os
import time
from typing import Callable

from tendd.adapters.base import (
    ArrAdapter,
    ArrClientError,
    DownloadQueueOracle,
    IndexerOracle,
    TorrentOracle,
    WatchOracle,
)
from tendd.adapters.guards import check_backpressure, check_indexers, check_storage
from tendd.adapters.notify import send_alert
from tendd.domain.config import Config
from tendd.domain.models import (
    CycleReport,
    GuardCheck,
    PlannedSearch,
    QueueRelease,
    TorrentHealth,
    TriageKind,
    UnitState,
    WorkUnit,
)
from tendd.engine.ledger import Ledger
from tendd.engine.planner import build_search_plan
from tendd.engine.triage import classify_release, is_qbit_stalled

log = logging.getLogger("tendd.app.pipeline")

_LAST_FAILING_INDEXERS_KEY = "last_failing_indexers"
_PENDING_RECOVERED_INDEXERS_KEY = "pending_recovered_indexers"


def _handle_indexer_recovery(
    cfg: Config,
    ledger: Ledger,
    g_idx: GuardCheck,
    report: CycleReport,
    *,
    apply: bool,
    read_only: bool,
    now: float,
) -> set[str]:
    """Detect recovered Prowlarr indexers, reset affected backoffs, and alert on active outages."""
    failing_now = set(g_idx.metrics.get("failing_names") or [])
    healthy_now = set(g_idx.metrics.get("healthy_names") or [])
    prev_failing = set(ledger.load_json(_LAST_FAILING_INDEXERS_KEY) or [])
    recovered = prev_failing & healthy_now
    if recovered:
        report.recovered_indexers = sorted(recovered)
    if g_idx.metrics and not read_only:
        # The observed failing set is always persisted, in shadow mode too, so each failure/recovery
        # transition is detected once and the stored state never goes stale. Shadow mode must not
        # touch backoffs, so recoveries it observes are parked; the apply pass that later resets
        # their backoffs reports them again in recovered_indexers.
        pending = set(ledger.load_json(_PENDING_RECOVERED_INDEXERS_KEY) or [])
        if apply:
            to_reset = (recovered | pending) & healthy_now
            if to_reset:
                # Include recoveries first observed in shadow mode: this is the pass that acts on them.
                report.recovered_indexers = sorted(to_reset)
                reset_n = ledger.reset_backoffs_for_recovered_indexers(to_reset, now=now)
                report.backoffs_reset_on_recovery = reset_n
                if reset_n > 0:
                    ledger.record_audit(
                        "recovery",
                        "prowlarr",
                        ",".join(sorted(to_reset)),
                        "reset_backoffs",
                        False,
                        f"reset {reset_n} unit(s) after indexer recovery",
                        now=now,
                    )
            if pending:
                ledger.save_json(_PENDING_RECOVERED_INDEXERS_KEY, [])
        else:
            still_pending = (pending | recovered) - failing_now
            if still_pending != pending:
                ledger.save_json(_PENDING_RECOVERED_INDEXERS_KEY, sorted(still_pending))
        ledger.save_json(_LAST_FAILING_INDEXERS_KEY, sorted(failing_now))

    if failing_now and not read_only:
        send_alert(
            cfg,
            ledger,
            alert_key=f"indexer_failing:{','.join(sorted(failing_now))}",
            title="tendd: Prowlarr indexer warning",
            body=f"Failing indexers: {', '.join(sorted(failing_now))} ({g_idx.detail})",
            priority="low",
            now=now,
            errors=report.errors,
        )
    return failing_now


def _collect_oracles(
    cfg: Config,
    report: CycleReport,
    *,
    jellyfin: WatchOracle | None,
    qbit: TorrentOracle | None,
) -> tuple[set[str], dict[str, TorrentHealth]]:
    """Query optional read-only watch-history and torrent-health oracles (best-effort)."""
    watched_titles: set[str] = set()
    if jellyfin is not None:
        try:
            watched_titles = jellyfin.active_watched_titles()
            report.watched_titles_count = len(watched_titles)
        except ArrClientError as exc:
            log.warning("jellyfin watch oracle skipped: %s", exc)

    qbit_torrents: dict[str, TorrentHealth] = {}
    if qbit is not None:
        try:
            qbit_torrents = qbit.inspect_torrents(include_files=cfg.block_malware_torrents)
        except ArrClientError as exc:
            log.warning("qbit torrent inspection skipped: %s", exc)

    return watched_titles, qbit_torrents


def _read_unit_state_readonly(ledger: Ledger, unit: WorkUnit) -> UnitState:
    """Resolve current UnitState without mutating the ledger."""
    existing = ledger.get_unit_state(unit.key)
    if existing is None:
        return UnitState(unit.key, 0, unit.missing_count, 0.0, 0.0)
    if existing.attempts > 0 and unit.missing_count < existing.last_missing:
        return UnitState(unit.key, 0, unit.missing_count, existing.last_searched_at, 0.0)
    return existing


def _sync_adapter_catalog(
    ad: ArrAdapter,
    cfg: Config,
    ledger: Ledger,
    unit_states: dict[str, UnitState],
    *,
    read_only: bool,
    now: float,
) -> tuple[list[WorkUnit], list[WorkUnit], int]:
    """Fetch missing & cutoff-upgrade units for one adapter and sync them into the ledger."""
    missing_units = ad.list_missing_units()
    upgrade_units = ad.list_cutoff_upgrade_units() if cfg.enable_cutoff_upgrades else []
    combined = missing_units + upgrade_units
    active_keys = {u.key for u in combined}

    if read_only:
        for u in combined:
            unit_states[u.key] = _read_unit_state_readonly(ledger, u)
        resolved = 0
    else:
        with ledger.batch():
            for u in combined:
                unit_states[u.key] = ledger.sync_unit(
                    unit_key=u.key,
                    service=u.service,
                    kind=u.kind.value,
                    title=u.title,
                    target_id=u.target_id,
                    is_daily=u.is_daily,
                    missing_count=u.missing_count,
                    now=now,
                )
            resolved = ledger.prune_resolved_units(ad.name, active_keys)
    return missing_units, upgrade_units, resolved


def _triage_adapter_queue(
    ad: ArrAdapter,
    queue: list[QueueRelease],
    cfg: Config,
    ledger: Ledger,
    qbit_torrents: dict[str, TorrentHealth],
    report: CycleReport,
    active_target_keys: set[tuple[str, int]],
    active_download_ids: set[str],
    *,
    apply: bool,
    read_only: bool,
    now: float,
    path_exists_fn: Callable[[str], bool],
) -> None:
    """Evaluate stalled strikes and classify every queue release for one adapter.

    Runs in two phases so no SQLite write transaction is held during network IO:
    1. strike bookkeeping for the whole queue in one short, atomic, DB-only transaction;
    2. classification (which may call the *arr manualimport API) with no transaction open.
    """
    strikes_by_id: dict[str, int] = {}
    with ledger.batch() if (apply and not read_only) else nullcontext():
        for rel in queue:
            active_download_ids.add(rel.download_id)
            th = qbit_torrents.get(rel.download_id.lower()) if rel.protocol == "torrent" else None
            strikes = 0
            if th is not None:
                if is_qbit_stalled(th):
                    if apply and not read_only:
                        strikes = ledger.record_stalled_strike(rel.download_id, now=now)
                    else:
                        strikes = ledger.get_stalled_strikes(rel.download_id) + 1
                elif apply and not read_only:
                    ledger.clear_stalled_strike(rel.download_id)
            strikes_by_id[rel.download_id] = strikes

    for rel in queue:
        th = qbit_torrents.get(rel.download_id.lower()) if rel.protocol == "torrent" else None
        strikes = strikes_by_id.get(rel.download_id, 0)
        prior = ledger.target_triage_count(ad.name, rel.target_id, now=now)
        decision = classify_release(
            rel,
            cfg,
            now=now,
            path_exists_fn=path_exists_fn,
            manual_import_fn=ad.inspect_manual_import,
            prior_target_retries=prior,
            torrent_health=th,
            stalled_strikes=strikes,
        )
        report.triage_decisions.append(decision)
        if decision.kind in (TriageKind.ACTIVE_OK, TriageKind.HUMAN_REVIEW):
            active_target_keys.add((rel.service, rel.target_id))


def _sync_and_triage(
    cfg: Config,
    ledger: Ledger,
    adapters: Sequence[ArrAdapter],
    qbit_torrents: dict[str, TorrentHealth],
    report: CycleReport,
    *,
    apply: bool,
    read_only: bool,
    now: float,
    path_exists_fn: Callable[[str], bool],
) -> tuple[list[WorkUnit], dict[str, UnitState], set[tuple[str, int]]]:
    """Sync missing/upgrade catalogs and classify every queue release across adapters."""
    all_units: list[WorkUnit] = []
    unit_states: dict[str, UnitState] = {}
    active_target_keys: set[tuple[str, int]] = set()
    active_download_ids: set[str] = set()
    all_adapters_synced = True

    for ad in adapters:
        try:
            missing_units, upgrade_units, resolved = _sync_adapter_catalog(
                ad, cfg, ledger, unit_states, read_only=read_only, now=now
            )
            all_units.extend(missing_units)
            all_units.extend(upgrade_units)

            queue = ad.list_queue()
            report.catalog_summary[ad.name] = {
                "missing_units": len(missing_units),
                "missing_items": sum(u.missing_count for u in missing_units),
                "upgrade_units": len(upgrade_units),
                "daily_units": sum(1 for u in missing_units if u.is_daily),
                "resolved_since_last": resolved,
                "queue_releases": len(queue),
                "queue_rows": sum(r.episode_count for r in queue),
            }

            _triage_adapter_queue(
                ad,
                queue,
                cfg,
                ledger,
                qbit_torrents,
                report,
                active_target_keys,
                active_download_ids,
                apply=apply,
                read_only=read_only,
                now=now,
                path_exists_fn=path_exists_fn,
            )
        except ArrClientError as exc:
            all_adapters_synced = False
            msg = f"{ad.name} sync failed: {exc}"
            log.error(msg)
            report.errors.append(msg)

    if apply and not read_only and all_adapters_synced:
        ledger.prune_stalled_strikes(active_download_ids)
    return all_units, unit_states, active_target_keys


def _report_bookkeeping_failure(report: CycleReport, upstream_done: str, step: str, exc: Exception) -> None:
    msg = f"{upstream_done} but {step} failed: {exc}"
    log.error(msg)
    report.errors.append(msg)


def _execute_triage(
    cfg: Config,
    ledger: Ledger,
    adapter_by_name: dict[str, ArrAdapter],
    all_units: list[WorkUnit],
    unit_states: dict[str, UnitState],
    report: CycleReport,
    *,
    apply: bool,
    read_only: bool,
    now: float,
) -> None:
    """Execute bounded queue remediation actions and notify on malware/human review."""
    triage_taken = 0
    human_review_items: list[str] = []
    units_by_target: dict[tuple[str, int], list[WorkUnit]] = defaultdict(list)
    for u in all_units:
        units_by_target[(u.service, u.target_id)].append(u)

    with ledger.batch() if (not apply and not read_only) else nullcontext():
        for decision in report.triage_decisions:
            if decision.kind == TriageKind.HUMAN_REVIEW:
                human_review_items.append(
                    f"[{decision.release.service}] {decision.release.title}: {decision.reason}"
                )
                continue
            if not decision.is_actionable or triage_taken >= cfg.max_triage_actions_per_cycle:
                continue

            ad = adapter_by_name[decision.release.service]
            rel = decision.release
            action_label = decision.kind.value
            if not apply:
                report.triage_executed.append(
                    {
                        "action": f"would_{action_label}",
                        "service": rel.service,
                        "title": rel.title,
                        "reason": decision.reason,
                    }
                )
                if not read_only:
                    ledger.record_triage(
                        rel.service,
                        rel.target_id,
                        rel.download_id,
                        rel.title,
                        action_label,
                        True,
                        decision.reason,
                        now=now,
                    )
                triage_taken += 1
                continue

            try:
                if decision.kind == TriageKind.AUTO_MANUAL_IMPORT:
                    ad.execute_manual_import(decision.manual_import_files)
                else:
                    ad.remove_queue_release(
                        rel,
                        remove_from_client=decision.remove_from_client,
                        blocklist=decision.blocklist,
                        skip_redownload=True,
                    )
            except Exception as exc:  # noqa: BLE001 - one bad queue item must not abort the pass
                msg = f"triage {action_label} failed for {rel.title}: {exc}"
                log.error(msg)
                report.errors.append(msg)
                continue

            # The upstream action has happened: it counts against the per-cycle cap and is
            # reported even if local bookkeeping fails. Each bookkeeping step is independent, so a
            # failure in one (reported loudly) never skips the others -- in particular the
            # re-search reset still runs for a release that was removed with skip_redownload.
            triage_taken += 1
            report.triage_executed.append(
                {"action": action_label, "service": rel.service, "title": rel.title, "reason": decision.reason}
            )
            upstream_done = f"triage {action_label} was executed upstream for {rel.title}"
            try:
                ledger.record_triage(
                    rel.service,
                    rel.target_id,
                    rel.download_id,
                    rel.title,
                    action_label,
                    False,
                    decision.reason,
                    now=now,
                )
            except Exception as exc:  # noqa: BLE001
                _report_bookkeeping_failure(report, upstream_done, "recording it", exc)
            if decision.kind != TriageKind.AUTO_MANUAL_IMPORT:
                try:
                    ledger.clear_stalled_strike(rel.download_id)
                except Exception as exc:  # noqa: BLE001
                    _report_bookkeeping_failure(report, upstream_done, "clearing its stalled strikes", exc)
            if decision.trigger_research:
                for u in units_by_target.get((rel.service, rel.target_id), ()):
                    try:
                        was_reset = ledger.reset_unit_backoff(u.key)
                    except Exception as exc:  # noqa: BLE001
                        _report_bookkeeping_failure(report, upstream_done, f"resetting backoff for {u.key}", exc)
                        break  # ledger likely unavailable: don't pay the busy timeout once per remaining unit
                    if was_reset:
                        prev = unit_states.get(u.key)
                        unit_states[u.key] = UnitState(
                            unit_key=u.key,
                            attempts=0,
                            last_missing=prev.last_missing if prev else u.missing_count,
                            last_searched_at=prev.last_searched_at if prev else 0.0,
                            next_eligible_at=0.0,
                        )
            if decision.kind == TriageKind.MALWARE_TRAP:
                # A lost malware alert for an already-removed torrent must be visible in the report.
                send_alert(
                    cfg,
                    ledger,
                    alert_key=f"malware:{rel.download_id}",
                    title="tendd: Blocked malware torrent",
                    body=f"[{rel.service}] {rel.title}\n{decision.reason}",
                    priority="high",
                    now=now,
                    errors=report.errors,
                )

    if human_review_items and not read_only:
        send_alert(
            cfg,
            ledger,
            alert_key=f"human_review:{len(human_review_items)}",
            title=f"tendd: {len(human_review_items)} queue item(s) need review",
            body="\n".join(human_review_items[:10]),
            priority="default",
            now=now,
            errors=report.errors,
        )


def _execute_searches(
    cfg: Config,
    ledger: Ledger,
    adapter_by_name: dict[str, ArrAdapter],
    plan: list[PlannedSearch],
    failing_now: set[str],
    report: CycleReport,
    *,
    apply: bool,
    read_only: bool,
    now: float,
) -> None:
    """Dispatch planned searches (or audit shadow-mode proposals) and record backoff."""
    failing_tuple = tuple(sorted(failing_now))
    if not apply:
        if not read_only:
            with ledger.batch():
                for planned in plan:
                    u = planned.unit
                    ledger.record_search(
                        u.key,
                        u.service,
                        u.is_daily,
                        cfg.backoff_hours,
                        cfg.backoff_jitter_frac,
                        True,
                        planned.reason,
                        is_upgrade=u.is_upgrade,
                        failing_indexers=failing_tuple,
                        now=now,
                    )
        for planned in plan:
            u = planned.unit
            report.searches_executed.append(
                {"action": "would_search", "key": u.key, "title": u.title, "tier": planned.tier.name}
            )
        return

    for planned in plan:
        u = planned.unit
        ad = adapter_by_name[u.service]
        try:
            resp = ad.trigger_search(u)
        except Exception as exc:  # noqa: BLE001 - one bad search must not abort the pass
            msg = f"search failed for {u.key} ({u.title}): {exc}"
            log.error(msg)
            report.errors.append(msg)
            continue
        cmd_id = resp.get("id") if isinstance(resp, dict) else None
        next_ts: float | None = None
        try:
            next_ts = ledger.record_search(
                u.key,
                u.service,
                u.is_daily,
                cfg.backoff_hours,
                cfg.backoff_jitter_frac,
                False,
                f"cmd_id={cmd_id} {planned.reason}",
                is_upgrade=u.is_upgrade,
                failing_indexers=failing_tuple,
                now=now,
            )
        except Exception as exc:  # noqa: BLE001 - surface loudly, keep dispatching remaining searches
            msg = f"search was triggered for {u.key} ({u.title}) but recording it failed: {exc}"
            log.error(msg)
            report.errors.append(msg)
        report.searches_executed.append(
            {
                "action": "searched",
                "key": u.key,
                "title": u.title,
                "tier": planned.tier.name,
                "watched_boost": planned.watched_boost,
                "command_id": cmd_id,
                "next_eligible_at": round(next_ts) if next_ts is not None else None,
            }
        )


def run_pass(
    cfg: Config,
    ledger: Ledger,
    *,
    adapters: Sequence[ArrAdapter],
    prowlarr: IndexerOracle | None = None,
    sab: DownloadQueueOracle | None = None,
    qbit: TorrentOracle | None = None,
    jellyfin: WatchOracle | None = None,
    apply_override: bool | None = None,
    read_only: bool = False,
    now: float | None = None,
    path_exists_fn: Callable[[str], bool] = os.path.exists,
    storage_guard_fn: Callable[[Config], GuardCheck] | None = None,
) -> CycleReport:
    """Execute one complete, idempotent tendd pass."""
    now = time.time() if now is None else now
    apply = False if read_only else (cfg.apply if apply_override is None else apply_override)
    report = CycleReport(started_at=now, apply=apply)

    # 1. Pre-flight Guards (read-only) + Indexer Recovery + Oracles
    g_storage = storage_guard_fn(cfg) if storage_guard_fn else check_storage(cfg)
    g_bp = check_backpressure(cfg, adapters=adapters, sab=sab, qbit=qbit)
    g_idx = check_indexers(cfg, prowlarr=prowlarr)
    report.guards = [g_storage, g_bp, g_idx]

    failing_now = _handle_indexer_recovery(
        cfg, ledger, g_idx, report, apply=apply, read_only=read_only, now=now
    )
    watched_titles, qbit_torrents = _collect_oracles(cfg, report, jellyfin=jellyfin, qbit=qbit)

    # 2 & 3. Sync Catalogs + Triage Queues
    all_units, unit_states, active_target_keys = _sync_and_triage(
        cfg,
        ledger,
        adapters,
        qbit_torrents,
        report,
        apply=apply,
        read_only=read_only,
        now=now,
        path_exists_fn=path_exists_fn,
    )

    # 4. Execute Safe Queue Remediation
    adapter_by_name = {a.name: a for a in adapters}
    _execute_triage(
        cfg,
        ledger,
        adapter_by_name,
        all_units,
        unit_states,
        report,
        apply=apply,
        read_only=read_only,
        now=now,
    )

    # 5. Build Priority Search Plan
    searches_24h, daily_24h, upgrade_24h = ledger.searches_in_window(86400.0, now=now)
    report.planned_searches = build_search_plan(
        all_units,
        unit_states,
        cfg,
        active_target_keys=active_target_keys,
        watched_titles=watched_titles,
        searches_24h=searches_24h,
        daily_searches_24h=daily_24h,
        upgrade_searches_24h=upgrade_24h,
        now=now,
    )

    if not report.guards_ok:
        failed = [f"{g.name}: {g.detail}" for g in report.guards if not g.ok]
        report.skipped_reason = "; ".join(failed)
        if not read_only:
            ledger.record_audit("guard", "tendd", "preflight", "skip_searches", not apply, report.skipped_reason, now=now)
            if not g_storage.ok:
                send_alert(
                    cfg,
                    ledger,
                    alert_key="guard_storage_failed",
                    title="tendd: Storage guard paused searches",
                    body=g_storage.detail,
                    priority="high",
                    now=now,
                    errors=report.errors,
                )
    else:
        # 6. Execute Planned Searches
        _execute_searches(
            cfg,
            ledger,
            adapter_by_name,
            report.planned_searches,
            failing_now,
            report,
            apply=apply,
            read_only=read_only,
            now=now,
        )

    report.finished_at = time.time()
    if not read_only:
        ledger.prune_old_records(now=now)
        ledger.save_json("last_report", report.to_dict())
    return report
