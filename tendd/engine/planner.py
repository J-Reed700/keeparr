"""Pure priority, fairness, watch-weighted, & backoff search planner.

- Tiers: T1 FINISH_LINE -> T2 BACKFILL -> T3 DAILY_TRICKLE -> T4 CUTOFF_UPGRADE.
- Watch-weighted boost: shows/movies actively in Jellyfin Next Up / Resume get +watched_boost_points.
- Multi-service fairness: enforces per-service (floor, cap) reservations from Config.service_search_quotas.
"""

from __future__ import annotations

from collections import Counter
import time

from tendd.domain.config import Config
from tendd.domain.models import PlannedSearch, PriorityTier, UnitKind, UnitState, WorkUnit, normalize_title


def _plan_sort_key(item: PlannedSearch) -> tuple[int, float, str]:
    return (int(item.tier), -item.score, item.unit.key)


def classify_tier(unit: WorkUnit, cfg: Config) -> PriorityTier:
    if unit.is_upgrade:
        return PriorityTier.CUTOFF_UPGRADE
    if unit.is_daily:
        return PriorityTier.DAILY_TRICKLE
    if unit.kind in (UnitKind.SEASON, UnitKind.EPISODE) and unit.missing_count <= cfg.finish_line_max_missing:
        return PriorityTier.FINISH_LINE
    return PriorityTier.BACKFILL


def _is_watched(unit: WorkUnit, watched_titles: set[str]) -> bool:
    if not watched_titles:
        return False
    base = normalize_title(unit.series_title or unit.title)
    return bool(base and base in watched_titles)


def score_unit(
    unit: WorkUnit,
    tier: PriorityTier,
    attempts: int,
    now: float,
    *,
    watched: bool = False,
    watched_boost_points: float = Config.watched_boost_points,
) -> float:
    score = 0.0
    if tier == PriorityTier.FINISH_LINE:
        score += 100.0 + unit.completion_ratio * 50.0 - unit.missing_count * 5.0
    elif tier == PriorityTier.BACKFILL:
        if unit.kind == UnitKind.MOVIE:
            score += 65.0
        else:
            score += 60.0 + unit.completion_ratio * 30.0 - min(unit.missing_count, 50) * 0.2
    elif tier == PriorityTier.DAILY_TRICKLE:
        score += 10.0
    else:
        score += 5.0

    if watched:
        score += watched_boost_points

    score -= attempts * 15.0

    if unit.added_epoch > 0 and now >= unit.added_epoch:
        age_days = (now - unit.added_epoch) / 86400.0
        if age_days < 30.0:
            score += (30.0 - age_days) / 3.0

    return score


def _collect_eligible_candidates(
    units: list[WorkUnit],
    states: dict[str, UnitState],
    cfg: Config,
    *,
    active_targets: set[tuple[str, int]],
    watched_set: set[str],
    remaining_daily: int,
    remaining_upgrades: int,
    now: float,
) -> list[PlannedSearch]:
    candidates: list[PlannedSearch] = []
    for unit in units:
        if (unit.service, unit.target_id) in active_targets:
            continue
        st = states.get(unit.key)
        attempts = st.attempts if st else 0
        next_eligible = st.next_eligible_at if st else 0.0
        if next_eligible > now:
            continue

        tier = classify_tier(unit, cfg)
        if tier == PriorityTier.DAILY_TRICKLE and remaining_daily <= 0:
            continue
        if tier == PriorityTier.CUTOFF_UPGRADE and remaining_upgrades <= 0:
            continue

        watched = _is_watched(unit, watched_set)
        sc = score_unit(
            unit, tier, attempts, now, watched=watched, watched_boost_points=cfg.watched_boost_points
        )
        reason = f"tier={tier.name} missing={unit.missing_count}/{unit.total_count} attempts={attempts}"
        if watched:
            reason += " watched_boost=1"
        candidates.append(
            PlannedSearch(unit=unit, tier=tier, score=sc, attempts=attempts, reason=reason, watched_boost=watched)
        )

    candidates.sort(key=_plan_sort_key)
    return candidates


def _reserve_service_floors(
    candidates: list[PlannedSearch],
    quotas: dict[str, tuple[int, int]],
    *,
    budget_cycle: int,
    remaining_daily: int,
    seen_targets: set[tuple[str, int]],
    service_counts: Counter[str],
) -> tuple[list[PlannedSearch], int]:
    """Reserve configured per-service minimum slots for non-upgrade candidates."""
    reserved: list[PlannedSearch] = []
    daily_picked = 0
    if budget_cycle < 2:
        return reserved, daily_picked

    for service, (floor, cap) in quotas.items():
        headroom = max(0, budget_cycle - 1 - len(reserved))
        effective_floor = min(floor, cap, headroom)
        if effective_floor <= 0:
            continue
        for cand in candidates:
            if service_counts[service] >= effective_floor:
                break
            if cand.unit.service != service or cand.unit.is_upgrade:
                continue
            tkey = (cand.unit.service, cand.unit.target_id)
            if tkey in seen_targets:
                continue
            if cand.tier == PriorityTier.DAILY_TRICKLE:
                if daily_picked >= remaining_daily:
                    continue
                daily_picked += 1
            seen_targets.add(tkey)
            reserved.append(cand)
            service_counts[service] += 1
    return reserved, daily_picked


def _fill_remaining_budget(
    candidates: list[PlannedSearch],
    selected: list[PlannedSearch],
    quotas: dict[str, tuple[int, int]],
    *,
    budget_cycle: int,
    remaining_daily: int,
    remaining_upgrades: int,
    daily_picked: int,
    seen_targets: set[tuple[str, int]],
    service_counts: Counter[str],
) -> list[PlannedSearch]:
    """Fill remaining cycle slots in priority order while honoring tier and service caps."""
    upgrade_picked = 0
    for cand in candidates:
        if len(selected) >= budget_cycle:
            break
        tkey = (cand.unit.service, cand.unit.target_id)
        if tkey in seen_targets:
            continue
        quota = quotas.get(cand.unit.service)
        if quota is not None and service_counts[cand.unit.service] >= quota[1]:
            continue
        if cand.tier == PriorityTier.DAILY_TRICKLE:
            if daily_picked >= remaining_daily:
                continue
            daily_picked += 1
        if cand.tier == PriorityTier.CUTOFF_UPGRADE:
            if upgrade_picked >= remaining_upgrades:
                continue
            upgrade_picked += 1

        seen_targets.add(tkey)
        service_counts[cand.unit.service] += 1
        selected.append(cand)
    return selected


def build_search_plan(
    units: list[WorkUnit],
    states: dict[str, UnitState],
    cfg: Config,
    *,
    active_target_keys: set[tuple[str, int]] | None = None,
    watched_titles: set[str] | None = None,
    searches_24h: int = 0,
    daily_searches_24h: int = 0,
    upgrade_searches_24h: int = 0,
    service_quotas: dict[str, tuple[int, int]] | None = None,
    now: float | None = None,
) -> list[PlannedSearch]:
    """Select up to `cfg.max_searches_per_cycle` eligible WorkUnits respecting all budgets & fairness."""
    now = time.time() if now is None else now
    remaining_day = max(0, cfg.max_searches_per_day - searches_24h)
    budget_cycle = min(cfg.max_searches_per_cycle, remaining_day)
    if budget_cycle <= 0:
        return []

    remaining_daily = max(0, cfg.max_daily_show_searches_per_day - daily_searches_24h)
    remaining_upgrades = max(0, cfg.max_upgrade_searches_per_day - upgrade_searches_24h)
    quotas = cfg.service_search_quotas if service_quotas is None else service_quotas

    candidates = _collect_eligible_candidates(
        units,
        states,
        cfg,
        active_targets=active_target_keys or set(),
        watched_set=watched_titles or set(),
        remaining_daily=remaining_daily,
        remaining_upgrades=remaining_upgrades,
        now=now,
    )

    seen_targets: set[tuple[str, int]] = set()
    service_counts: Counter[str] = Counter()
    selected, daily_picked = _reserve_service_floors(
        candidates,
        quotas,
        budget_cycle=budget_cycle,
        remaining_daily=remaining_daily,
        seen_targets=seen_targets,
        service_counts=service_counts,
    )
    selected = _fill_remaining_budget(
        candidates,
        selected,
        quotas,
        budget_cycle=budget_cycle,
        remaining_daily=remaining_daily,
        remaining_upgrades=remaining_upgrades,
        daily_picked=daily_picked,
        seen_targets=seen_targets,
        service_counts=service_counts,
    )

    selected.sort(key=_plan_sort_key)
    return selected
