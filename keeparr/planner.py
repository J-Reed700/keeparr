"""Pure priority, fairness, watch-weighted, & backoff search planner.

- Tiers: T1 FINISH_LINE -> T2 BACKFILL -> T3 DAILY_TRICKLE -> T4 CUTOFF_UPGRADE.
- Watch-weighted boost: shows/movies actively in Jellyfin Next Up / Resume get +40 score.
- Multi-service fairness: reserves `min_radarr_searches_per_cycle` for Radarr missing movies
  whenever Radarr has eligible movies so movies backfill alongside TV shows.
"""

from __future__ import annotations

import time

from keeparr.config import Config
from keeparr.ledger import UnitState
from keeparr.models import PlannedSearch, PriorityTier, UnitKind, WorkUnit, normalize_title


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
    watched_boost_points: float = 40.0,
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
    now: float | None = None,
) -> list[PlannedSearch]:
    """Select up to `cfg.max_searches_per_cycle` eligible WorkUnits respecting all budgets & fairness."""
    now = time.time() if now is None else now
    active_targets = active_target_keys or set()
    watched_set = watched_titles or set()

    remaining_day = max(0, cfg.max_searches_per_day - searches_24h)
    budget_cycle = min(cfg.max_searches_per_cycle, remaining_day)
    if budget_cycle <= 0:
        return []

    remaining_daily = max(0, cfg.max_daily_show_searches_per_day - daily_searches_24h)
    remaining_upgrades = max(0, cfg.max_upgrade_searches_per_day - upgrade_searches_24h)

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

    # Deterministic order: tier ASC, score DESC, key ASC
    candidates.sort(key=lambda p: (int(p.tier), -p.score, p.unit.key))

    selected: list[PlannedSearch] = []
    seen_targets: set[tuple[str, int]] = set()
    daily_picked = 0
    upgrade_picked = 0
    radarr_picked = 0

    # Multi-service fairness: reserve up to `min_radarr_searches_per_cycle` for eligible non-upgrade Radarr movies
    # when budget_cycle >= 2 so movies steadily backfill alongside Sonarr T1/T2 seasons.
    radarr_floor = (
        min(cfg.min_radarr_searches_per_cycle, cfg.max_radarr_searches_per_cycle, budget_cycle - 1)
        if budget_cycle >= 2
        else 0
    )
    if radarr_floor > 0:
        radarr_missing = [c for c in candidates if c.unit.service == "radarr" and not c.unit.is_upgrade]
        for cand in radarr_missing:
            if radarr_picked >= radarr_floor:
                break
            tkey = (cand.unit.service, cand.unit.target_id)
            if tkey in seen_targets:
                continue
            seen_targets.add(tkey)
            selected.append(cand)
            radarr_picked += 1

    for cand in candidates:
        if len(selected) >= budget_cycle:
            break
        tkey = (cand.unit.service, cand.unit.target_id)
        if tkey in seen_targets:
            continue
        if cand.tier == PriorityTier.DAILY_TRICKLE:
            if daily_picked >= remaining_daily:
                continue
            daily_picked += 1
        if cand.tier == PriorityTier.CUTOFF_UPGRADE:
            if upgrade_picked >= remaining_upgrades:
                continue
            upgrade_picked += 1
        if cand.unit.service == "radarr":
            if radarr_picked >= cfg.max_radarr_searches_per_cycle:
                continue
            radarr_picked += 1

        seen_targets.add(tkey)
        selected.append(cand)

    # Sort final selected set for tidy display (tier ASC, score DESC)
    selected.sort(key=lambda p: (int(p.tier), -p.score, p.unit.key))
    return selected
