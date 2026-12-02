from __future__ import annotations

from pathlib import Path

from keeparr.ledger import Ledger, compute_backoff_seconds


def test_backoff_progression_and_determinism() -> None:
    sched = (24, 72, 168)
    d1 = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.0)
    d2 = compute_backoff_seconds(2, "sonarr:season:1:1", sched, jitter_frac=0.0)
    d3 = compute_backoff_seconds(3, "sonarr:season:1:1", sched, jitter_frac=0.0)
    d4 = compute_backoff_seconds(9, "sonarr:season:1:1", sched, jitter_frac=0.0)
    assert (d1, d2, d3, d4) == (24 * 3600, 72 * 3600, 168 * 3600, 168 * 3600)

    # Jitter stays within bounds and is deterministic across calls
    j_a = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.15)
    j_b = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.15)
    assert j_a == j_b
    assert 24 * 3600 * 0.85 <= j_a <= 24 * 3600 * 1.15


def test_ledger_sync_progress_resets_backoff_and_dry_run_does_not_advance(tmp_path: Path) -> None:
    db = tmp_path / "keeparr.db"
    now = 1_700_000_000.0
    with Ledger(db) as ledger:
        st0 = ledger.sync_unit("sonarr:season:10:1", "sonarr", "season", "Show S01", 10, False, 5, now=now)
        assert st0.attempts == 0

        # Shadow-mode search must NOT advance attempts or live 24h counter
        ledger.record_search("sonarr:season:10:1", "sonarr", False, (24, 72), 0.0, dry_run=True, detail="shadow", now=now)
        assert ledger.get_unit_state("sonarr:season:10:1").attempts == 0
        assert ledger.searches_in_window(86400.0, now=now) == (0, 0, 0)

        # Live search advances attempts, sets next_eligible_at, increments 24h counter
        nxt = ledger.record_search("sonarr:season:10:1", "sonarr", False, (24, 72), 0.0, dry_run=False, detail="live", now=now)
        assert nxt == now + 24 * 3600
        assert ledger.get_unit_state("sonarr:season:10:1").attempts == 1
        assert ledger.searches_in_window(86400.0, now=now) == (1, 0, 0)

        # Missing count drops (5 -> 2): progress detected -> backoff resets automatically!
        st_prog = ledger.sync_unit("sonarr:season:10:1", "sonarr", "season", "Show S01", 10, False, 2, now=now + 60)
        assert st_prog.attempts == 0
        assert st_prog.next_eligible_at == 0.0

        # Pruning removes completed units
        removed = ledger.prune_resolved_units("sonarr", set())
        assert removed == 1
        assert ledger.get_unit_state("sonarr:season:10:1") is None
