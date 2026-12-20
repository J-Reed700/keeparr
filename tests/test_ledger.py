from __future__ import annotations

from pathlib import Path
import sqlite3
import tempfile
import unittest

from keeparr.ledger import Ledger, compute_backoff_seconds


class LedgerTests(unittest.TestCase):
    def test_backoff_progression_and_determinism(self) -> None:
        sched = (24, 72, 168)
        d1 = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.0)
        d2 = compute_backoff_seconds(2, "sonarr:season:1:1", sched, jitter_frac=0.0)
        d3 = compute_backoff_seconds(3, "sonarr:season:1:1", sched, jitter_frac=0.0)
        d4 = compute_backoff_seconds(9, "sonarr:season:1:1", sched, jitter_frac=0.0)
        self.assertEqual((d1, d2, d3, d4), (24 * 3600, 72 * 3600, 168 * 3600, 168 * 3600))

        # Jitter stays within bounds and is deterministic across calls
        j_a = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.15)
        j_b = compute_backoff_seconds(1, "sonarr:season:1:1", sched, jitter_frac=0.15)
        self.assertEqual(j_a, j_b)
        self.assertGreaterEqual(j_a, 24 * 3600 * 0.85)
        self.assertLessEqual(j_a, 24 * 3600 * 1.15)

    def test_ledger_sync_progress_resets_backoff_and_dry_run_does_not_advance(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "keeparr.db"
            now = 1_700_000_000.0
            with Ledger(db) as ledger:
                st0 = ledger.sync_unit("sonarr:season:10:1", "sonarr", "season", "Show S01", 10, False, 5, now=now)
                self.assertEqual(st0.attempts, 0)

                # Shadow-mode search must NOT advance attempts or live 24h counter
                ledger.record_search(
                    "sonarr:season:10:1", "sonarr", False, (24, 72), 0.0, dry_run=True, detail="shadow", now=now
                )
                self.assertEqual(ledger.get_unit_state("sonarr:season:10:1").attempts, 0)
                self.assertEqual(ledger.searches_in_window(86400.0, now=now), (0, 0, 0))

                # Live search advances attempts, sets next_eligible_at, increments 24h counter
                nxt = ledger.record_search(
                    "sonarr:season:10:1", "sonarr", False, (24, 72), 0.0, dry_run=False, detail="live", now=now
                )
                self.assertEqual(nxt, now + 24 * 3600)
                self.assertEqual(ledger.get_unit_state("sonarr:season:10:1").attempts, 1)
                self.assertEqual(ledger.searches_in_window(86400.0, now=now), (1, 0, 0))

                # Verify single-query category aggregation across regular, daily, and upgrade searches
                ledger.record_search(
                    "sonarr:season:11:1", "sonarr", True, (24,), 0.0, dry_run=False, detail="daily", now=now
                )
                ledger.record_search(
                    "sonarr:upgrade:season:12:1",
                    "sonarr",
                    False,
                    (24,),
                    0.0,
                    dry_run=False,
                    detail="upgrade",
                    is_upgrade=True,
                    now=now,
                )
                self.assertEqual(ledger.searches_in_window(86400.0, now=now), (3, 1, 1))
                self.assertEqual(ledger.record_stalled_strike("dl_hash", now=now), 1)
                self.assertEqual(ledger.record_stalled_strike("dl_hash", now=now + 10), 2)

                # Missing count drops (5 -> 2): progress detected -> backoff resets automatically!
                st_prog = ledger.sync_unit(
                    "sonarr:season:10:1", "sonarr", "season", "Show S01", 10, False, 2, now=now + 60
                )
                self.assertEqual(st_prog.attempts, 0)
                self.assertEqual(st_prog.next_eligible_at, 0.0)

                # Pruning removes completed units
                removed = ledger.prune_resolved_units("sonarr", set())
                self.assertEqual(removed, 1)
                self.assertIsNone(ledger.get_unit_state("sonarr:season:10:1"))

    def test_queue_triage_indexed_count_and_legacy_migration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "keeparr.db"
            now = 1_700_000_000.0

            # Seed a legacy v1.0 schema missing `created_at` and `idx_queue_triage_target`
            conn = sqlite3.connect(str(db))
            conn.executescript(
                """
                CREATE TABLE work_units (
                    unit_key TEXT PRIMARY KEY, service TEXT NOT NULL, kind TEXT NOT NULL,
                    title TEXT NOT NULL, target_id INTEGER NOT NULL, is_daily INTEGER NOT NULL DEFAULT 0,
                    last_missing INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                    last_searched_at REAL NOT NULL DEFAULT 0, next_eligible_at REAL NOT NULL DEFAULT 0,
                    first_seen_at REAL NOT NULL, last_seen_at REAL NOT NULL
                );
                CREATE TABLE queue_triage (
                    triage_key TEXT PRIMARY KEY, service TEXT NOT NULL, target_id INTEGER NOT NULL,
                    download_id TEXT NOT NULL, title TEXT NOT NULL, action_count INTEGER NOT NULL DEFAULT 0,
                    last_action TEXT NOT NULL DEFAULT '', last_action_at REAL NOT NULL DEFAULT 0
                );
                INSERT INTO queue_triage VALUES ('sonarr:target:42:old', 'sonarr', 42, 'old', 'Old', 1, 'empty_import', 1699990000.0);
                """
            )
            conn.commit()
            conn.close()

            with Ledger(db) as ledger:
                # Migrated row backfilled created_at from last_action_at
                self.assertEqual(ledger.target_triage_count("sonarr", 42, now=now), 1)

                # Dry-run triage must NOT increment queue_triage count
                ledger.record_triage("sonarr", 42, "dl_dry", "Show", "empty_import", True, "shadow", now=now)
                self.assertEqual(ledger.target_triage_count("sonarr", 42, now=now), 1)

                # Live triage increments structured queue_triage table
                ledger.record_triage("sonarr", 42, "dl_live1", "Show", "empty_import", False, "live", now=now)
                ledger.record_triage("sonarr", 42, "dl_live2", "Show", "stalled_or_failed", False, "live", now=now)
                self.assertEqual(ledger.target_triage_count("sonarr", 42, now=now), 3)

                # Outside 24h window drops off cleanly
                self.assertEqual(ledger.target_triage_count("sonarr", 42, now=now + 90_000.0), 0)

                # Verify SQLite query planner uses the new composite index
                plan_rows = ledger._conn.execute(
                    "EXPLAIN QUERY PLAN SELECT COALESCE(SUM(action_count), 0) "
                    "FROM queue_triage WHERE service = ? AND target_id = ? AND created_at >= ?",
                    ("sonarr", 42, now - 86400.0),
                ).fetchall()
                plan_text = " ".join(str(r["detail"]) for r in plan_rows)
                self.assertIn("idx_queue_triage_target", plan_text)

    def test_retention_pruning_and_batch_transactions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "keeparr.db"
            now = 1_700_000_000.0
            old = now - 100 * 86400.0
            recent = now - 5 * 86400.0

            with Ledger(db) as ledger:
                # Batch commit persists multiple sync_units in one transaction
                with ledger.batch():
                    ledger.sync_unit("sonarr:season:1:1", "sonarr", "season", "A S01", 1, False, 3, now=now)
                    ledger.sync_unit("sonarr:season:2:1", "sonarr", "season", "B S01", 2, False, 2, now=now)
                self.assertIsNotNone(ledger.get_unit_state("sonarr:season:1:1"))
                self.assertIsNotNone(ledger.get_unit_state("sonarr:season:2:1"))

                # Batch rollback discards uncommitted writes on exception
                with self.assertRaises(RuntimeError):
                    with ledger.batch():
                        ledger.sync_unit("sonarr:season:3:1", "sonarr", "season", "C S01", 3, False, 1, now=now)
                        raise RuntimeError("boom")
                self.assertIsNone(ledger.get_unit_state("sonarr:season:3:1"))

                # Retention pruning deletes >90d audit_log, queue_triage, and notifications, keeping recent rows
                ledger.record_triage("sonarr", 10, "dl_old", "Old", "empty_import", False, "old", now=old)
                ledger.record_triage("sonarr", 10, "dl_new", "New", "empty_import", False, "new", now=recent)
                ledger.mark_notified("alert:old", now=old)
                ledger.mark_notified("alert:new", now=recent)

                pruned = ledger.prune_old_records(audit_days=90, notif_days=90, now=now)
                self.assertEqual(pruned["audit_log"], 1)
                self.assertEqual(pruned["queue_triage"], 1)
                self.assertEqual(pruned["notifications"], 1)
                self.assertEqual(len(ledger.recent_audit(10)), 1)
                self.assertEqual(ledger.target_triage_count("sonarr", 10, window_seconds=30 * 86400.0, now=now), 1)
                self.assertFalse(ledger.can_notify("alert:new", cooldown_seconds=30 * 86400.0, now=now))
                self.assertTrue(ledger.can_notify("alert:old", cooldown_seconds=30 * 86400.0, now=now))

            # Read-only ledger rejects writes at SQLite level
            with Ledger(db, initialize=False, read_only=True) as ro:
                self.assertEqual(ro.summary_stats(now=now)["tracked_units"], 2)
                with self.assertRaises(sqlite3.OperationalError):
                    ro.save_json("forbidden", {"x": 1})

    def test_progress_reset_clears_failing_at_search(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "keeparr.db"
            now = 1_700_000_000.0
            key = "sonarr:season:10:1"
            with Ledger(db) as ledger:
                ledger.sync_unit(key, "sonarr", "season", "Show S01", 10, False, 5, now=now)
                ledger.record_search(
                    key,
                    "sonarr",
                    False,
                    (24, 72),
                    0.0,
                    dry_run=False,
                    detail="live",
                    failing_indexers=("IndexerB", "IndexerA"),
                    now=now,
                )
                row = ledger._conn.execute(
                    "SELECT failing_at_search FROM work_units WHERE unit_key = ?", (key,)
                ).fetchone()
                self.assertEqual(row["failing_at_search"], "IndexerA,IndexerB")

                # Syncing without progress preserves failing_at_search and backoff
                st_same = ledger.sync_unit(key, "sonarr", "season", "Show S01", 10, False, 5, now=now + 60)
                self.assertEqual(st_same.attempts, 1)
                row = ledger._conn.execute(
                    "SELECT failing_at_search FROM work_units WHERE unit_key = ?", (key,)
                ).fetchone()
                self.assertEqual(row["failing_at_search"], "IndexerA,IndexerB")

                # Missing count drops (5 -> 2): progress resets backoff AND clears failing_at_search
                st_prog = ledger.sync_unit(key, "sonarr", "season", "Show S01", 10, False, 2, now=now + 120)
                self.assertEqual(st_prog.attempts, 0)
                self.assertEqual(st_prog.next_eligible_at, 0.0)
                row = ledger._conn.execute(
                    "SELECT failing_at_search FROM work_units WHERE unit_key = ?", (key,)
                ).fetchone()
                self.assertEqual(row["failing_at_search"], "")
                self.assertEqual(ledger.reset_backoffs_for_recovered_indexers({"IndexerA"}, now=now + 120), 0)


if __name__ == "__main__":
    unittest.main()
