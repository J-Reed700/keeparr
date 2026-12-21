"""SQLite WAL state ledger for backoff tracking, stalled strikes, indexer recovery, and audit log."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any

from tendd.domain.config import Config
from tendd.domain.models import UnitState

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS work_units (
    unit_key          TEXT PRIMARY KEY,
    service           TEXT NOT NULL,
    kind              TEXT NOT NULL,
    title             TEXT NOT NULL,
    target_id         INTEGER NOT NULL,
    is_daily          INTEGER NOT NULL DEFAULT 0,
    last_missing      INTEGER NOT NULL DEFAULT 0,
    attempts          INTEGER NOT NULL DEFAULT 0,
    last_searched_at  REAL NOT NULL DEFAULT 0,
    next_eligible_at  REAL NOT NULL DEFAULT 0,
    first_seen_at     REAL NOT NULL,
    last_seen_at      REAL NOT NULL,
    failing_at_search TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_work_units_service ON work_units(service);

CREATE TABLE IF NOT EXISTS queue_triage (
    triage_key        TEXT PRIMARY KEY,
    service           TEXT NOT NULL,
    target_id         INTEGER NOT NULL,
    download_id       TEXT NOT NULL,
    title             TEXT NOT NULL,
    action_count      INTEGER NOT NULL DEFAULT 0,
    last_action       TEXT NOT NULL DEFAULT '',
    created_at        REAL NOT NULL DEFAULT 0,
    last_action_at    REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS stalled_strikes (
    download_id       TEXT PRIMARY KEY,
    strikes           INTEGER NOT NULL DEFAULT 0,
    last_seen_at      REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS audit_log (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                REAL NOT NULL,
    category          TEXT NOT NULL,   -- 'search' | 'search_daily' | 'search_upgrade' | 'triage' | 'guard' | 'notify' | 'recovery'
    service           TEXT NOT NULL,
    unit_key          TEXT NOT NULL,
    action            TEXT NOT NULL,
    dry_run           INTEGER NOT NULL,
    detail            TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_log(ts);
CREATE INDEX IF NOT EXISTS idx_audit_cat_ts ON audit_log(category, ts);

CREATE TABLE IF NOT EXISTS notifications (
    alert_key         TEXT PRIMARY KEY,
    last_sent_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key               TEXT PRIMARY KEY,
    value             TEXT NOT NULL
);
"""


def compute_backoff_seconds(
    attempts: int,
    unit_key: str,
    schedule_hours: tuple[int, ...] = Config.backoff_hours,
    jitter_frac: float = Config.backoff_jitter_frac,
) -> float:
    """Deterministic-jitter exponential backoff based on attempt count (1-indexed)."""
    if not schedule_hours:
        schedule_hours = Config.backoff_hours
    idx = min(max(0, attempts - 1), len(schedule_hours) - 1)
    base_s = schedule_hours[idx] * 3600.0
    if jitter_frac <= 0:
        return base_s
    digest = hashlib.blake2b(f"{unit_key}:{attempts}".encode(), digest_size=4).digest()
    unit_val = int.from_bytes(digest, "big") / 0xFFFFFFFF
    factor = 1.0 + (unit_val * 2.0 - 1.0) * jitter_frac
    return max(60.0, base_s * factor)


class Ledger:
    """Persistent SQLite WAL store for tendd."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        initialize: bool = True,
        read_only: bool = False,
    ) -> None:
        self.db_path = Path(db_path)
        self.read_only = read_only
        self._batch_depth = 0
        if read_only:
            self._conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=10.0)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute("PRAGMA query_only=ON")
        else:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.db_path), timeout=10.0)
            self._conn.row_factory = sqlite3.Row
            if initialize:
                self._conn.executescript(SCHEMA_SQL)
                self._migrate()
            else:
                self._conn.execute("PRAGMA busy_timeout=5000")

    def _migrate(self) -> None:
        """Additive schema migrations for existing tendd.db files."""
        work_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(work_units)").fetchall()}
        if "failing_at_search" not in work_cols:
            self._conn.execute("ALTER TABLE work_units ADD COLUMN failing_at_search TEXT NOT NULL DEFAULT ''")

        triage_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(queue_triage)").fetchall()}
        if "created_at" not in triage_cols:
            self._conn.execute("ALTER TABLE queue_triage ADD COLUMN created_at REAL NOT NULL DEFAULT 0")
            self._conn.execute("UPDATE queue_triage SET created_at = last_action_at WHERE created_at = 0")

        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_work_units_service ON work_units(service)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_queue_triage_target ON queue_triage(service, target_id, created_at)"
        )
        self._conn.commit()

    def _maybe_commit(self) -> None:
        if self._batch_depth == 0:
            self._conn.commit()

    @contextmanager
    def batch(self) -> Iterator[Ledger]:
        """Group multiple write operations into a single SQLite transaction."""
        self._batch_depth += 1
        try:
            yield self
            if self._batch_depth == 1:
                self._conn.commit()
        except BaseException:
            if self._batch_depth == 1:
                self._conn.rollback()
            raise
        finally:
            self._batch_depth -= 1

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Ledger:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    # ---- Work unit state ----

    def sync_unit(
        self,
        unit_key: str,
        service: str,
        kind: str,
        title: str,
        target_id: int,
        is_daily: bool,
        missing_count: int,
        now: float | None = None,
    ) -> UnitState:
        now = time.time() if now is None else now
        row = self._conn.execute(
            "SELECT attempts, last_missing, last_searched_at, next_eligible_at FROM work_units WHERE unit_key = ?",
            (unit_key,),
        ).fetchone()
        if row is None:
            self._conn.execute(
                """INSERT INTO work_units
                   (unit_key, service, kind, title, target_id, is_daily, last_missing,
                    attempts, last_searched_at, next_eligible_at, first_seen_at, last_seen_at, failing_at_search)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, '')""",
                (unit_key, service, kind, title, target_id, int(is_daily), missing_count, now, now),
            )
            self._maybe_commit()
            return UnitState(unit_key, 0, missing_count, 0.0, 0.0)

        attempts = int(row["attempts"])
        last_missing = int(row["last_missing"])
        next_eligible = float(row["next_eligible_at"])
        progress_reset = attempts > 0 and missing_count < last_missing
        if progress_reset:
            attempts = 0
            next_eligible = 0.0

        self._conn.execute(
            """UPDATE work_units
               SET title = ?, is_daily = ?, last_missing = ?, attempts = ?,
                   next_eligible_at = ?, last_seen_at = ?,
                   failing_at_search = CASE WHEN ? THEN '' ELSE failing_at_search END
               WHERE unit_key = ?""",
            (title, int(is_daily), missing_count, attempts, next_eligible, now, int(progress_reset), unit_key),
        )
        self._maybe_commit()
        return UnitState(
            unit_key=unit_key,
            attempts=attempts,
            last_missing=missing_count,
            last_searched_at=float(row["last_searched_at"]),
            next_eligible_at=next_eligible,
        )

    def prune_resolved_units(self, service: str, active_keys: set[str]) -> int:
        rows = self._conn.execute(
            "SELECT unit_key FROM work_units WHERE service = ?", (service,)
        ).fetchall()
        stale = [r["unit_key"] for r in rows if r["unit_key"] not in active_keys]
        if not stale:
            return 0
        self._conn.executemany("DELETE FROM work_units WHERE unit_key = ?", [(k,) for k in stale])
        self._maybe_commit()
        return len(stale)

    def get_unit_state(self, unit_key: str) -> UnitState | None:
        row = self._conn.execute(
            "SELECT unit_key, attempts, last_missing, last_searched_at, next_eligible_at "
            "FROM work_units WHERE unit_key = ?",
            (unit_key,),
        ).fetchone()
        if row is None:
            return None
        return UnitState(
            unit_key=row["unit_key"],
            attempts=int(row["attempts"]),
            last_missing=int(row["last_missing"]),
            last_searched_at=float(row["last_searched_at"]),
            next_eligible_at=float(row["next_eligible_at"]),
        )

    def record_search(
        self,
        unit_key: str,
        service: str,
        is_daily: bool,
        schedule_hours: tuple[int, ...],
        jitter_frac: float,
        dry_run: bool,
        detail: str,
        *,
        is_upgrade: bool = False,
        failing_indexers: tuple[str, ...] = (),
        now: float | None = None,
    ) -> float:
        now = time.time() if now is None else now
        next_eligible = 0.0
        if not dry_run:
            state = self.get_unit_state(unit_key)
            attempts = (state.attempts if state else 0) + 1
            delay = compute_backoff_seconds(attempts, unit_key, schedule_hours, jitter_frac)
            next_eligible = now + delay
            failing_str = ",".join(sorted(failing_indexers))
            self._conn.execute(
                """UPDATE work_units
                   SET attempts = ?, last_searched_at = ?, next_eligible_at = ?, failing_at_search = ?
                   WHERE unit_key = ?""",
                (attempts, now, next_eligible, failing_str, unit_key),
            )
        cat = "search_upgrade" if is_upgrade else ("search_daily" if is_daily else "search")
        self.record_audit(cat, service, unit_key, "trigger_search", dry_run, detail, now=now)
        return next_eligible

    def reset_backoffs_for_recovered_indexers(self, recovered: set[str], now: float | None = None) -> int:
        """Reset cooldowns on units whose last search occurred while a now-healthy indexer was failing."""
        if not recovered:
            return 0
        now = time.time() if now is None else now
        rows = self._conn.execute(
            "SELECT unit_key, failing_at_search FROM work_units WHERE next_eligible_at > ? AND failing_at_search != ''",
            (now,),
        ).fetchall()
        to_reset: list[tuple[str]] = []
        for r in rows:
            failed_then = {x for x in str(r["failing_at_search"]).split(",") if x}
            if failed_then & recovered:
                to_reset.append((r["unit_key"],))
        if not to_reset:
            return 0
        self._conn.executemany(
            "UPDATE work_units SET attempts = 0, next_eligible_at = 0, failing_at_search = '' WHERE unit_key = ?",
            to_reset,
        )
        self._maybe_commit()
        return len(to_reset)

    def reset_unit_backoff(self, unit_key: str) -> bool:
        cur = self._conn.execute(
            "UPDATE work_units SET attempts = 0, next_eligible_at = 0, failing_at_search = '' WHERE unit_key = ?",
            (unit_key,),
        )
        self._maybe_commit()
        return cur.rowcount > 0

    def reset_all_backoffs(self, service: str | None = None) -> int:
        if service:
            cur = self._conn.execute(
                "UPDATE work_units SET attempts = 0, next_eligible_at = 0, failing_at_search = '' WHERE service = ?",
                (service,),
            )
        else:
            cur = self._conn.execute(
                "UPDATE work_units SET attempts = 0, next_eligible_at = 0, failing_at_search = ''"
            )
        self._maybe_commit()
        return cur.rowcount

    # ---- Stalled torrent strike counter ----

    def get_stalled_strikes(self, download_id: str) -> int:
        row = self._conn.execute(
            "SELECT strikes FROM stalled_strikes WHERE download_id = ?", (download_id,)
        ).fetchone()
        return int(row["strikes"]) if row else 0

    def record_stalled_strike(self, download_id: str, now: float | None = None) -> int:
        now = time.time() if now is None else now
        row = self._conn.execute(
            """INSERT INTO stalled_strikes (download_id, strikes, last_seen_at)
               VALUES (?, 1, ?)
               ON CONFLICT(download_id) DO UPDATE SET
                   strikes = strikes + 1,
                   last_seen_at = excluded.last_seen_at
               RETURNING strikes""",
            (download_id, now),
        ).fetchone()
        self._maybe_commit()
        return int(row["strikes"]) if row else 1

    def clear_stalled_strike(self, download_id: str) -> None:
        self._conn.execute("DELETE FROM stalled_strikes WHERE download_id = ?", (download_id,))
        self._maybe_commit()

    def prune_stalled_strikes(self, active_download_ids: set[str]) -> None:
        rows = self._conn.execute("SELECT download_id FROM stalled_strikes").fetchall()
        stale = [(r["download_id"],) for r in rows if r["download_id"] not in active_download_ids]
        if stale:
            self._conn.executemany("DELETE FROM stalled_strikes WHERE download_id = ?", stale)
            self._maybe_commit()

    # ---- Rolling 24h budgets ----

    def searches_in_window(
        self, window_seconds: float = 86400.0, now: float | None = None
    ) -> tuple[int, int, int]:
        """Return (total_live_searches, daily_show_searches, upgrade_searches) in trailing window."""
        now = time.time() if now is None else now
        since = now - window_seconds
        rows = self._conn.execute(
            """SELECT category, COUNT(*) AS cnt
               FROM audit_log
               WHERE dry_run = 0
                 AND category IN ('search', 'search_daily', 'search_upgrade')
                 AND ts >= ?
               GROUP BY category""",
            (since,),
        ).fetchall()
        counts = {str(r["category"]): int(r["cnt"]) for r in rows}
        daily = counts.get("search_daily", 0)
        upgrades = counts.get("search_upgrade", 0)
        total = counts.get("search", 0) + daily + upgrades
        return total, daily, upgrades

    # ---- Queue triage retry tracking ----

    def target_triage_count(
        self, service: str, target_id: int, window_seconds: float = 86400.0, now: float | None = None
    ) -> int:
        now = time.time() if now is None else now
        since = now - window_seconds
        row = self._conn.execute(
            """SELECT COALESCE(SUM(action_count), 0)
               FROM queue_triage
               WHERE service = ? AND target_id = ? AND created_at >= ?""",
            (service, target_id, since),
        ).fetchone()
        return int(row[0])

    def record_triage(
        self,
        service: str,
        target_id: int,
        download_id: str,
        title: str,
        action: str,
        dry_run: bool,
        detail: str,
        now: float | None = None,
    ) -> None:
        now = time.time() if now is None else now
        tkey = f"{service}:target:{target_id}:{download_id}"
        if not dry_run:
            self._conn.execute(
                """INSERT INTO queue_triage
                   (triage_key, service, target_id, download_id, title, action_count, last_action, created_at, last_action_at)
                   VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?)
                   ON CONFLICT(triage_key) DO UPDATE SET
                       action_count = action_count + 1,
                       last_action = excluded.last_action,
                       created_at = CASE WHEN created_at = 0 THEN excluded.created_at ELSE created_at END,
                       last_action_at = excluded.last_action_at""",
                (tkey, service, target_id, download_id, title, action, now, now),
            )
        self.record_audit("triage", service, tkey, action, dry_run, detail, now=now)

    # ---- Retention hygiene ----

    def prune_old_records(
        self,
        *,
        audit_days: int = 90,
        notif_days: int = 90,
        now: float | None = None,
    ) -> dict[str, int]:
        """Delete expired rows from audit_log, queue_triage, and notifications."""
        now = time.time() if now is None else now
        audit_cutoff = now - audit_days * 86400.0
        notif_cutoff = now - notif_days * 86400.0

        cur_audit = self._conn.execute("DELETE FROM audit_log WHERE ts < ?", (audit_cutoff,))
        cur_triage = self._conn.execute(
            "DELETE FROM queue_triage WHERE last_action_at < ? AND created_at < ?",
            (audit_cutoff, audit_cutoff),
        )
        cur_notif = self._conn.execute("DELETE FROM notifications WHERE last_sent_at < ?", (notif_cutoff,))
        self._maybe_commit()
        return {
            "audit_log": cur_audit.rowcount,
            "queue_triage": cur_triage.rowcount,
            "notifications": cur_notif.rowcount,
        }

    # ---- Audit & alerts & metadata ----

    def record_audit(
        self,
        category: str,
        service: str,
        unit_key: str,
        action: str,
        dry_run: bool,
        detail: str,
        now: float | None = None,
    ) -> None:
        now = time.time() if now is None else now
        self._conn.execute(
            """INSERT INTO audit_log (ts, category, service, unit_key, action, dry_run, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (now, category, service, unit_key, action, int(dry_run), detail),
        )
        self._maybe_commit()

    def recent_audit(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT id, ts, category, service, unit_key, action, dry_run, detail "
            "FROM audit_log ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def can_notify(self, alert_key: str, cooldown_seconds: float, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        row = self._conn.execute(
            "SELECT last_sent_at FROM notifications WHERE alert_key = ?", (alert_key,)
        ).fetchone()
        if row is None:
            return True
        return (now - float(row["last_sent_at"])) >= cooldown_seconds

    def mark_notified(self, alert_key: str, now: float | None = None) -> None:
        now = time.time() if now is None else now
        self._conn.execute(
            """INSERT INTO notifications (alert_key, last_sent_at) VALUES (?, ?)
               ON CONFLICT(alert_key) DO UPDATE SET last_sent_at = excluded.last_sent_at""",
            (alert_key, now),
        )
        self._maybe_commit()

    def save_json(self, key: str, payload: Any) -> None:
        self._conn.execute(
            """INSERT INTO meta (key, value) VALUES (?, ?)
               ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (key, json.dumps(payload, separators=(",", ":"))),
        )
        self._maybe_commit()

    def load_json(self, key: str) -> Any:
        row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        if row is None:
            return None
        try:
            return json.loads(row["value"])
        except ValueError:
            return None

    def summary_stats(self, now: float | None = None) -> dict[str, Any]:
        now = time.time() if now is None else now
        total_24h, daily_24h, upgrade_24h = self.searches_in_window(86400.0, now=now)
        row = self._conn.execute(
            """SELECT COUNT(*) AS tracked,
                      COALESCE(SUM(CASE WHEN next_eligible_at > ? THEN 1 ELSE 0 END), 0) AS cooling
               FROM work_units""",
            (now,),
        ).fetchone()
        return {
            "tracked_units": int(row["tracked"]),
            "cooling_down_units": int(row["cooling"]),
            "live_searches_24h": total_24h,
            "daily_show_searches_24h": daily_24h,
            "upgrade_searches_24h": upgrade_24h,
            "db_size_bytes": os.path.getsize(self.db_path) if self.db_path.exists() else 0,
        }
