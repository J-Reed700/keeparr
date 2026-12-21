from __future__ import annotations

from contextlib import contextmanager, redirect_stderr
import io
import sqlite3
import tempfile
from typing import Any
import unittest
from unittest.mock import patch

from tendd import cli
from tendd.adapters.base import ArrClientError
from tendd.app.runtime import ledger_path, open_ledger
from tendd.domain.config import Config
from tendd.domain.models import QueueRelease
from tendd.engine.ledger import Ledger


class CliAndRuntimeTests(unittest.TestCase):
    def test_run_rejects_mutually_exclusive_apply_and_dry_run(self) -> None:
        err_buf = io.StringIO()
        with redirect_stderr(err_buf), self.assertRaises(SystemExit) as ctx:
            cli.main(["run", "--apply", "--dry-run"])
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("not allowed with argument", err_buf.getvalue())

    def test_dismiss_rejects_empty_and_whitespace_download_id(self) -> None:
        cfg = Config()
        for raw_id in ("", "   ", "\t\n"):
            with self.subTest(download_id=repr(raw_id)):
                err_buf = io.StringIO()
                with (
                    patch("tendd.cli.open_adapters", side_effect=AssertionError("must not open adapters")),
                    redirect_stderr(err_buf),
                ):
                    rc = cli.cmd_dismiss(cfg, raw_id, blocklist=False, remove_from_client=True)
                self.assertEqual(rc, 2)
                self.assertIn("non-empty download_id", err_buf.getvalue())

    def test_dismiss_returns_exit_code_1_cleanly_on_arr_client_error(self) -> None:
        rel = QueueRelease(
            service="sonarr",
            download_id="abc12345",
            queue_ids=(1,),
            title="Show.S01E01",
            protocol="usenet",
            status="completed",
            tracked_status="warning",
            tracked_state="importBlocked",
            output_path="/downloads/show",
            target_id=10,
        )

        class _ListFailsAdapter:
            def list_queue(self) -> list[QueueRelease]:
                raise ArrClientError("sonarr unreachable")

        class _RemoveFailsAdapter:
            def list_queue(self) -> list[QueueRelease]:
                return [rel]

            def remove_queue_release(self, *_args: Any, **_kwargs: Any) -> None:
                raise ArrClientError("delete rejected (HTTP 500)")

        for label, adapter, needle in (
            ("list_queue", _ListFailsAdapter(), "sonarr unreachable"),
            ("remove_queue_release", _RemoveFailsAdapter(), "delete rejected"),
        ):
            with self.subTest(stage=label):

                @contextmanager
                def _fake_open_adapters(_cfg: Config) -> Any:
                    yield [adapter]

                err_buf = io.StringIO()
                with patch("tendd.cli.open_adapters", _fake_open_adapters), redirect_stderr(err_buf):
                    rc = cli.cmd_dismiss(Config(), "abc123", blocklist=True, remove_from_client=True)
                self.assertEqual(rc, 1)
                self.assertIn("Failed to dismiss 'abc123'", err_buf.getvalue())
                self.assertIn(needle, err_buf.getvalue())

    def test_open_ledger_read_only_on_existing_vs_missing_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td)
            db = ledger_path(cfg)
            self.assertFalse(db.exists())

            # When the DB does not exist yet, open_ledger(..., read_only=True) initializes a writable DB
            with open_ledger(cfg, read_only=True) as ledger:
                self.assertFalse(ledger.read_only)
                self.assertTrue(db.exists())
                ledger.save_json("seeded", {"ok": True})

            # Once the DB exists, open_ledger(..., read_only=True) opens strictly read-only without migrating
            with patch.object(Ledger, "_migrate", wraps=Ledger._migrate, autospec=True) as mock_mig:
                with open_ledger(cfg, read_only=True) as ro:
                    self.assertTrue(ro.read_only)
                    self.assertEqual(ro.load_json("seeded"), {"ok": True})
                    with self.assertRaises(sqlite3.OperationalError):
                        ro.save_json("forbidden", {"ok": False})
                self.assertEqual(mock_mig.call_count, 0)


if __name__ == "__main__":
    unittest.main()
