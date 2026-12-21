from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest

from tendd.adapters.base import ArrClientError
from tendd.adapters.guards import check_backpressure, check_indexers, check_storage
from tendd.domain.config import Config


class _StubAdapter:
    def __init__(self, name: str, cmds: int = 0) -> None:
        self.name = name
        self._cmds = cmds

    def list_active_commands(self) -> int:
        return self._cmds


class _StubSab:
    def __init__(self, n: int) -> None:
        self._n = n

    def active_count(self) -> int:
        return self._n


class _StubQbit:
    def __init__(self, n: int) -> None:
        self._n = n

    def active_downloading_count(self) -> int:
        return self._n


class _StubProwlarr:
    def __init__(self, summary: dict | None = None, err: bool = False) -> None:
        self._summary = summary or {}
        self._err = err

    def indexer_summary(self) -> dict:
        if self._err:
            raise ArrClientError("down")
        return self._summary


class GuardsAndConfigTests(unittest.TestCase):
    def test_storage_guard_enforces_mergerfs_and_floors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            merged = tmp_path / "merged"
            nvme = tmp_path / "nvme"
            merged.mkdir()
            nvme.mkdir()
            cfg = Config(
                storage_path=str(merged),
                scratch_path=str(nvme),
                require_mergerfs=True,
                min_storage_free_gib=500.0,
                min_scratch_free_gib=80.0,
            )

            ok = check_storage(
                cfg,
                fstype_fn=lambda _: (str(merged), "fuse.mergerfs"),
                free_gib_fn=lambda p: 600.0 if p == str(merged) else 200.0,
            )
            self.assertTrue(ok.ok)

            wrong_fs = check_storage(
                cfg,
                fstype_fn=lambda _: ("/", "btrfs"),
                free_gib_fn=lambda _: 900.0,
            )
            self.assertFalse(wrong_fs.ok)
            self.assertIn("fuse.mergerfs", wrong_fs.detail)

            low_nvme = check_storage(
                cfg,
                fstype_fn=lambda _: (str(merged), "fuse.mergerfs"),
                free_gib_fn=lambda p: 1000.0 if p == str(merged) else 40.0,
            )
            self.assertFalse(low_nvme.ok)
            self.assertIn("40.0 GiB", low_nvme.detail)

    def test_storage_guard_default_config_is_opt_in_and_portable(self) -> None:
        cfg = Config()
        self.assertEqual(cfg.storage_path, "")
        self.assertEqual(cfg.scratch_path, "")
        self.assertFalse(cfg.require_mergerfs)

        res = check_storage(cfg)
        self.assertTrue(res.ok)
        self.assertIn("no storage floor paths configured", res.detail)

    def test_config_from_env_single_source_defaults_and_log_level(self) -> None:
        saved = dict(os.environ)
        try:
            for k in list(os.environ):
                if k.startswith(
                    (
                        "TENDD_",
                        "SONARR_",
                        "RADARR_",
                        "PROWLARR_",
                        "SABNZBD_",
                        "QBIT_",
                        "JELLYFIN_",
                        "NOTIFY_",
                    )
                ):
                    os.environ.pop(k, None)

            # With zero relevant env vars set, Config.from_env() MUST equal Config() field-for-field.
            self.assertEqual(Config.from_env(), Config())

            os.environ["TENDD_LOG_LEVEL"] = "debug"
            cfg_debug = Config.from_env()
            self.assertEqual(cfg_debug.log_level, "DEBUG")
            self.assertEqual(cfg_debug.service_search_quotas, {"radarr": (1, 2)})
        finally:
            os.environ.clear()
            os.environ.update(saved)

    def test_config_from_env_supports_generic_and_legacy_storage_vars(self) -> None:
        saved = dict(os.environ)
        try:
            for k in (
                "TENDD_STORAGE_PATH",
                "TENDD_MERGED_PATH",
                "TENDD_MIN_STORAGE_FREE_GIB",
                "TENDD_MIN_MERGED_FREE_GIB",
                "TENDD_SCRATCH_PATH",
                "TENDD_NVME_PATH",
                "TENDD_MIN_SCRATCH_FREE_GIB",
                "TENDD_MIN_NVME_FREE_GIB",
                "TENDD_REQUIRE_MERGERFS",
            ):
                os.environ.pop(k, None)

            default_cfg = Config.from_env()
            self.assertEqual(default_cfg.storage_path, "")
            self.assertEqual(default_cfg.scratch_path, "")
            self.assertFalse(default_cfg.require_mergerfs)

            os.environ["TENDD_STORAGE_PATH"] = "/data/media"
            os.environ["TENDD_MIN_STORAGE_FREE_GIB"] = "250"
            os.environ["TENDD_SCRATCH_PATH"] = "/data/scratch"
            os.environ["TENDD_MIN_SCRATCH_FREE_GIB"] = "40"
            generic_cfg = Config.from_env()
            self.assertEqual(generic_cfg.storage_path, "/data/media")
            self.assertEqual(generic_cfg.min_storage_free_gib, 250.0)
            self.assertEqual(generic_cfg.scratch_path, "/data/scratch")
            self.assertEqual(generic_cfg.min_scratch_free_gib, 40.0)

            os.environ.pop("TENDD_STORAGE_PATH")
            os.environ.pop("TENDD_MIN_STORAGE_FREE_GIB")
            os.environ.pop("TENDD_SCRATCH_PATH")
            os.environ.pop("TENDD_MIN_SCRATCH_FREE_GIB")
            os.environ["TENDD_MERGED_PATH"] = "/merged"
            os.environ["TENDD_MIN_MERGED_FREE_GIB"] = "500"
            os.environ["TENDD_NVME_PATH"] = "/nvme"
            os.environ["TENDD_MIN_NVME_FREE_GIB"] = "80"
            os.environ["TENDD_REQUIRE_MERGERFS"] = "1"
            legacy_cfg = Config.from_env()
            self.assertEqual(legacy_cfg.storage_path, "/merged")
            self.assertEqual(legacy_cfg.min_storage_free_gib, 500.0)
            self.assertEqual(legacy_cfg.scratch_path, "/nvme")
            self.assertEqual(legacy_cfg.min_scratch_free_gib, 80.0)
            self.assertTrue(legacy_cfg.require_mergerfs)
        finally:
            os.environ.clear()
            os.environ.update(saved)

    def test_backpressure_guard_blocks_on_downloads_or_arr_commands(self) -> None:
        cfg = Config(max_active_downloads=10, max_active_arr_commands=3)
        self.assertTrue(
            check_backpressure(cfg, adapters=[_StubAdapter("sonarr", 1)], sab=_StubSab(3), qbit=_StubQbit(2)).ok
        )

        dl_full = check_backpressure(cfg, adapters=[_StubAdapter("sonarr", 0)], sab=_StubSab(7), qbit=_StubQbit(4))
        self.assertFalse(dl_full.ok)

        cmd_full = check_backpressure(
            cfg, adapters=[_StubAdapter("sonarr", 2), _StubAdapter("radarr", 1)], sab=_StubSab(0)
        )
        self.assertFalse(cmd_full.ok)

    def test_indexer_guard_blocks_when_zero_healthy_or_unreachable(self) -> None:
        cfg = Config(require_healthy_indexer=True)
        ok = check_indexers(
            cfg,
            _StubProwlarr(
                {
                    "enabled_count": 3,
                    "healthy_count": 1,
                    "failing_names": ["Tabula Rasa"],
                    "healthy_usenet": 1,
                    "healthy_torrent": 0,
                }
            ),
        )
        self.assertTrue(ok.ok)
        self.assertIn("Tabula Rasa", ok.detail)

        none_healthy = check_indexers(
            cfg, _StubProwlarr({"enabled_count": 2, "healthy_count": 0, "failing_names": ["NZBgeek", "Tabula Rasa"]})
        )
        self.assertFalse(none_healthy.ok)

        unreachable = check_indexers(cfg, _StubProwlarr(err=True))
        self.assertFalse(unreachable.ok)


if __name__ == "__main__":
    unittest.main()
