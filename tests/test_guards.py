from __future__ import annotations

from pathlib import Path

from keeparr.adapters.base import ArrClientError
from keeparr.config import Config
from keeparr.guards import check_backpressure, check_indexers, check_storage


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


def test_storage_guard_enforces_mergerfs_and_floors(tmp_path: Path) -> None:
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
    assert ok.ok

    wrong_fs = check_storage(
        cfg,
        fstype_fn=lambda _: ("/", "btrfs"),
        free_gib_fn=lambda _: 900.0,
    )
    assert not wrong_fs.ok
    assert "fuse.mergerfs" in wrong_fs.detail

    low_nvme = check_storage(
        cfg,
        fstype_fn=lambda _: (str(merged), "fuse.mergerfs"),
        free_gib_fn=lambda p: 1000.0 if p == str(merged) else 40.0,
    )
    assert not low_nvme.ok
    assert "40.0 GiB" in low_nvme.detail


def test_storage_guard_default_config_is_opt_in_and_portable() -> None:
    # Default Config() has no hardcoded storage paths and passes out of the box.
    cfg = Config()
    assert cfg.storage_path == ""
    assert cfg.scratch_path == ""
    assert cfg.require_mergerfs is False

    res = check_storage(cfg)
    assert res.ok
    assert "no storage floor paths configured" in res.detail


def test_config_from_env_supports_generic_and_legacy_storage_vars() -> None:
    import os

    saved = dict(os.environ)
    try:
        for k in (
            "KEEPARR_STORAGE_PATH",
            "KEEPARR_MERGED_PATH",
            "KEEPARR_MIN_STORAGE_FREE_GIB",
            "KEEPARR_MIN_MERGED_FREE_GIB",
            "KEEPARR_SCRATCH_PATH",
            "KEEPARR_NVME_PATH",
            "KEEPARR_MIN_SCRATCH_FREE_GIB",
            "KEEPARR_MIN_NVME_FREE_GIB",
            "KEEPARR_REQUIRE_MERGERFS",
        ):
            os.environ.pop(k, None)

        default_cfg = Config.from_env()
        assert default_cfg.storage_path == ""
        assert default_cfg.scratch_path == ""
        assert default_cfg.require_mergerfs is False

        os.environ["KEEPARR_STORAGE_PATH"] = "/data/media"
        os.environ["KEEPARR_MIN_STORAGE_FREE_GIB"] = "250"
        os.environ["KEEPARR_SCRATCH_PATH"] = "/data/scratch"
        os.environ["KEEPARR_MIN_SCRATCH_FREE_GIB"] = "40"
        generic_cfg = Config.from_env()
        assert generic_cfg.storage_path == "/data/media"
        assert generic_cfg.min_storage_free_gib == 250.0
        assert generic_cfg.scratch_path == "/data/scratch"
        assert generic_cfg.min_scratch_free_gib == 40.0

        os.environ.pop("KEEPARR_STORAGE_PATH")
        os.environ.pop("KEEPARR_MIN_STORAGE_FREE_GIB")
        os.environ.pop("KEEPARR_SCRATCH_PATH")
        os.environ.pop("KEEPARR_MIN_SCRATCH_FREE_GIB")
        os.environ["KEEPARR_MERGED_PATH"] = "/merged"
        os.environ["KEEPARR_MIN_MERGED_FREE_GIB"] = "500"
        os.environ["KEEPARR_NVME_PATH"] = "/nvme"
        os.environ["KEEPARR_MIN_NVME_FREE_GIB"] = "80"
        os.environ["KEEPARR_REQUIRE_MERGERFS"] = "1"
        legacy_cfg = Config.from_env()
        assert legacy_cfg.storage_path == "/merged"
        assert legacy_cfg.min_storage_free_gib == 500.0
        assert legacy_cfg.scratch_path == "/nvme"
        assert legacy_cfg.min_scratch_free_gib == 80.0
        assert legacy_cfg.require_mergerfs is True
    finally:
        os.environ.clear()
        os.environ.update(saved)


def test_backpressure_guard_blocks_on_downloads_or_arr_commands() -> None:
    cfg = Config(max_active_downloads=10, max_active_arr_commands=3)
    assert check_backpressure(cfg, adapters=[_StubAdapter("sonarr", 1)], sab=_StubSab(3), qbit=_StubQbit(2)).ok

    dl_full = check_backpressure(cfg, adapters=[_StubAdapter("sonarr", 0)], sab=_StubSab(7), qbit=_StubQbit(4))
    assert not dl_full.ok

    cmd_full = check_backpressure(cfg, adapters=[_StubAdapter("sonarr", 2), _StubAdapter("radarr", 1)], sab=_StubSab(0))
    assert not cmd_full.ok


def test_indexer_guard_blocks_when_zero_healthy_or_unreachable() -> None:
    cfg = Config(require_healthy_indexer=True)
    ok = check_indexers(cfg, _StubProwlarr({"enabled_count": 3, "healthy_count": 1, "failing_names": ["Tabula Rasa"], "healthy_usenet": 1, "healthy_torrent": 0}))
    assert ok.ok
    assert "Tabula Rasa" in ok.detail

    none_healthy = check_indexers(cfg, _StubProwlarr({"enabled_count": 2, "healthy_count": 0, "failing_names": ["NZBgeek", "Tabula Rasa"]}))
    assert not none_healthy.ok

    unreachable = check_indexers(cfg, _StubProwlarr(err=True))
    assert not unreachable.ok
