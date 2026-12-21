"""Read-only oracle clients for Prowlarr, SABnzbd, qBittorrent, and Jellyfin."""

from __future__ import annotations

import logging
from typing import Any, Self

import requests

from tendd.domain.config import Config
from tendd.domain.models import TorrentHealth, normalize_title, scrub_secrets

from .base import ArrClientError, HttpClient

log = logging.getLogger("tendd.adapters.clients")


class _HttpOracleClient:
    """Shared lifecycle management for HttpClient-backed read-only oracle clients."""

    http: HttpClient

    def close(self) -> None:
        self.http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


class ProwlarrClient(_HttpOracleClient):
    """Read-only Prowlarr indexer health oracle."""

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        self.http = http or HttpClient(
            cfg.prowlarr_url,
            headers={"X-Api-Key": cfg.prowlarr_api_key},
            timeout=cfg.http_timeout_seconds,
        )

    def indexer_summary(self) -> dict[str, Any]:
        indexers = self.http.get_json("/api/v1/indexer")
        statuses = self.http.get_json("/api/v1/indexerstatus")
        failing_ids = {int(s["indexerId"]) for s in statuses if "indexerId" in s}

        enabled = [ix for ix in indexers if ix.get("enable")]
        healthy = [ix for ix in enabled if int(ix["id"]) not in failing_ids]
        failing = [ix for ix in enabled if int(ix["id"]) in failing_ids]
        return {
            "enabled_count": len(enabled),
            "healthy_count": len(healthy),
            "healthy_names": [str(ix.get("name") or f"indexer-{ix['id']}") for ix in healthy],
            "failing_names": [str(ix.get("name") or f"indexer-{ix['id']}") for ix in failing],
            "healthy_usenet": sum(1 for ix in healthy if (ix.get("protocol") or "").lower() == "usenet"),
            "healthy_torrent": sum(1 for ix in healthy if (ix.get("protocol") or "").lower() == "torrent"),
        }


class SabnzbdClient(_HttpOracleClient):
    """Read-only SABnzbd active queue oracle."""

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        self.api_key = cfg.sabnzbd_api_key
        self.http = http or HttpClient(cfg.sabnzbd_url, timeout=cfg.http_timeout_seconds)

    def active_count(self) -> int:
        data = self.http.get_json(
            "/api",
            params={"mode": "queue", "output": "json", "apikey": self.api_key},
        )
        queue = data.get("queue") or {}
        slots = queue.get("slots") or []
        return sum(1 for s in slots if str(s.get("status") or "").lower() != "paused")


class QbitClient:
    """Read-only qBittorrent active download, stalled-state, and file-list oracle."""

    def __init__(self, cfg: Config, session: requests.Session | None = None) -> None:
        self.base_url = cfg.qbit_url.rstrip("/")
        self.user = cfg.qbit_user
        self.password = cfg.qbit_pass
        self.timeout = cfg.http_timeout_seconds
        self.session = session or requests.Session()
        self._logged_in = False

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _login(self) -> None:
        if not self.user:
            return
        resp = self.session.post(
            f"{self.base_url}/api/v2/auth/login",
            data={"username": self.user, "password": self.password},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        body = (getattr(resp, "text", "") or "").strip().lower()
        if body and body != "ok.":
            raise ArrClientError("qBittorrent authentication rejected")
        self._logged_in = True

    def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        extra_secrets = (self.password,) if self.password else ()
        try:
            if not self._logged_in and self.user:
                self._login()
            resp = self.session.get(f"{self.base_url}{path}", params=params, timeout=self.timeout)
            if resp.status_code == 403 and self.user:
                self._login()
                resp = self.session.get(f"{self.base_url}{path}", params=params, timeout=self.timeout)
            resp.raise_for_status()
            return resp.json()
        except ArrClientError:
            raise
        except Exception as exc:  # noqa: BLE001 - callers rely on ArrClientError for *every* failure
            safe_msg = scrub_secrets(str(exc), extra_secrets)
            raise ArrClientError(f"qBittorrent query {path} failed: {safe_msg}") from exc

    def active_downloading_count(self) -> int:
        items = self._get("/api/v2/torrents/info", params={"filter": "downloading"})
        return len(items) if isinstance(items, list) else 0

    def inspect_torrents(self, include_files: bool = True) -> dict[str, TorrentHealth]:
        """Return health snapshots keyed by lowercase infohash for active/incomplete torrents."""
        items = self._get("/api/v2/torrents/info", params={"filter": "all"})
        if not isinstance(items, list):
            return {}
        out: dict[str, TorrentHealth] = {}
        for t in items:
            ih = str(t.get("hash") or "").lower()
            if not ih:
                continue
            state = str(t.get("state") or "")
            progress = float(t.get("progress") or 0.0)
            file_names: tuple[str, ...] = ()
            # Fetch file list only for non-finished or downloading/stalled torrents (keeps API light)
            if include_files and (progress < 1.0 or state in ("stalledDL", "metaDL", "downloading", "checkingDL")):
                try:
                    files = self._get("/api/v2/torrents/files", params={"hash": ih})
                    if isinstance(files, list):
                        file_names = tuple(str(f.get("name") or "") for f in files if f.get("name"))
                except ArrClientError as exc:
                    log.debug("qbit file list skipped for %s: %s", ih[:12], exc)
                    file_names = ()
            out[ih] = TorrentHealth(
                infohash=ih,
                state=state,
                dlspeed=int(t.get("dlspeed") or 0),
                num_seeds=int(t.get("num_seeds") or 0),
                progress=progress,
                file_names=file_names,
            )
        return out


class JellyfinClient(_HttpOracleClient):
    """Read-only Jellyfin oracle for Continue Watching / Next Up watch-weighted prioritization."""

    def __init__(self, cfg: Config, http: HttpClient | None = None) -> None:
        self.http = http or HttpClient(
            cfg.jellyfin_url,
            headers={"Authorization": f'MediaBrowser Token="{cfg.jellyfin_token}"'},
            timeout=cfg.http_timeout_seconds,
        )

    def active_watched_titles(self) -> set[str]:
        """Return normalized titles currently in Next Up or Resume across all Jellyfin users."""
        users = self.http.get_json("/Users")
        if not isinstance(users, list):
            return set()
        titles: set[str] = set()
        for user in users:
            uid = user.get("Id")
            if not uid:
                continue
            queries: tuple[tuple[str, dict[str, Any]], ...] = (
                ("/Shows/NextUp", {"UserId": uid, "Limit": 25}),
                (f"/Users/{uid}/Items/Resume", {"Limit": 25, "Recursive": "true"}),
            )
            for path, params in queries:
                try:
                    data = self.http.get_json(path, params=params)
                except ArrClientError as exc:
                    log.debug("jellyfin watch query skipped for %s: %s", path, exc)
                    continue
                for item in data.get("Items") or []:
                    raw = item.get("SeriesName") or item.get("Name") or ""
                    norm = normalize_title(str(raw))
                    if norm:
                        titles.add(norm)
        return titles
