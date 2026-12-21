"""ArrAdapter & oracle protocols, shared *arr HTTP helpers, and minimal HTTP transport."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import logging
import os
from typing import Any, Protocol, Self

import requests

from tendd.domain.config import Config
from tendd.domain.models import ManualImportCandidate, QueueRelease, TorrentHealth, WorkUnit, scrub_secrets

log = logging.getLogger("tendd.adapters")


class ArrClientError(RuntimeError):
    """Raised on upstream HTTP or transport failure."""


def parse_iso_epoch(raw: str | None) -> float:
    if not raw:
        return 0.0
    try:
        s = raw.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return datetime.fromisoformat(s).astimezone(timezone.utc).timestamp()
    except ValueError:
        return 0.0


def path_inside(candidate_path: str, folder: str) -> bool:
    """True when `candidate_path` equals or resides strictly inside `folder`.

    Deliberately conservative: the filesystem root never counts as a containing folder
    (``path_inside("/a", "/")`` is False), so a release reporting ``outputPath="/"`` cannot
    make every library file look like it lives inside its download folder.
    """
    if not candidate_path or not folder:
        return False
    norm_c = os.path.normpath(candidate_path)
    norm_f = os.path.normpath(folder)
    return norm_c == norm_f or norm_c.startswith(norm_f + os.sep)


class HttpClient:
    """Thin requests.Session wrapper with base URL, timeout, cleanup, and secret-scrubbed errors."""

    def __init__(
        self,
        base_url: str,
        headers: dict[str, str] | None = None,
        timeout: float = 20.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        if headers:
            self.session.headers.update(headers)

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        expect_json: bool = True,
        allow_empty_body: bool = False,
    ) -> Any:
        """Issue one request; every failure (transport, HTTP status, decoding) is an ArrClientError.

        With `expect_json`, an empty response body is a decode failure unless the caller
        explicitly opts in via `allow_empty_body` (in which case `{}` is returned).
        """
        url = f"{self.base_url}{path}"
        try:
            resp = self.session.request(
                method,
                url,
                params=params,
                json=json_body,
                timeout=self.timeout,
            )
            resp.raise_for_status()
            if not expect_json:
                return None
            if allow_empty_body and not resp.content:
                return {}
            return resp.json()
        except Exception as exc:  # noqa: BLE001 - callers rely on ArrClientError for *every* failure
            raise ArrClientError(f"{method} {url}: {scrub_secrets(str(exc))}") from exc

    def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        # An empty 200 body is never a valid listing (e.g. /api/v3/series): treating it as
        # "no items" would let catalog sync prune every tracked unit.
        return self._request("GET", path, params=params, expect_json=True)

    def post_json(self, path: str, payload: dict[str, Any]) -> Any:
        # POST /api/v3/command historically tolerated an empty acknowledgement body.
        return self._request("POST", path, json_body=payload, expect_json=True, allow_empty_body=True)

    def delete(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        json_body: dict[str, Any] | None = None,
    ) -> None:
        self._request("DELETE", path, params=params, json_body=json_body, expect_json=False)


def fetch_tag_map(http: HttpClient, path: str = "/api/v3/tag") -> dict[int, str]:
    """Fetch an *arr tag id -> lowercase label map (best-effort)."""
    try:
        tags = http.get_json(path)
        return {int(t["id"]): str(t.get("label") or "").lower() for t in tags if "id" in t}
    except ArrClientError as exc:
        log.warning("failed to fetch tags from %s: %s", path, exc)
        return {}


def count_active_commands(http: HttpClient, command_names: frozenset[str]) -> int:
    """Count currently queued/started *arr commands matching `command_names`."""
    cmds = http.get_json("/api/v3/command")
    return sum(
        1
        for c in cmds
        if c.get("name") in command_names and c.get("status") in ("queued", "started")
    )


def fetch_grouped_queue(
    http: HttpClient,
    *,
    service: str,
    target_id_field: str,
    include_unknown_param: str,
    page_size: int = 200,
) -> list[QueueRelease]:
    """Paginate an *arr v3 /queue endpoint and group rows by downloadId."""
    records: list[dict[str, Any]] = []
    page = 1
    while True:
        data = http.get_json(
            "/api/v3/queue",
            params={"page": page, "pageSize": page_size, include_unknown_param: "true"},
        )
        batch = data.get("records") or []
        records.extend(batch)
        total = int(data.get("totalRecords") or 0)
        if len(records) >= total or not batch:
            break
        page += 1

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        did = str(rec.get("downloadId") or f"qid:{rec.get('id')}")
        grouped[did].append(rec)

    releases: list[QueueRelease] = []
    for did, rows in grouped.items():
        first = rows[0]
        msgs: list[str] = []
        seen: set[str] = set()
        for row in rows:
            for sm in row.get("statusMessages") or []:
                for m in sm.get("messages") or []:
                    if m and m not in seen:
                        seen.add(m)
                        msgs.append(m)
        releases.append(
            QueueRelease(
                service=service,
                download_id=did,
                queue_ids=tuple(int(r["id"]) for r in rows if "id" in r),
                title=str(first.get("title") or did),
                protocol=str(first.get("protocol") or "").lower(),
                status=str(first.get("status") or "").lower(),
                tracked_status=str(first.get("trackedDownloadStatus") or "").lower(),
                tracked_state=str(first.get("trackedDownloadState") or ""),
                output_path=str(first.get("outputPath") or ""),
                target_id=int(first.get(target_id_field) or 0),
                messages=tuple(msgs),
                size_bytes=int(first.get("size") or 0),
                size_left_bytes=int(first.get("sizeleft") or 0),
                added_epoch=parse_iso_epoch(first.get("added")),
                episode_count=len(rows),
            )
        )
    return releases


def inspect_arr_manual_import(
    http: HttpClient,
    release: QueueRelease,
    *,
    id_param: str,
    entity_key: str,
    require_episodes: bool = False,
) -> list[ManualImportCandidate]:
    """Inspect an *arr /manualimport endpoint with strict safety invariants.

    CRITICAL INVARIANT: *arr falls back to listing existing library files when `folder`
    does not exist or does not match. We therefore:
    1. Require non-empty `release.output_path` and `release.target_id > 0`.
    2. Require EVERY returned file's `path` to stay strictly inside `release.output_path`.
    3. Require EVERY file to match `release.target_id`, have zero rejections, and (when
       `require_episodes=True`) map to at least one episode.
    If ANY file in the folder fails validation, return [] (fall back to human review).
    """
    if not release.output_path or release.target_id <= 0:
        return []
    params = {
        "folder": release.output_path,
        "downloadId": release.download_id,
        id_param: release.target_id,
        "filterExistingFiles": "true",
    }
    try:
        items = http.get_json("/api/v3/manualimport", params=params)
    except ArrClientError as exc:
        log.warning("manualimport inspection failed for %s (%s): %s", release.service, release.download_id, exc)
        return []

    if not isinstance(items, list) or not items:
        return []

    in_folder = [it for it in items if path_inside(str(it.get("path") or ""), release.output_path)]
    if not in_folder:
        return []

    candidates: list[ManualImportCandidate] = []
    for it in in_folder:
        entity = it.get(entity_key) or {}
        episodes = it.get("episodes") or []
        if it.get("rejections") or int(entity.get("id") or 0) != release.target_id:
            return []
        if require_episodes and not episodes:
            return []
        season_num = (
            int(it["seasonNumber"]) if (require_episodes and it.get("seasonNumber") is not None) else None
        )
        ep_ids = tuple(int(e["id"]) for e in episodes if "id" in e) if require_episodes else ()
        candidates.append(
            ManualImportCandidate(
                path=str(it["path"]),
                target_id=release.target_id,
                season_number=season_num,
                episode_ids=ep_ids,
                quality=dict(it.get("quality") or {}),
                languages=list(it.get("languages") or []),
                release_group=it.get("releaseGroup"),
                download_id=release.download_id,
                indexer_flags=int(it.get("indexerFlags") or 0),
                release_type=it.get("releaseType") if require_episodes else None,
            )
        )
    return candidates


def bulk_remove_queue_release(
    http: HttpClient,
    release: QueueRelease,
    *,
    remove_from_client: bool,
    blocklist: bool,
    skip_redownload: bool = True,
) -> None:
    """Atomically remove all queue rows for one release via *arr v3 /queue/bulk."""
    if not release.queue_ids:
        return
    params = {
        "removeFromClient": str(remove_from_client).lower(),
        "blocklist": str(blocklist).lower(),
        "skipRedownload": str(skip_redownload).lower(),
    }
    http.delete("/api/v3/queue/bulk", params=params, json_body={"ids": list(release.queue_ids)})


class BaseArrAdapter:
    """Shared concrete plumbing for *arr v3+ adapters."""

    name: str = ""
    active_command_names: frozenset[str] = frozenset()
    queue_target_id_field: str = ""
    queue_include_unknown_param: str = ""
    manual_import_id_param: str = ""
    manual_import_entity_key: str = ""
    manual_import_require_episodes: bool = False
    cfg: Config
    http: HttpClient

    def __init__(
        self,
        cfg: Config,
        *,
        base_url: str,
        api_key: str,
        http: HttpClient | None = None,
    ) -> None:
        self.cfg = cfg
        self.http = http or HttpClient(
            base_url,
            headers={"X-Api-Key": api_key},
            timeout=cfg.http_timeout_seconds,
        )
        self._tag_map_cache: dict[int, str] | None = None

    def close(self) -> None:
        close_fn = getattr(self.http, "close", None)
        if callable(close_fn):
            close_fn()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _get_tag_map(self) -> dict[int, str]:
        """Return cached tag id -> lowercase label map for this adapter instance."""
        if self._tag_map_cache is None:
            self._tag_map_cache = fetch_tag_map(self.http)
        return self._tag_map_cache

    @staticmethod
    def _item_tags(item: dict[str, Any], tag_map: dict[int, str]) -> set[str]:
        return {tag_map[tid] for tid in (item.get("tags") or []) if tid in tag_map}

    def _fetch_cutoff_records(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Fetch bounded cutoff-unmet records (best-effort)."""
        try:
            data = self.http.get_json("/api/v3/wanted/cutoff", params=params)
        except ArrClientError as exc:
            log.warning("%s cutoff upgrade lookup failed: %s", self.name, exc)
            return []
        records = data.get("records") if isinstance(data, dict) else None
        return records if isinstance(records, list) else []

    def list_queue(self) -> list[QueueRelease]:
        return fetch_grouped_queue(
            self.http,
            service=self.name,
            target_id_field=self.queue_target_id_field,
            include_unknown_param=self.queue_include_unknown_param,
        )

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        return inspect_arr_manual_import(
            self.http,
            release,
            id_param=self.manual_import_id_param,
            entity_key=self.manual_import_entity_key,
            require_episodes=self.manual_import_require_episodes,
        )

    def _manual_import_file_payload(self, candidate: ManualImportCandidate) -> dict[str, Any]:
        return {
            "path": candidate.path,
            self.manual_import_id_param: candidate.target_id,
            "quality": candidate.quality,
            "languages": candidate.languages,
            "releaseGroup": candidate.release_group or "",
            "downloadId": candidate.download_id,
            "indexerFlags": candidate.indexer_flags,
        }

    def execute_manual_import(self, files: tuple[ManualImportCandidate, ...]) -> dict[str, Any]:
        payload_files = [self._manual_import_file_payload(f) for f in files]
        return self.http.post_json(
            "/api/v3/command",
            {"name": "ManualImport", "files": payload_files, "importMode": "auto"},
        )

    def list_active_commands(self) -> int:
        return count_active_commands(self.http, self.active_command_names)

    def remove_queue_release(
        self,
        release: QueueRelease,
        *,
        remove_from_client: bool,
        blocklist: bool,
        skip_redownload: bool = True,
    ) -> None:
        bulk_remove_queue_release(
            self.http,
            release,
            remove_from_client=remove_from_client,
            blocklist=blocklist,
            skip_redownload=skip_redownload,
        )


class CommandCountOracle(Protocol):
    """Minimal read-only interface for counting active *arr commands."""

    name: str

    def list_active_commands(self) -> int:
        """Return count of currently queued/started search/import commands."""
        ...


class IndexerOracle(Protocol):
    """Read-only indexer health oracle interface (e.g. Prowlarr)."""

    def indexer_summary(self) -> dict[str, Any]:
        ...


class DownloadQueueOracle(Protocol):
    """Read-only Usenet download queue depth oracle (e.g. SABnzbd)."""

    def active_count(self) -> int:
        ...


class TorrentCountOracle(Protocol):
    """Read-only active torrent download count oracle (e.g. qBittorrent)."""

    def active_downloading_count(self) -> int:
        ...


class TorrentOracle(TorrentCountOracle, Protocol):
    """Read-only torrent health and file-list inspection oracle."""

    def inspect_torrents(self, include_files: bool = True) -> dict[str, TorrentHealth]:
        ...


class WatchOracle(Protocol):
    """Read-only active watch-history oracle (e.g. Jellyfin)."""

    def active_watched_titles(self) -> set[str]:
        ...


class ArrAdapter(CommandCountOracle, Protocol):
    """Vendor-agnostic interface for any *arr application (Sonarr, Radarr, etc.)."""

    def list_missing_units(self) -> list[WorkUnit]:
        """Return searchable missing WorkUnits."""
        ...

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        """Return searchable cutoff-unmet quality upgrade WorkUnits."""
        ...

    def list_queue(self) -> list[QueueRelease]:
        """Return queue releases grouped by downloadId."""
        ...

    def inspect_manual_import(self, release: QueueRelease) -> list[ManualImportCandidate]:
        """Return verified zero-rejection ManualImportCandidate files strictly inside release.output_path."""
        ...

    def trigger_search(self, unit: WorkUnit) -> dict[str, Any]:
        """Trigger a search command for `unit`."""
        ...

    def execute_manual_import(self, files: tuple[ManualImportCandidate, ...]) -> dict[str, Any]:
        """Trigger ManualImport command for verified candidates."""
        ...

    def remove_queue_release(
        self,
        release: QueueRelease,
        *,
        remove_from_client: bool,
        blocklist: bool,
        skip_redownload: bool = True,
    ) -> None:
        """Remove all queue rows for `release` with the given blocklist/client flags."""
        ...
