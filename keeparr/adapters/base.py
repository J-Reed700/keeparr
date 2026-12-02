"""ArrAdapter protocol, shared *arr HTTP helpers, and minimal HTTP transport."""

from __future__ import annotations

import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Protocol

import requests

from keeparr.models import ManualImportCandidate, QueueRelease, WorkUnit

_SECRET_QUERY_RE = re.compile(r"(apikey|api_key|token)=[^&\s'\"]+", re.IGNORECASE)


class ArrClientError(RuntimeError):
    """Raised on upstream HTTP or transport failure."""


def _scrub_secrets(text: str) -> str:
    return _SECRET_QUERY_RE.sub(r"\1=REDACTED", text)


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
    """True when `candidate_path` equals or resides strictly inside `folder`."""
    if not candidate_path or not folder:
        return False
    norm_c = os.path.normpath(candidate_path)
    norm_f = os.path.normpath(folder)
    return norm_c == norm_f or norm_c.startswith(norm_f + os.sep)


class HttpClient:
    """Thin requests.Session wrapper with base URL, timeout, and secret-scrubbed errors."""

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

    def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{self.base_url}{path}"
        try:
            resp = self.session.get(url, params=params, timeout=self.timeout)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            raise ArrClientError(f"GET {url}: {_scrub_secrets(str(exc))}") from exc

    def post_json(self, path: str, payload: dict[str, Any]) -> Any:
        url = f"{self.base_url}{path}"
        try:
            resp = self.session.post(url, json=payload, timeout=self.timeout)
            resp.raise_for_status()
            return resp.json() if resp.content else {}
        except Exception as exc:
            raise ArrClientError(f"POST {url}: {_scrub_secrets(str(exc))}") from exc

    def delete(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        json_body: dict[str, Any] | None = None,
    ) -> None:
        url = f"{self.base_url}{path}"
        try:
            resp = self.session.delete(url, params=params, json=json_body, timeout=self.timeout)
            resp.raise_for_status()
        except Exception as exc:
            raise ArrClientError(f"DELETE {url}: {_scrub_secrets(str(exc))}") from exc


def fetch_tag_map(http: HttpClient, path: str = "/api/v3/tag") -> dict[int, str]:
    """Fetch an *arr tag id -> lowercase label map (best-effort)."""
    try:
        tags = http.get_json(path)
        return {int(t["id"]): str(t.get("label") or "").lower() for t in tags if "id" in t}
    except ArrClientError:
        return {}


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


class ArrAdapter(Protocol):
    """Vendor-agnostic interface for any *arr application (Sonarr, Radarr, etc.)."""

    name: str

    def list_missing_units(self) -> list[WorkUnit]:
        """Return searchable missing WorkUnits."""
        ...

    def list_cutoff_upgrade_units(self) -> list[WorkUnit]:
        """Return searchable cutoff-unmet quality upgrade WorkUnits."""
        ...

    def list_queue(self) -> list[QueueRelease]:
        """Return queue releases grouped by downloadId."""
        ...

    def list_active_commands(self) -> int:
        """Return count of currently queued/started search/import commands."""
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

    def health(self) -> list[dict[str, Any]]:
        """Return upstream health warnings."""
        ...
