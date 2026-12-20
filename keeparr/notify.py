"""Cooldown-guarded webhook/ntfy notifier."""

from __future__ import annotations

import logging
import sqlite3
import time

import requests

from keeparr.config import Config
from keeparr.ledger import Ledger
from keeparr.models import scrub_secrets

log = logging.getLogger("keeparr.notify")


def send_alert(
    cfg: Config,
    ledger: Ledger,
    *,
    alert_key: str,
    title: str,
    body: str,
    priority: str = "default",
    now: float | None = None,
) -> bool:
    """Send an ntfy/webhook alert if configured and outside cooldown. Never raises."""
    if not cfg.notify_webhook_url:
        return False
    now = time.time() if now is None else now
    if not ledger.can_notify(alert_key, cfg.notify_cooldown_seconds, now=now):
        return False
    try:
        resp = requests.post(
            cfg.notify_webhook_url,
            data=body.encode("utf-8"),
            headers={
                "Title": title,
                "Priority": priority,
                "Tags": "tv,robot",
            },
            timeout=10.0,
        )
        resp.raise_for_status()
        ledger.mark_notified(alert_key, now=now)
        ledger.record_audit("notify", "keeparr", alert_key, "alert_sent", False, title, now=now)
        return True
    except (requests.RequestException, OSError, sqlite3.Error) as exc:
        log.warning("notify failed for %s: %s", alert_key, scrub_secrets(str(exc)))
        return False
