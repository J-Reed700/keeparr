"""Cooldown-guarded webhook/ntfy notifier."""

from __future__ import annotations

import logging
import time
from urllib.parse import urlsplit

import requests

from tendd.domain.config import Config
from tendd.domain.models import scrub_secrets
from tendd.engine.ledger import Ledger

log = logging.getLogger("tendd.adapters.notify")


def _webhook_url_secrets(url: str) -> tuple[str, ...]:
    """URL pieces that may carry secrets (ntfy topic path, query, userinfo), longest first.

    Transport errors name host and request path separately ("... with url: /topic"), so
    redacting only the full URL is not enough.
    """
    parts = urlsplit(url)
    candidates = {url, parts.query, parts.username or "", parts.password or ""}
    if len(parts.path) > 1:
        candidates.add(parts.path)
        if parts.query:
            candidates.add(f"{parts.path}?{parts.query}")
    return tuple(sorted((c for c in candidates if c), key=len, reverse=True))


def send_alert(
    cfg: Config,
    ledger: Ledger,
    *,
    alert_key: str,
    title: str,
    body: str,
    priority: str = "default",
    now: float | None = None,
    errors: list[str] | None = None,
) -> bool:
    """Send an ntfy/webhook alert if configured and outside cooldown. Never raises.

    Webhook delivery failures (unreachable endpoint, HTTP error) are only logged: an alerting
    outage must not fail the pass. Any other failure (e.g. a ledger error in the cooldown
    check or post-delivery bookkeeping) is logged and, when `errors` is given, also appended to it.
    """
    if not cfg.notify_webhook_url:
        return False
    now = time.time() if now is None else now
    try:
        if not ledger.can_notify(alert_key, cfg.notify_cooldown_seconds, now=now):
            return False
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
    except requests.RequestException as exc:
        safe_msg = scrub_secrets(str(exc), _webhook_url_secrets(cfg.notify_webhook_url))
        log.warning("notify webhook delivery failed for %s: %s", alert_key, safe_msg)
        return False
    except Exception as exc:  # noqa: BLE001 - alerting is best-effort and must never abort a pass
        safe_msg = scrub_secrets(str(exc), _webhook_url_secrets(cfg.notify_webhook_url))
        log.warning("notify failed for %s: %s", alert_key, safe_msg)
        if errors is not None:
            errors.append(f"alert {alert_key} could not be sent: {safe_msg}")
        return False

    try:
        ledger.mark_notified(alert_key, now=now)
        ledger.record_audit("notify", "tendd", alert_key, "alert_sent", False, title, now=now)
    except Exception as exc:  # noqa: BLE001 - alert was already delivered; surface bookkeeping failure
        safe_msg = scrub_secrets(str(exc), _webhook_url_secrets(cfg.notify_webhook_url))
        log.warning("notify delivered for %s but ledger bookkeeping failed: %s", alert_key, safe_msg)
        if errors is not None:
            errors.append(f"alert {alert_key} delivered but ledger bookkeeping failed: {safe_msg}")
    return True
