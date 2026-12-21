"""Lightweight read-only HTTP observability server (/, /health, /status, /plan, /history, /metrics)."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import threading
from typing import Any

from tendd import __version__
from tendd.app.runtime import build_ledger
from tendd.domain.config import Config
from tendd.engine.heartbeat import evaluate_health, read_heartbeat
from tendd.engine.views import render_dashboard, render_prometheus_metrics

log = logging.getLogger("tendd.server")


class _TenddHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_handler(cfg: Config) -> type[BaseHTTPRequestHandler]:
    # Initialize SQLite schema/migrations once rather than on every HTTP GET.
    with build_ledger(cfg):
        pass

    request_timeout = max(5.0, float(cfg.http_timeout_seconds))

    class Handler(BaseHTTPRequestHandler):
        timeout = request_timeout

        def log_message(self, fmt: str, *args: Any) -> None:
            log.debug("http %s - " + fmt, self.address_string(), *args)

        def _send(self, code: int, body: bytes, content_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, code: int, payload: Any) -> None:
            self._send(code, json.dumps(payload, indent=2).encode("utf-8"), "application/json")

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/health":
                health = evaluate_health(cfg)
                self._send_json(
                    200 if health.ok else 503,
                    {
                        "ok": health.ok,
                        "reason": health.reason,
                        "version": __version__,
                        "apply": cfg.apply,
                        "heartbeat": health.heartbeat,
                        "heartbeat_age_s": health.age_seconds,
                    },
                )
                return

            if path not in ("/", "/status", "/plan", "/history", "/metrics"):
                self._send_json(404, {"error": "not found"})
                return

            with build_ledger(cfg, initialize=False, read_only=True) as ledger:
                if path == "/history":
                    self._send_json(200, {"audit": ledger.recent_audit(100)})
                    return

                report = ledger.load_json("last_report") or {}
                if path == "/plan":
                    self._send_json(
                        200,
                        {
                            "apply": cfg.apply,
                            "guards_ok": report.get("guards_ok"),
                            "skipped_reason": report.get("skipped_reason"),
                            "planned_searches": report.get("planned_searches", []),
                            "triage_actions": report.get("triage_actions", []),
                        },
                    )
                    return

                hb = read_heartbeat(cfg.state_dir)
                stats = ledger.summary_stats()
                if path == "/":
                    page = render_dashboard(cfg, report, stats, hb).encode("utf-8")
                    self._send(200, page, "text/html; charset=utf-8")
                elif path == "/status":
                    self._send_json(
                        200,
                        {
                            "version": __version__,
                            "apply": cfg.apply,
                            "interval_seconds": cfg.interval_seconds,
                            "budgets": {
                                "max_searches_per_cycle": cfg.max_searches_per_cycle,
                                "max_searches_per_day": cfg.max_searches_per_day,
                                "max_daily_show_searches_per_day": cfg.max_daily_show_searches_per_day,
                                "min_radarr_searches_per_cycle": cfg.min_radarr_searches_per_cycle,
                                "max_upgrade_searches_per_day": cfg.max_upgrade_searches_per_day,
                                "max_triage_actions_per_cycle": cfg.max_triage_actions_per_cycle,
                            },
                            "heartbeat": hb,
                            "ledger": stats,
                            "last_report": report,
                        },
                    )
                elif path == "/metrics":
                    self._send(
                        200,
                        render_prometheus_metrics(cfg, report, stats, hb).encode("utf-8"),
                        "text/plain; version=0.0.4; charset=utf-8",
                    )
                else:
                    self._send_json(404, {"error": "not found"})

    return Handler


def start_http_server(cfg: Config) -> ThreadingHTTPServer:
    srv = _TenddHTTPServer((cfg.http_host, cfg.http_port), make_handler(cfg))
    t = threading.Thread(target=srv.serve_forever, name="tendd-http", daemon=True)
    t.start()
    log.info("HTTP status server listening on http://%s:%d", cfg.http_host, cfg.http_port)
    return srv
