"""Pure presentation renderers for the zero-JS HTML dashboard and Prometheus metrics."""

from __future__ import annotations

from datetime import datetime
import html
import math
from typing import Any

from keeparr import __version__
from keeparr.config import Config
from keeparr.models import TriageKind


def _prom_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def human_review_items(report: dict[str, Any]) -> list[dict[str, Any]]:
    """Return all serialized triage actions requiring operator human review."""
    return [
        t for t in (report.get("triage_actions") or [])
        if t.get("kind") == TriageKind.HUMAN_REVIEW.value
    ]


def _finite_float_or_none(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return val if math.isfinite(val) else None


def _format_hb_timestamp(raw_ts: Any) -> str:
    if raw_ts is None:
        return "never"
    val = _finite_float_or_none(raw_ts)
    if val is None or val < 0:
        return "invalid"
    if val == 0:
        return "never"
    try:
        return datetime.fromtimestamp(val).strftime("%Y-%m-%d %H:%M:%S")
    except (OSError, OverflowError, ValueError):
        return "invalid"


def _prom_ts(raw_ts: Any) -> float | int:
    val = _finite_float_or_none(raw_ts)
    return 0 if val is None else val


def render_dashboard(
    cfg: Config,
    report: dict[str, Any],
    stats: dict[str, Any],
    hb: dict[str, Any],
) -> str:
    """Render the self-contained zero-JS dark status dashboard."""
    mode_badge = (
        '<span class="badge ok">LIVE (APPLY=1)</span>'
        if cfg.apply
        else '<span class="badge warn">SHADOW (APPLY=0)</span>'
    )
    ts_str = _format_hb_timestamp(hb.get("ts"))

    guards_html = (
        "".join(
            f'<tr><td>{html.escape(str(g.get("name")))}</td>'
            f'<td><span class="badge {"ok" if g.get("ok") else "err"}">{"OK" if g.get("ok") else "FAIL"}</span></td>'
            f'<td>{html.escape(str(g.get("detail")))}</td></tr>'
            for g in (report.get("guards") or [])
        )
        or '<tr><td colspan="3" class="muted">No pass recorded yet.</td></tr>'
    )
    cat_html = (
        "".join(
            f'<tr><td><b>{html.escape(svc)}</b></td>'
            f'<td>{c.get("missing_units", 0)} units ({c.get("missing_items", 0)} items)</td>'
            f'<td>{c.get("upgrade_units", 0)}</td>'
            f'<td>{c.get("daily_units", 0)}</td>'
            f'<td>{c.get("queue_releases", 0)} ({c.get("queue_rows", 0)} rows)</td></tr>'
            for svc, c in (report.get("catalog_summary") or {}).items()
        )
        or '<tr><td colspan="5" class="muted">No services synced yet.</td></tr>'
    )
    review_items = human_review_items(report)
    review_html = (
        "".join(
            f'<tr><td>{html.escape(str(t.get("service")))}</td>'
            f'<td><code>{html.escape(str(t.get("download_id"))[:18])}</code></td>'
            f'<td>{html.escape(str(t.get("title")))}</td>'
            f'<td>{html.escape(str(t.get("reason")))}</td></tr>'
            for t in review_items
        )
        or '<tr><td colspan="4" class="muted">None — queue is spotless.</td></tr>'
    )
    plan_html = (
        "".join(
            f'<tr><td><span class="badge">{html.escape(str(p.get("tier")))}</span></td>'
            f'<td>{"★ " if p.get("watched_boost") else ""}{html.escape(str(p.get("title")))}</td>'
            f'<td>{p.get("score")}</td><td>{html.escape(str(p.get("key")))}</td></tr>'
            for p in (report.get("planned_searches") or [])
        )
        or '<tr><td colspan="4" class="muted">Budget reached or no eligible searches this pass.</td></tr>'
    )

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="60">
<title>keeparr v{html.escape(__version__)}</title>
<style>
body{{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:24px;line-height:1.5}}
.wrap{{max-width:1040px;margin:0 auto}}
h1{{margin:0 0 6px;font-size:24px}} h2{{margin:24px 0 10px;font-size:15px;text-transform:uppercase;letter-spacing:.06em;color:#94a3b8}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:12px;margin:16px 0}}
.card{{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:14px}}
.val{{font-size:22px;font-weight:700;margin-top:4px}} .lbl{{font-size:12px;color:#94a3b8}}
table{{width:100%;border-collapse:collapse;background:#1e293b;border:1px solid #334155;border-radius:10px;overflow:hidden;font-size:13px}}
th,td{{padding:9px 12px;border-bottom:1px solid #334155;text-align:left}} th{{background:#0b1220;color:#94a3b8;font-weight:600}}
.badge{{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:700;background:#334155;color:#e2e8f0}}
.ok{{background:#065f46;color:#a7f3d0}} .warn{{background:#92400e;color:#fde68a}} .err{{background:#991b1b;color:#fecaca}}
.muted{{color:#64748b}} a{{color:#7dd3fc;text-decoration:none}} code{{font-size:12px;color:#cbd5e1}}
</style></head><body><div class="wrap">
<h1>keeparr v{html.escape(__version__)} {mode_badge}</h1>
<div class="muted">Last pass: {html.escape(ts_str)} ({html.escape(str(hb.get("duration_s", "?")))}s) &middot;
<a href="/status">/status</a> &middot; <a href="/plan">/plan</a> &middot; <a href="/history">/history</a> &middot; <a href="/metrics">/metrics</a></div>
<div class="cards">
  <div class="card"><div class="lbl">24h Searches</div><div class="val">{stats.get("live_searches_24h", 0)} / {cfg.max_searches_per_day}</div></div>
  <div class="card"><div class="lbl">Daily Talk Cap</div><div class="val">{stats.get("daily_show_searches_24h", 0)} / {cfg.max_daily_show_searches_per_day}</div></div>
  <div class="card"><div class="lbl">Upgrade Trickle</div><div class="val">{stats.get("upgrade_searches_24h", 0)} / {cfg.max_upgrade_searches_per_day}</div></div>
  <div class="card"><div class="lbl">Watch Boost Active</div><div class="val">{report.get("watched_titles_count", 0)} titles</div></div>
  <div class="card"><div class="lbl">Cooling Down</div><div class="val">{stats.get("cooling_down_units", 0)} / {stats.get("tracked_units", 0)}</div></div>
</div>
<h2>Pre-flight Guards</h2>
<table><thead><tr><th>Guard</th><th>State</th><th>Detail</th></tr></thead><tbody>{guards_html}</tbody></table>
<h2>Catalog</h2>
<table><thead><tr><th>Service</th><th>Missing</th><th>Cutoff Upgrades</th><th>Daily Units</th><th>Queue</th></tr></thead><tbody>{cat_html}</tbody></table>
<h2>Last Planned Searches (★ = Watch Boost)</h2>
<table><thead><tr><th>Tier</th><th>Title</th><th>Score</th><th>Key</th></tr></thead><tbody>{plan_html}</tbody></table>
<h2>Human Review Queue (<code>keeparr dismiss &lt;id&gt;</code>)</h2>
<table><thead><tr><th>Service</th><th>Download ID</th><th>Title</th><th>Reason</th></tr></thead><tbody>{review_html}</tbody></table>
</div></body></html>"""


def render_prometheus_metrics(
    cfg: Config,
    report: dict[str, Any],
    stats: dict[str, Any],
    hb: dict[str, Any],
) -> str:
    """Format current ledger and cycle metrics in Prometheus exposition format."""
    lines = [
        "# HELP keeparr_apply_mode 1 when live mutations are enabled, 0 in shadow mode.",
        "# TYPE keeparr_apply_mode gauge",
        f"keeparr_apply_mode {1 if cfg.apply else 0}",
        "# HELP keeparr_guards_ok 1 when all pre-flight guards passed on last pass.",
        "# TYPE keeparr_guards_ok gauge",
        f"keeparr_guards_ok {1 if report.get('guards_ok') else 0}",
        "# HELP keeparr_live_searches_24h Live searches executed in trailing 24 hours.",
        "# TYPE keeparr_live_searches_24h gauge",
        f"keeparr_live_searches_24h {stats.get('live_searches_24h', 0)}",
        "# HELP keeparr_daily_show_searches_24h Daily/talk-show searches executed in trailing 24 hours.",
        "# TYPE keeparr_daily_show_searches_24h gauge",
        f"keeparr_daily_show_searches_24h {stats.get('daily_show_searches_24h', 0)}",
        "# HELP keeparr_upgrade_searches_24h Cutoff-unmet upgrade searches executed in trailing 24 hours.",
        "# TYPE keeparr_upgrade_searches_24h gauge",
        f"keeparr_upgrade_searches_24h {stats.get('upgrade_searches_24h', 0)}",
        "# HELP keeparr_watched_titles Active Continue Watching / Next Up titles from media server oracle.",
        "# TYPE keeparr_watched_titles gauge",
        f"keeparr_watched_titles {report.get('watched_titles_count', 0)}",
        "# HELP keeparr_tracked_units Missing/upgrade units currently tracked in ledger.",
        "# TYPE keeparr_tracked_units gauge",
        f"keeparr_tracked_units {stats.get('tracked_units', 0)}",
        "# HELP keeparr_cooling_down_units Tracked units currently in backoff cooldown.",
        "# TYPE keeparr_cooling_down_units gauge",
        f"keeparr_cooling_down_units {stats.get('cooling_down_units', 0)}",
        "# HELP keeparr_last_pass_timestamp_seconds Unix epoch of last completed pass.",
        "# TYPE keeparr_last_pass_timestamp_seconds gauge",
        f"keeparr_last_pass_timestamp_seconds {_prom_ts(hb.get('ts'))}",
    ]
    catalog = report.get("catalog_summary") or {}
    if catalog:
        catalog_families: tuple[tuple[str, str, str], ...] = (
            ("keeparr_missing_units", "Missing searchable units per *arr service.", "missing_units"),
            ("keeparr_missing_items", "Missing items (episodes/movies) per *arr service.", "missing_items"),
            ("keeparr_upgrade_units", "Cutoff-unmet upgrade units per *arr service.", "upgrade_units"),
            ("keeparr_queue_releases", "Grouped queue releases per *arr service.", "queue_releases"),
        )
        for metric_name, help_text, field_key in catalog_families:
            lines.append(f"# HELP {metric_name} {help_text}")
            lines.append(f"# TYPE {metric_name} gauge")
            for svc, cat in catalog.items():
                s = _prom_escape(str(svc))
                lines.append(f'{metric_name}{{service="{s}"}} {cat.get(field_key, 0)}')

    triage_counts = report.get("triage_counts") or {}
    if triage_counts:
        lines.append("# HELP keeparr_triage_releases Queue releases grouped by triage verdict.")
        lines.append("# TYPE keeparr_triage_releases gauge")
        for kind, count in triage_counts.items():
            k = _prom_escape(str(kind))
            lines.append(f'keeparr_triage_releases{{kind="{k}"}} {count}')
    return "\n".join(lines) + "\n"
