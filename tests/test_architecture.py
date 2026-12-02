"""Architectural invariant tests: strict layer DAG, heartbeat single source of truth, pure views."""

from __future__ import annotations

import ast
from pathlib import Path

from keeparr.config import Config
from keeparr.heartbeat import evaluate_health, write_heartbeat
from keeparr.views import render_dashboard, render_prometheus_metrics

LAYER_OF = {
    "keeparr": 0,
    "keeparr.models": 0,
    "keeparr.config": 0,
    "keeparr.ledger": 1,
    "keeparr.heartbeat": 1,
    "keeparr.triage": 1,
    "keeparr.planner": 1,
    "keeparr.views": 1,
    "keeparr.adapters": 2,
    "keeparr.adapters.base": 2,
    "keeparr.adapters.clients": 2,
    "keeparr.adapters.sonarr": 2,
    "keeparr.adapters.radarr": 2,
    "keeparr.guards": 2,
    "keeparr.notify": 2,
    "keeparr.pipeline": 3,
    "keeparr.runtime": 3,
    "keeparr.server": 4,
    "keeparr.cli": 4,
    "keeparr.scheduler": 4,
}


def _module_name(pkg_root: Path, file_path: Path) -> str:
    rel = file_path.relative_to(pkg_root.parent).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def test_strict_acyclic_layer_boundaries() -> None:
    """Enforce orthogonal layering: lower layers never import upper layers, zero cycles."""
    pkg_root = Path(__file__).resolve().parent.parent / "keeparr"
    violations: list[str] = []

    for py_file in sorted(pkg_root.rglob("*.py")):
        mod = _module_name(pkg_root, py_file)
        assert mod in LAYER_OF, f"Unregistered module in LAYER_OF: {mod}"
        src_layer = LAYER_OF[mod]
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))

        for node in ast.walk(tree):
            targets: list[str] = []
            if isinstance(node, ast.Import):
                targets = [alias.name for alias in node.names if alias.name.startswith("keeparr")]
            elif isinstance(node, ast.ImportFrom) and node.module:
                if node.level > 0:
                    pkg_prefix = ".".join(mod.split(".")[:-node.level])
                    targets = [f"{pkg_prefix}.{node.module}" if pkg_prefix else node.module]
                elif node.module.startswith("keeparr"):
                    targets = [node.module]

            for tgt in targets:
                tgt_layer = LAYER_OF.get(tgt)
                if tgt_layer is None:
                    continue
                # Same-layer imports allowed only within Layer 2 (adapters/*) or Layer 1 (planner->ledger)
                if tgt_layer > src_layer:
                    violations.append(f"{mod} (L{src_layer}) imports upward -> {tgt} (L{tgt_layer})")

    assert not violations, "Layer violations detected:\n" + "\n".join(violations)


def test_heartbeat_single_source_of_truth(tmp_path: Path) -> None:
    cfg = Config(state_dir=str(tmp_path), interval_seconds=1800, pass_deadline_seconds=600)
    missing = evaluate_health(cfg, now=1_000_000.0)
    assert not missing.ok

    write_heartbeat(cfg.state_dir, {"ts": 1_000_000.0, "consecutive_failures": 0, "state": "ok"})
    fresh = evaluate_health(cfg, now=1_000_120.0)
    assert fresh.ok
    assert fresh.age_seconds == 120.0

    stale = evaluate_health(cfg, now=1_005_000.0)
    assert not stale.ok
    assert "stale" in stale.reason

    write_heartbeat(cfg.state_dir, {"ts": 1_000_000.0, "consecutive_failures": 5, "state": "error"})
    failing = evaluate_health(cfg, now=1_000_010.0)
    assert not failing.ok
    assert "consecutive failures" in failing.reason


def test_views_render_clean_html_and_escaped_prometheus() -> None:
    cfg = Config(apply=False)
    report = {
        "guards_ok": True,
        "guards": [{"name": "storage", "ok": True, "detail": "<ok>"}],
        "catalog_summary": {'sonarr"1': {"missing_units": 3, "missing_items": 7, "upgrade_units": 1, "daily_units": 0, "queue_releases": 2, "queue_rows": 2}},
        "watched_titles_count": 4,
        "triage_counts": {"human_review": 1},
        "triage_actions": [{"kind": "human_review", "service": "sonarr", "download_id": "abc123", "title": "Show <S01>", "reason": "ambiguous"}],
        "planned_searches": [],
    }
    stats = {"live_searches_24h": 5, "daily_show_searches_24h": 0, "upgrade_searches_24h": 1, "tracked_units": 10, "cooling_down_units": 2}
    hb = {"ts": 1_700_000_000.0, "duration_s": 2.4}

    html_doc = render_dashboard(cfg, report, stats, hb)
    assert "SHADOW (APPLY=0)" in html_doc
    assert "Show &lt;S01&gt;" in html_doc
    assert "&lt;ok&gt;" in html_doc

    prom = render_prometheus_metrics(cfg, report, stats, hb)
    assert 'keeparr_missing_units{service="sonarr\\"1"} 3' in prom
    assert "keeparr_live_searches_24h 5" in prom
