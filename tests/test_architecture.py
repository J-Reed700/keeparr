"""Architectural invariant tests: strict layer DAG, allowlisted edges, cycle detection, heartbeat, views, server."""

from __future__ import annotations

import ast
import http.client
import json
from pathlib import Path
import tempfile
import threading
from typing import Any
import unittest
from unittest.mock import patch

from tendd.domain.config import Config
from tendd.engine.heartbeat import evaluate_health, write_heartbeat
from tendd.engine.ledger import Ledger
from tendd.engine.views import _format_hb_timestamp, human_review_items, render_dashboard, render_prometheus_metrics
from tendd.server import _TenddHTTPServer, make_handler

LAYER_OF = {
    "tendd": 0,
    "tendd.domain": 0,
    "tendd.domain.models": 0,
    "tendd.domain.config": 0,
    "tendd.engine": 1,
    "tendd.engine.ledger": 1,
    "tendd.engine.heartbeat": 1,
    "tendd.engine.triage": 1,
    "tendd.engine.planner": 1,
    "tendd.engine.views": 1,
    "tendd.adapters": 2,
    "tendd.adapters.base": 2,
    "tendd.adapters.clients": 2,
    "tendd.adapters.sonarr": 2,
    "tendd.adapters.radarr": 2,
    "tendd.adapters.guards": 2,
    "tendd.adapters.notify": 2,
    "tendd.app": 3,
    "tendd.app.pipeline": 3,
    "tendd.app.runtime": 3,
    "tendd.server": 4,
    "tendd.cli": 4,
    "tendd.scheduler": 4,
}

# Every same-layer dependency must be explicitly justified and acyclic.
ALLOWED_SAME_LAYER_EDGES: frozenset[tuple[str, str]] = frozenset(
    {
        # Layer 2: adapters package re-exports and shared base helpers; guards depend only on base protocols
        ("tendd.adapters", "tendd.adapters.base"),
        ("tendd.adapters", "tendd.adapters.clients"),
        ("tendd.adapters", "tendd.adapters.sonarr"),
        ("tendd.adapters", "tendd.adapters.radarr"),
        ("tendd.adapters.clients", "tendd.adapters.base"),
        ("tendd.adapters.sonarr", "tendd.adapters.base"),
        ("tendd.adapters.radarr", "tendd.adapters.base"),
        ("tendd.adapters.guards", "tendd.adapters.base"),
        # Layer 3: runtime wires adapters + ledger into pipeline
        ("tendd.app.runtime", "tendd.app.pipeline"),
        # Layer 4: scheduler supervises HTTP server
        ("tendd.scheduler", "tendd.server"),
    }
)


def _module_name(pkg_root: Path, file_path: Path) -> str:
    rel = file_path.relative_to(pkg_root.parent).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _extract_tendd_imports(mod: str, is_pkg_init: bool, tree: ast.AST) -> set[str]:
    """Extract all `tendd*` module targets imported by `tree`, including `from . import foo`."""
    pkg = mod if is_pkg_init else mod.rsplit(".", 1)[0]
    targets: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("tendd"):
                    targets.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base_parts = pkg.split(".")
                up = node.level - 1
                anchor = ".".join(base_parts[:-up]) if up > 0 else pkg
                if node.module:
                    full = f"{anchor}.{node.module}" if anchor else node.module
                    targets.add(full)
                    for alias in node.names:
                        sub = f"{full}.{alias.name}"
                        if sub in LAYER_OF:
                            targets.add(sub)
                else:
                    # Handles `from . import foo` and `from .. import bar` where node.module is None
                    for alias in node.names:
                        cand = f"{anchor}.{alias.name}" if anchor else alias.name
                        if cand in LAYER_OF:
                            targets.add(cand)
                        elif anchor in LAYER_OF:
                            targets.add(anchor)
            elif node.module and node.module.startswith("tendd"):
                targets.add(node.module)
                for alias in node.names:
                    sub = f"{node.module}.{alias.name}"
                    if sub in LAYER_OF:
                        targets.add(sub)

    targets.discard(mod)
    return {t for t in targets if t in LAYER_OF}


def _find_cycles(graph: dict[str, set[str]]) -> list[list[str]]:
    """Return any directed cycles found via 3-color DFS."""
    white, gray, black = 0, 1, 2
    color: dict[str, int] = {node: white for node in graph}
    stack: list[str] = []
    cycles: list[list[str]] = []

    def dfs(node: str) -> None:
        color[node] = gray
        stack.append(node)
        for nxt in sorted(graph.get(node, ())):
            state = color.get(nxt, white)
            if state == gray:
                idx = stack.index(nxt)
                cycles.append(stack[idx:] + [nxt])
            elif state == white:
                dfs(nxt)
        stack.pop()
        color[node] = black

    for node in sorted(graph):
        if color[node] == white:
            dfs(node)
    return cycles


class ArchitectureTests(unittest.TestCase):
    def test_strict_acyclic_layer_boundaries(self) -> None:
        """Enforce orthogonal layering, explicit allowlisted same-layer edges, and zero cycles."""
        pkg_root = Path(__file__).resolve().parent.parent / "tendd"
        violations: list[str] = []
        discovered: set[str] = set()
        graph: dict[str, set[str]] = {m: set() for m in LAYER_OF}

        for py_file in sorted(pkg_root.rglob("*.py")):
            mod = _module_name(pkg_root, py_file)
            self.assertIn(mod, LAYER_OF, f"Unregistered module in LAYER_OF: {mod}")
            discovered.add(mod)
            src_layer = LAYER_OF[mod]
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            targets = _extract_tendd_imports(mod, py_file.name == "__init__.py", tree)
            graph[mod].update(targets)

            for tgt in sorted(targets):
                tgt_layer = LAYER_OF[tgt]
                if tgt_layer > src_layer:
                    violations.append(f"{mod} (L{src_layer}) imports upward -> {tgt} (L{tgt_layer})")
                elif tgt_layer == src_layer and (mod, tgt) not in ALLOWED_SAME_LAYER_EDGES:
                    violations.append(
                        f"{mod} (L{src_layer}) has non-allowlisted same-layer import -> {tgt} (L{tgt_layer})"
                    )

        self.assertEqual(discovered, set(LAYER_OF), "Stale entries in LAYER_OF")
        self.assertEqual(violations, [], "Layer violations detected:\n" + "\n".join(violations))

        cycles = _find_cycles(graph)
        self.assertEqual(cycles, [], f"Import cycles detected: {cycles}")

    def test_relative_import_extractor_handles_module_none_and_cycle_detector(self) -> None:
        tree = ast.parse(
            "from . import base, clients\n"
            "from ..domain import config\n"
            "from ..domain.models import WorkUnit\n"
            "from .. import domain\n"
        )
        found = _extract_tendd_imports("tendd.adapters.sonarr", False, tree)
        self.assertEqual(
            found,
            {
                "tendd.adapters.base",
                "tendd.adapters.clients",
                "tendd.domain",
                "tendd.domain.config",
                "tendd.domain.models",
            },
        )

        pkg_tree = ast.parse("from . import base\n")
        pkg_found = _extract_tendd_imports("tendd.adapters", True, pkg_tree)
        self.assertEqual(pkg_found, {"tendd.adapters.base"})

        abs_submod_tree = ast.parse("from tendd.domain import models\n")
        self.assertEqual(
            _extract_tendd_imports("tendd.engine.ledger", False, abs_submod_tree),
            {"tendd.domain", "tendd.domain.models"},
        )

        abs_sym_tree = ast.parse("from tendd.domain.models import WorkUnit\n")
        self.assertEqual(
            _extract_tendd_imports("tendd.engine.ledger", False, abs_sym_tree),
            {"tendd.domain.models"},
        )

        cycles = _find_cycles({"a": {"b"}, "b": {"c"}, "c": {"a"}})
        self.assertTrue(cycles)
        self.assertEqual(cycles[0], ["a", "b", "c", "a"])

    def test_heartbeat_single_source_of_truth(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td, interval_seconds=1800, pass_deadline_seconds=600)
            missing = evaluate_health(cfg, now=1_000_000.0)
            self.assertFalse(missing.ok)

            write_heartbeat(cfg.state_dir, {"ts": 1_000_000.0, "consecutive_failures": 0, "state": "ok"})
            fresh = evaluate_health(cfg, now=1_000_120.0)
            self.assertTrue(fresh.ok)
            self.assertEqual(fresh.age_seconds, 120.0)

            stale = evaluate_health(cfg, now=1_005_000.0)
            self.assertFalse(stale.ok)
            self.assertIn("stale", stale.reason)

            write_heartbeat(cfg.state_dir, {"ts": 1_000_000.0, "consecutive_failures": 5, "state": "error"})
            failing = evaluate_health(cfg, now=1_000_010.0)
            self.assertFalse(failing.ok)
            self.assertIn("consecutive failures", failing.reason)

    def test_heartbeat_rejects_non_finite_out_of_range_and_future_values(self) -> None:
        now = 1_700_000_000.0
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td)
            malformed: list[dict[str, Any]] = [
                {"ts": now, "consecutive_failures": float("inf")},
                {"ts": now, "consecutive_failures": float("nan")},
                {"ts": now, "consecutive_failures": 10**30},
                {"ts": now, "consecutive_failures": -3},
                {"ts": 10**400, "consecutive_failures": 0},
                {"ts": float("-inf"), "consecutive_failures": 0},
                {"ts": -5, "consecutive_failures": 0},
            ]
            for hb in malformed:
                write_heartbeat(td, hb)
                status = evaluate_health(cfg, now=now)  # must not raise
                self.assertFalse(status.ok, hb)
                self.assertIn("malformed", status.reason, hb)

            for ahead in (3600.0, 1e18):
                write_heartbeat(td, {"ts": now + ahead, "consecutive_failures": 0})
                future = evaluate_health(cfg, now=now)
                self.assertFalse(future.ok, ahead)
                self.assertIn("future", future.reason)

            # Small clock skew between scheduler and health checker is tolerated
            write_heartbeat(td, {"ts": now + 60, "consecutive_failures": 0})
            self.assertTrue(evaluate_health(cfg, now=now).ok)

        # Dashboard/Prometheus rendering must not crash on an unrepresentable timestamp either
        huge = {"ts": 10**400}
        self.assertIn("tendd_last_pass_timestamp_seconds 0\n", render_prometheus_metrics(Config(), {}, {}, huge))
        self.assertIn("invalid", render_dashboard(Config(), {}, {}, huge))

    def test_heartbeat_and_views_reject_falsy_non_numeric_and_boolean_values(self) -> None:
        now = 1_700_000_000.0
        bad_values: tuple[Any, ...] = ("", [], {}, True, False)
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td)
            for bad in bad_values:
                for field, hb in (
                    ("ts", {"ts": bad, "consecutive_failures": 0}),
                    ("consecutive_failures", {"ts": now, "consecutive_failures": bad}),
                ):
                    with self.subTest(field=field, value=repr(bad)):
                        write_heartbeat(td, hb)
                        status = evaluate_health(cfg, now=now)
                        self.assertFalse(status.ok)
                        self.assertIn("malformed", status.reason)

            # None still defaults to 0 (valid default for consecutive_failures; stale for missing ts)
            write_heartbeat(td, {"ts": now, "consecutive_failures": None})
            self.assertTrue(evaluate_health(cfg, now=now).ok)

            write_heartbeat(td, {"ts": None, "consecutive_failures": 0})
            null_ts_status = evaluate_health(cfg, now=now)
            self.assertFalse(null_ts_status.ok)
            self.assertIn("stale", null_ts_status.reason)

        for ok_never in (None, 0, 0.0, "0", "0.0"):
            with self.subTest(never_value=repr(ok_never)):
                self.assertEqual(_format_hb_timestamp(ok_never), "never")
                self.assertIn("Last pass: never", render_dashboard(Config(), {}, {}, {"ts": ok_never}))

        for bad in bad_values:
            with self.subTest(invalid_ts=repr(bad)):
                self.assertEqual(_format_hb_timestamp(bad), "invalid")
                dash = render_dashboard(Config(), {}, {}, {"ts": bad})
                self.assertIn("Last pass: invalid", dash)
                self.assertNotIn("Last pass: never", dash)
                prom = render_prometheus_metrics(Config(), {}, {}, {"ts": bad})
                self.assertIn("tendd_last_pass_timestamp_seconds 0\n", prom)

        with self.subTest(invalid_ts="-1"):
            self.assertEqual(_format_hb_timestamp(-1), "invalid")
            dash = render_dashboard(Config(), {}, {}, {"ts": -1})
            self.assertIn("Last pass: invalid", dash)
            self.assertNotIn("Last pass: never", dash)

    def test_views_render_clean_html_and_escaped_prometheus(self) -> None:
        cfg = Config(apply=False)
        report = {
            "guards_ok": True,
            "guards": [{"name": "storage", "ok": True, "detail": "<ok>"}],
            "catalog_summary": {
                'sonarr"1': {
                    "missing_units": 3,
                    "missing_items": 7,
                    "upgrade_units": 1,
                    "daily_units": 0,
                    "queue_releases": 2,
                    "queue_rows": 2,
                }
            },
            "watched_titles_count": 4,
            "triage_counts": {"human_review": 1},
            "triage_actions": [
                {
                    "kind": "human_review",
                    "service": "sonarr",
                    "download_id": "abc123",
                    "title": "Show <S01>",
                    "reason": "ambiguous",
                },
                {
                    "kind": "empty_import",
                    "service": "sonarr",
                    "download_id": "def456",
                    "title": "Other",
                    "reason": "empty",
                },
            ],
            "planned_searches": [],
        }
        stats = {
            "live_searches_24h": 5,
            "daily_show_searches_24h": 0,
            "upgrade_searches_24h": 1,
            "tracked_units": 10,
            "cooling_down_units": 2,
        }
        hb = {"ts": 1_700_000_000.0, "duration_s": 2.4}

        self.assertEqual(len(human_review_items(report)), 1)
        self.assertEqual(human_review_items(report)[0]["download_id"], "abc123")

        html_doc = render_dashboard(cfg, report, stats, hb)
        self.assertIn("SHADOW (APPLY=0)", html_doc)
        self.assertIn("Show &lt;S01&gt;", html_doc)
        self.assertIn("&lt;ok&gt;", html_doc)
        self.assertIn("tendd dismiss &lt;id&gt;", html_doc)
        self.assertNotIn("docker exec tendd", html_doc)

        prom = render_prometheus_metrics(cfg, report, stats, hb)
        self.assertIn('tendd_missing_units{service="sonarr\\"1"} 3', prom)
        self.assertIn("tendd_live_searches_24h 5", prom)

        # Verify Prometheus metric families are grouped contiguously (not interleaved across services)
        multi_report = {
            "guards_ok": True,
            "catalog_summary": {
                "sonarr": {"missing_units": 3, "missing_items": 7, "upgrade_units": 1, "queue_releases": 2},
                "radarr": {"missing_units": 5, "missing_items": 5, "upgrade_units": 2, "queue_releases": 1},
            },
            "triage_counts": {"active_ok": 2, "human_review": 1},
        }
        multi_prom = render_prometheus_metrics(cfg, multi_report, stats, hb)
        self.assertIn("# TYPE tendd_missing_units gauge", multi_prom)
        self.assertIn("# TYPE tendd_triage_releases gauge", multi_prom)
        metric_order = [
            line.split("{", 1)[0].split(" ", 1)[0]
            for line in multi_prom.splitlines()
            if line and not line.startswith("#")
        ]
        # Each metric name must appear in a single contiguous block
        seen: set[str] = set()
        prev_name = ""
        for name in metric_order:
            if name != prev_name:
                self.assertNotIn(name, seen, f"Interleaved Prometheus metric family: {name}")
                seen.add(name)
                prev_name = name

        # Malformed/non-finite heartbeat fields must not crash dashboard, Prometheus, or bypass health checks
        bad_hb = {"ts": "not-a-timestamp", "duration_s": "<script>", "consecutive_failures": "oops"}
        bad_html = render_dashboard(cfg, report, stats, bad_hb)
        self.assertIn("invalid", bad_html)
        self.assertIn("&lt;script&gt;", bad_html)
        self.assertNotIn("<script>", bad_html)
        bad_prom = render_prometheus_metrics(cfg, report, stats, bad_hb)
        self.assertIn("tendd_last_pass_timestamp_seconds 0\n", bad_prom)
        nan_prom = render_prometheus_metrics(cfg, report, stats, {"ts": "nan"})
        self.assertIn("tendd_last_pass_timestamp_seconds 0\n", nan_prom)
        with tempfile.TemporaryDirectory() as td:
            write_heartbeat(td, bad_hb)
            bad_status = evaluate_health(Config(state_dir=td), now=1_700_000_000.0)
            self.assertFalse(bad_status.ok)
            self.assertIn("malformed", bad_status.reason)

            write_heartbeat(td, {"ts": "nan", "consecutive_failures": 0})
            nan_status = evaluate_health(Config(state_dir=td), now=1_700_000_000.0)
            self.assertFalse(nan_status.ok)
            self.assertIn("malformed", nan_status.reason)

    def test_server_initializes_schema_once_and_sets_handler_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td, http_timeout_seconds=15)
            with patch.object(Ledger, "_migrate", wraps=Ledger._migrate, autospec=True) as mock_mig:
                handler_cls = make_handler(cfg)
                self.assertEqual(mock_mig.call_count, 1)
                self.assertEqual(handler_cls.timeout, 15.0)
                # Subsequent read-only Ledger opens (as used by do_GET) must NOT run _migrate()
                with Ledger(Path(td) / "tendd.db", initialize=False, read_only=True) as ro:
                    ro.summary_stats()
                self.assertEqual(mock_mig.call_count, 1)

    def test_server_unknown_path_returns_404_without_opening_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = Config(state_dir=td)
            srv = _TenddHTTPServer(("127.0.0.1", 0), make_handler(cfg))
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                with patch("tendd.server.build_ledger", side_effect=AssertionError("must not open ledger")) as mocked:
                    for path in ("/unknown", "/does-not-exist?foo=bar"):
                        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                        try:
                            conn.request("GET", path)
                            resp = conn.getresponse()
                            body = json.loads(resp.read().decode("utf-8"))
                        finally:
                            conn.close()
                        self.assertEqual(resp.status, 404, path)
                        self.assertEqual(body, {"error": "not found"}, path)
                    self.assertEqual(mocked.call_count, 0)

                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    conn.request("GET", "/metrics")
                    resp = conn.getresponse()
                    metrics_body = resp.read().decode("utf-8")
                    content_type = resp.getheader("Content-Type")
                finally:
                    conn.close()
                self.assertEqual(resp.status, 200)
                self.assertEqual(content_type, "text/plain; version=0.0.4; charset=utf-8")
                self.assertIn("tendd_apply_mode ", metrics_body)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
