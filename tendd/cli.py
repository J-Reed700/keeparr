"""Operator CLI (`tendd <command>`)."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from tendd import __version__
from tendd.adapters.base import ArrClientError
from tendd.app.runtime import build_ledger, configure_logging, open_adapters, open_ledger, run_once
from tendd.domain.config import Config
from tendd.engine.heartbeat import evaluate_health
from tendd.engine.views import human_review_items

log = logging.getLogger("tendd.cli")


def cmd_health(cfg: Config) -> int:
    status = evaluate_health(cfg)
    if not status.ok:
        print(f"unhealthy: {status.reason}", file=sys.stderr)
        return 1
    return 0


def cmd_run(cfg: Config, *, apply_override: bool | None, quiet_json: bool) -> int:
    report = run_once(cfg, apply_override=apply_override)
    d = report.to_dict()
    log.info(
        "=== pass done: apply=%s guards_ok=%s watched=%d triage=%s planned=%d executed=%d errors=%d ===",
        d["apply"],
        d["guards_ok"],
        d["watched_titles_count"],
        d["triage_counts"],
        len(d["planned_searches"]),
        len(d["searches_executed"]),
        len(d["errors"]),
    )
    if not quiet_json:
        print(json.dumps(d, indent=2))
    return 0 if not report.errors else 2


def cmd_status(cfg: Config) -> int:
    with open_ledger(cfg, read_only=True) as ledger:
        out = {
            "version": __version__,
            "apply": cfg.apply,
            "ledger": ledger.summary_stats(),
            "last_report": ledger.load_json("last_report"),
        }
    print(json.dumps(out, indent=2))
    return 0


def cmd_plan(cfg: Config) -> int:
    report = run_once(cfg, apply_override=False, read_only=True)
    d = report.to_dict()
    print(
        json.dumps(
            {
                "apply": False,
                "guards": d["guards"],
                "watched_titles_count": d["watched_titles_count"],
                "catalog_summary": d["catalog_summary"],
                "triage_counts": d["triage_counts"],
                "triage_actions": d["triage_actions"],
                "planned_searches": d["planned_searches"],
                "skipped_reason": d["skipped_reason"],
            },
            indent=2,
        )
    )
    return 0


def cmd_review(cfg: Config) -> int:
    """List current human_review queue items cleanly for operator action."""
    with open_ledger(cfg, read_only=True) as ledger:
        report = ledger.load_json("last_report") or {}
    items = human_review_items(report)
    if not items:
        print("No human_review items — queue is clean.")
        return 0
    for i, it in enumerate(items, 1):
        print(f"{i}. [{it['service']}] {it['title']}")
        print(f"   download_id: {it['download_id']}")
        print(f"   output_path: {it.get('output_path') or '(none)'}")
        print(f"   reason:      {it['reason']}")
    print("\nTo remove one: tendd dismiss <download_id> [--blocklist] [--keep-client]")
    return 0


def cmd_dismiss(cfg: Config, download_id: str, *, blocklist: bool, remove_from_client: bool) -> int:
    """Remove a specific queue release by download_id (prefix match supported)."""
    needle = download_id.strip().lower()
    if not needle:
        print("Specify a non-empty download_id.", file=sys.stderr)
        return 2
    try:
        with open_adapters(cfg) as adapters:
            matches = []
            for ad in adapters:
                for rel in ad.list_queue():
                    if rel.download_id.lower() == needle or rel.download_id.lower().startswith(needle):
                        matches.append((ad, rel))
            if not matches:
                print(f"No queue item matching download_id '{download_id}'.", file=sys.stderr)
                return 1
            if len(matches) > 1:
                print(
                    f"Ambiguous prefix '{download_id}' matched {len(matches)} items — pass more characters.",
                    file=sys.stderr,
                )
                return 2
            ad, rel = matches[0]
            ad.remove_queue_release(
                rel, remove_from_client=remove_from_client, blocklist=blocklist, skip_redownload=True
            )
            with build_ledger(cfg) as ledger:
                ledger.record_triage(
                    rel.service,
                    rel.target_id,
                    rel.download_id,
                    rel.title,
                    "operator_dismiss",
                    False,
                    f"remove_from_client={remove_from_client} blocklist={blocklist}",
                )
    except ArrClientError as exc:
        print(f"Failed to dismiss '{download_id}': {exc}", file=sys.stderr)
        return 1
    print(f"Dismissed [{rel.service}] {rel.title} (blocklist={blocklist}, remove_from_client={remove_from_client}).")
    return 0


def cmd_history(cfg: Config, limit: int) -> int:
    with open_ledger(cfg, read_only=True) as ledger:
        print(json.dumps(ledger.recent_audit(limit), indent=2))
    return 0


def cmd_reset(cfg: Config, unit_key: str | None, all_units: bool, service: str | None) -> int:
    with build_ledger(cfg) as ledger:
        if all_units:
            n = ledger.reset_all_backoffs(service=service)
            print(f"Reset backoff on {n} unit(s).")
            return 0
        if not unit_key:
            print("Specify a unit_key or --all", file=sys.stderr)
            return 2
        ok = ledger.reset_unit_backoff(unit_key)
        print(f"Reset {unit_key}: {'ok' if ok else 'not found'}")
        return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tendd", description="tendd operator CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health", help="Docker HEALTHCHECK probe")
    sub.add_parser("status", help="Show last pass summary and ledger stats")
    sub.add_parser("plan", help="Dry-run a pass and show what would happen (never mutates)")
    sub.add_parser("review", help="List queue items awaiting human review")

    p_dis = sub.add_parser("dismiss", help="Remove a specific queue release by download_id (or prefix)")
    p_dis.add_argument("download_id", help="download_id or unique prefix from `tendd review`")
    p_dis.add_argument("--blocklist", action="store_true", help="Blocklist release in *arr")
    p_dis.add_argument("--keep-client", action="store_true", help="Keep files in SABnzbd/qBittorrent")

    p_run = sub.add_parser("run", help="Execute one pass")
    mode_group = p_run.add_mutually_exclusive_group()
    mode_group.add_argument("--apply", action="store_true", help="Force live apply mode for this run")
    mode_group.add_argument("--dry-run", action="store_true", help="Force shadow/dry-run mode for this run")
    p_run.add_argument("--quiet-json", action="store_true", help="Log summary only without printing full JSON")

    p_hist = sub.add_parser("history", help="Show recent audit log entries")
    p_hist.add_argument("-n", "--limit", type=int, default=30)

    p_reset = sub.add_parser("reset", help="Reset backoff cooldown for a unit or all units")
    p_reset.add_argument("unit_key", nargs="?", help="Specific unit key, e.g. sonarr:season:42:3")
    p_reset.add_argument("--all", action="store_true", dest="all_units", help="Reset all backoffs")
    p_reset.add_argument("--service", help="Limit --all to one service (sonarr|radarr)")

    args = parser.parse_args(argv)
    cfg = Config.from_env()
    configure_logging(cfg.log_level)

    if args.cmd == "health":
        return cmd_health(cfg)
    if args.cmd == "status":
        return cmd_status(cfg)
    if args.cmd == "plan":
        return cmd_plan(cfg)
    if args.cmd == "review":
        return cmd_review(cfg)
    if args.cmd == "dismiss":
        return cmd_dismiss(cfg, args.download_id, blocklist=args.blocklist, remove_from_client=not args.keep_client)
    if args.cmd == "run":
        override = True if args.apply else (False if args.dry_run else None)
        return cmd_run(cfg, apply_override=override, quiet_json=args.quiet_json)
    if args.cmd == "history":
        return cmd_history(cfg, args.limit)
    if args.cmd == "reset":
        return cmd_reset(cfg, args.unit_key, args.all_units, args.service)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
