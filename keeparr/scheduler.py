"""Hard-deadlined supervisor: spawns each pass as an isolated subprocess + serves HTTP status."""

from __future__ import annotations

import logging
import signal
import subprocess
import sys
import time

from keeparr import __version__
from keeparr.config import Config
from keeparr.heartbeat import write_heartbeat
from keeparr.server import start_http_server

log = logging.getLogger("keeparr.scheduler")


def _configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def main() -> int:
    cfg = Config.from_env()
    _configure_logging(cfg.log_level)
    stop = False

    def _handle_sig(signum: int, _frame: object) -> None:
        nonlocal stop
        log.info("received signal %d, shutting down cleanly", signum)
        stop = True

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    mode = "LIVE (APPLY=1)" if cfg.apply else "SHADOW (APPLY=0)"
    log.info(
        "keeparr v%s starting | mode=%s | interval=%ds | deadline=%ds",
        __version__,
        mode,
        cfg.interval_seconds,
        cfg.pass_deadline_seconds,
    )
    write_heartbeat(
        cfg.state_dir,
        {"ts": time.time(), "state": "starting", "rc": 0, "consecutive_failures": 0, "apply": cfg.apply},
    )

    srv = start_http_server(cfg)
    failures = 0

    try:
        while not stop:
            t0 = time.time()
            rc = 0
            try:
                proc = subprocess.run(
                    [sys.executable, "-m", "keeparr.cli", "run", "--quiet-json"],
                    timeout=cfg.pass_deadline_seconds,
                    check=False,
                )
                rc = proc.returncode
            except subprocess.TimeoutExpired:
                rc = 124
                log.error("pass exceeded hard deadline (%ds) and was killed", cfg.pass_deadline_seconds)
            except Exception as exc:
                rc = 1
                log.exception("unexpected error spawning pass: %s", exc)

            dt = round(time.time() - t0, 2)
            failures = 0 if rc == 0 else failures + 1
            write_heartbeat(
                cfg.state_dir,
                {
                    "ts": time.time(),
                    "state": "ok" if rc == 0 else "error",
                    "rc": rc,
                    "duration_s": dt,
                    "consecutive_failures": failures,
                    "apply": cfg.apply,
                },
            )
            sleep_for = max(5.0, cfg.interval_seconds - dt)
            log.info("cycle done rc=%d in %.1fs | failures=%d | next in %ds", rc, dt, failures, int(sleep_for))

            end = time.time() + sleep_for
            while not stop and time.time() < end:
                time.sleep(min(2.0, max(0.1, end - time.time())))
    finally:
        srv.shutdown()
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
