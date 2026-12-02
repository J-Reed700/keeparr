# keeparr

**Orthogonal, resilient missing-media planner and queue self-healer for Sonarr and Radarr.**

`keeparr` continuously backfills incomplete TV seasons and missing movies without hammering indexers, automatically heals broken download queues without blindly deleting good files, and ships with a built-in zero-JS dark dashboard, Prometheus metrics, and **Shadow Mode by default**.

- **Tiny footprint:** Python 3.12 stdlib + `requests` (1 external dependency), ~20 MiB RAM, ~60 MB Alpine image.
- **Zero split-brain state:** Single SQLite WAL ledger for backoff timers, stalled-torrent strikes, indexer-recovery unlocks, rolling 24h budgets, and audit history.
- **Fail-closed safety:** Pre-flight storage, backpressure, and Prowlarr indexer guards run before every search cycle; Shadow Mode (`KEEPARR_APPLY=0`) lets you inspect every proposed action before enabling live writes.
- **System-agnostic:** Every integration (Sonarr, Radarr, Prowlarr, SABnzbd, qBittorrent, Jellyfin, webhooks, storage floors) is opt-in via environment variables.

---

## Quick Start

1. Copy the template config and compose file:
   ```sh
   cp .env.example .env
   cp docker-compose.example.yml docker-compose.yml
   ```
2. Edit `.env` with your `SONARR_URL` / `SONARR_API_KEY` and/or `RADARR_URL` / `RADARR_API_KEY`. Add any optional oracles you run (Prowlarr, SABnzbd, qBittorrent, Jellyfin, `NOTIFY_WEBHOOK_URL`).
3. Start in **Shadow Mode** (`KEEPARR_APPLY=0`, the default):
   ```sh
   docker compose up -d --build
   docker exec keeparr keeparr plan
   ```
4. Open the dashboard at `http://127.0.0.1:8095/` (or inspect `GET /plan`). When the triage actions and planned searches look right, set `KEEPARR_APPLY=1` in `.env` and recreate the container (`docker compose up -d`).

---

## Architecture

`keeparr` enforces a strict 5-layer acyclic dependency DAG (verified in CI by `tests/test_architecture.py`):

```text
Layer 4  Entrypoints     scheduler.py · server.py · cli.py
            │
Layer 3  Orchestration   pipeline.py · runtime.py
            │
Layer 2  I/O & Oracles   adapters/{base,sonarr,radarr,clients}.py · guards.py · notify.py
            │
Layer 1  State & Policy  ledger.py · heartbeat.py · triage.py · planner.py · views.py
            │
Layer 0  Pure Domain     models.py · config.py
```

### Core Pipeline Stages

1. **Pre-flight Guards (`keeparr/guards.py`):** Read-only checks run before searches fire. If any guard fails, searches skip cleanly without advancing backoff timers:
   - **Storage (opt-in):** Enforces free-space floors on `KEEPARR_STORAGE_PATH` and/or `KEEPARR_SCRATCH_PATH`, plus optional `fuse.mergerfs` verification (`KEEPARR_REQUIRE_MERGERFS=1`).
   - **Backpressure:** Pauses new searches when SABnzbd + qBittorrent active downloads or \*arr active commands exceed caps.
   - **Indexers:** Queries Prowlarr and halts searches when zero enabled indexers are healthy. Automatically resets search backoffs on work units searched while a now-recovered indexer was failing.
2. **Queue Triage (`keeparr/triage.py`):** Pure policy classifier:
   - `malware_trap`: Immediate 1-strike remove + blocklist for torrents containing executable/script traps (`.exe`, `.lnk`, `.scr`, `.bat`, `.ps1`, `.zipx`, etc.).
   - `ghost_missing_path`: Download `outputPath` vanished on disk → remove from client and unlock re-search.
   - `empty_import` / `stalled_or_failed`: Remove + blocklist + reset backoff (3-strike SQLite counter for 0-seed `stalledDL`/`metaDL` torrents; per-target 24h retry cap).
   - `auto_manual_import`: For `importBlocked` items present on disk, verifies **every** file stays strictly inside `outputPath`, matches the grabbed `seriesId`/`movieId`, and has zero rejections before triggering `ManualImport`.
   - `human_review`: Anything ambiguous is left untouched, listed in `/` and `keeparr review`, and sent via cooldown-guarded webhook.
3. **Tiered Priority Planner (`keeparr/planner.py`):**
   - **T1 (`FINISH_LINE`):** Scripted/anime seasons missing `<= 5` episodes (highest completion ratio first).
   - **T2 (`BACKFILL`):** Remaining incomplete seasons + available missing Radarr movies, with multi-service fairness (`KEEPARR_MIN_RADARR_PER_CYCLE=1`).
   - **T3 (`DAILY_TRICKLE`):** Daily/talk shows (catches both `seriesType=daily` and high-episode-count shows labeled `standard`), capped to `KEEPARR_MAX_DAILY_SHOW_SEARCHES_PER_DAY` (default `1/day`).
   - **T4 (`CUTOFF_UPGRADE`):** Bounded trickle of cutoff-unmet quality upgrades (`KEEPARR_MAX_UPGRADE_SEARCHES_PER_DAY=4`).
   - **Watch-Weighted Boost:** Optionally boosts shows/movies currently in Jellyfin Continue Watching / Next Up (`+40` pts).
   - **Season-First Granularity & Jittered Backoff:** `SeasonSearch` for `>= 2` missing episodes, `EpisodeSearch` for `1`; deterministic-jitter exponential backoff (`1d → 3d → 7d → 14d → 30d`), automatically reset when progress lands.

---

## Configuration Reference

See [`.env.example`](.env.example) for the complete annotated template. Key settings:

| Variable | Default | Purpose |
|---|---|---|
| `KEEPARR_APPLY` | `0` | `0` = Shadow Mode (read-only), `1` = execute triage & searches |
| `KEEPARR_INTERVAL` | `1800` | Seconds between supervisor passes |
| `SONARR_URL` / `SONARR_API_KEY` | *(empty)* | Enable Sonarr v3/v4 adapter |
| `RADARR_URL` / `RADARR_API_KEY` | *(empty)* | Enable Radarr v3+ adapter |
| `PROWLARR_URL` / `PROWLARR_API_KEY` | *(empty)* | Enable indexer health guard + auto-recovery backoff reset |
| `SABNZBD_URL` / `SABNZBD_API_KEY` | *(empty)* | Enable SABnzbd backpressure oracle |
| `QBIT_URL` / `QBIT_USER` / `QBIT_PASS` | *(empty)* | Enable qBittorrent backpressure, 3-strike stall & malware detection |
| `JELLYFIN_URL` / `JELLYFIN_TOKEN` | *(empty)* | Enable Continue Watching / Next Up priority boost |
| `NOTIFY_WEBHOOK_URL` | *(empty)* | Webhook / ntfy endpoint for alerts (cooldown-guarded) |
| `KEEPARR_STORAGE_PATH` / `KEEPARR_MIN_STORAGE_FREE_GIB` | *(empty)* / `500` | Opt-in primary storage free-space floor |
| `KEEPARR_SCRATCH_PATH` / `KEEPARR_MIN_SCRATCH_FREE_GIB` | *(empty)* / `80` | Opt-in scratch/download disk free-space floor |
| `KEEPARR_REQUIRE_MERGERFS` | `0` | Require `fuse.mergerfs` on `KEEPARR_STORAGE_PATH` |
| `KEEPARR_MAX_SEARCHES_PER_CYCLE` / `_PER_DAY` | `4` / `36` | Rolling search rate caps |

---

## Operator CLI & HTTP Endpoints

```sh
docker exec keeparr keeparr plan                         # Guaranteed dry-run pass
docker exec keeparr keeparr status                       # Last report + ledger stats
docker exec keeparr keeparr review                       # List items awaiting human review
docker exec keeparr keeparr dismiss <id-prefix>          # Remove & unlock a stuck queue item
docker exec keeparr keeparr dismiss <id-prefix> --blocklist
docker exec keeparr keeparr history -n 30                # Recent audit log
docker exec keeparr keeparr run --apply                  # Run one live pass immediately
docker exec keeparr keeparr reset --all                  # Reset all search backoffs
```

| Endpoint (`:8095`) | Description |
|---|---|
| `GET /` | Zero-JS dark HTML dashboard (auto-refreshes every 60s) |
| `GET /health` | Liveness & consecutive-failure probe (shared with `keeparr health`) |
| `GET /status` | Full JSON status, budgets, heartbeat, ledger stats, and last report |
| `GET /plan` | Latest triage decisions and planned searches |
| `GET /history` | Recent 100 audit log entries |
| `GET /metrics` | Prometheus exposition format |

---

## Development

```sh
pip install -r requirements.txt pytest
pytest -v
```

## License

[MIT](LICENSE)
