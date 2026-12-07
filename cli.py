"""
gemini_rotator.cli — command-line interface.

    gemini-rotator status                 per-key table (state, RPM, success %, latency)
    gemini-rotator stats [--json]         cumulative per-key stats incl. tokens
    gemini-rotator models                 per-key, per-model usage
    gemini-rotator latency [--limit N]    recent per-request latency log
    gemini-rotator test                   probe every key against Gemini
    gemini-rotator reset-cooldowns        clear cooldowns (shared across processes)
    gemini-rotator reset-stats [KEY_ID]
    gemini-rotator metrics                print Prometheus metrics once
    gemini-rotator serve                  run the local HTTP proxy

Configuration (environment)
    GEMINI_API_KEYS          comma-separated keys            (or)
    GEMINI_API_KEYS_FILE     file with one key per line (# comments allowed)
    GEMINI_ROTATOR_DB        SQLite path (default ./gemini_rotator.db)
    GEMINI_ROTATOR_REDIS_URL use Redis instead of SQLite
    GEMINI_ROTATOR_STRATEGY  round_robin|least_used|lowest_latency|weighted|random
    GEMINI_ROTATOR_TOKEN     bearer token for `serve`
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time

RESET, BOLD, DIM = "\033[0m", "\033[1m", "\033[2m"
GREEN, YELLOW, RED, CYAN = "\033[32m", "\033[33m", "\033[31m", "\033[36m"

_STATE_LABEL = {
    "active":       f"{GREEN}● active{RESET}      ",
    "cooling":      f"{YELLOW}⏳ cooling{RESET}     ",
    "circuit_open": f"{YELLOW}⚡ tripped{RESET}     ",
    "suspended":    f"{RED}✗ suspended{RESET}   ",
}


def _die(msg: str) -> None:
    print(f"{RED}Error: {msg}{RESET}", file=sys.stderr)
    sys.exit(1)


def _read_keys() -> list[str]:
    keys: list[str] = []
    path = os.getenv("GEMINI_API_KEYS_FILE")
    if path:
        try:
            with open(path) as fh:
                for line in fh:
                    line = line.split("#", 1)[0].strip()
                    keys += [k.strip() for k in line.split(",") if k.strip()]
        except OSError as exc:
            _die(f"cannot read GEMINI_API_KEYS_FILE: {exc}")
    keys += [k.strip() for k in os.getenv("GEMINI_API_KEYS", "").split(",") if k.strip()]
    if not keys:
        _die("set GEMINI_API_KEYS (comma-separated) or GEMINI_API_KEYS_FILE.")
    return keys


def _load(strategy: str | None = None):
    from gemini_rotator import GeminiAPIRotator, RotatorConfig
    from gemini_rotator.adapters import RedisAdapter, SQLiteAdapter

    url = os.getenv("GEMINI_ROTATOR_REDIS_URL")
    db  = RedisAdapter(url) if url else SQLiteAdapter(os.getenv("GEMINI_ROTATOR_DB", "gemini_rotator.db"))
    try:
        cfg = RotatorConfig(strategy=strategy or os.getenv("GEMINI_ROTATOR_STRATEGY", "round_robin"))
    except ValueError:
        _die("invalid strategy. Choose: round_robin, least_used, lowest_latency, weighted, random.")
    return GeminiAPIRotator(_read_keys(), config=cfg, db=db), db


def _ms(seconds) -> str:
    return f"{seconds * 1000:.0f}" if seconds else "—"


# ── Commands ─────────────────────────────────────────────────────────────────

def cmd_status(args) -> None:
    rotator, _ = _load()
    print(f"\n{BOLD}  {rotator.summary()}{RESET}   {DIM}strategy={rotator.config.strategy.value}{RESET}\n")
    print(f"  {'KEY':<17} {'STATE':<13} {'COOLDOWN':>8} {'RPM':>7} {'REQS':>7} {'OK%':>5} {'AVG ms':>7} {'TOKENS':>9}")
    print(f"  {'─'*17} {'─'*13} {'─'*8} {'─'*7} {'─'*7} {'─'*5} {'─'*7} {'─'*9}")
    for s in rotator.status():
        cd  = f"{s.cooldown_remaining:.0f}s" if s.cooldown_remaining > 0 else "—"
        tok = s.stats.total_input_tokens + s.stats.total_output_tokens
        print(f"  {s.masked:<17} {_STATE_LABEL[s.state.value]} {cd:>8} {s.rpm_used:>3}/{s.rpm_limit:<3} "
              f"{s.stats.total_requests:>7} {s.stats.success_rate * 100:>4.0f}% "
              f"{_ms(s.stats.avg_latency):>7} {tok:>9}")
        for model, u in s.models.items():
            if u["cooldown_remaining"] > 0 or u["daily_blocked_for"] > 0:
                print(f"  {DIM}  └ {model}: cooling {max(u['cooldown_remaining'], u['daily_blocked_for']):.0f}s{RESET}")
    print()


def cmd_stats(args) -> None:
    rotator, _ = _load()
    data = rotator.export_stats()
    if args.json:
        print(json.dumps(data, indent=2))
        return
    if not data:
        print("No stats recorded yet.")
        return
    for d in data:
        print(f"\n  {BOLD}{d['masked']}{RESET}")
        print(f"    requests   : {d['total_requests']}  ({d['success_rate'] * 100:.1f}% ok)")
        print(f"    rate-limit : {d['total_rate_limit']}   suspended: {d['total_suspended']}   transient: {d['total_transient']}")
        print(f"    tokens     : {d['total_input_tokens']} in / {d['total_output_tokens']} out")
        print(f"    latency    : avg {d['avg_latency_ms']} ms · min {d['min_latency_ms']} · max {d['max_latency_ms']}")
        if d["last_used_at"]:
            print(f"    last used  : {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(d['last_used_at']))}")
    print()


def cmd_models(args) -> None:
    _, db = _load()
    if not hasattr(db, "get_model_usage"):
        _die("per-model usage needs the SQLite adapter.")
    rows = db.get_model_usage()
    if not rows:
        print("No requests logged yet.")
        return
    print(f"\n  {'KEY ID':<17} {'MODEL':<26} {'REQS':>6} {'OK':>6} {'429':>5} {'TOK IN':>9} {'TOK OUT':>9} {'AVG ms':>7}")
    print(f"  {'─'*17} {'─'*26} {'─'*6} {'─'*6} {'─'*5} {'─'*9} {'─'*9} {'─'*7}")
    for r in rows:
        print(f"  {r['key']:<17} {r['model'][:26]:<26} {r['requests']:>6} {r['success']:>6} "
              f"{r['rate_limited']:>5} {r['input_tokens']:>9} {r['output_tokens']:>9} "
              f"{r['avg_latency_ms'] if r['avg_latency_ms'] is not None else '—':>7}")
    print()


def cmd_latency(args) -> None:
    _, db = _load()
    if not hasattr(db, "get_latency_history"):
        _die("latency history needs the SQLite or Redis adapter.")
    rows = db.get_latency_history(key=args.key, limit=args.limit)
    if not rows:
        print("No latency data recorded yet.")
        return
    print(f"\n  {'KEY ID':<17} {'MODEL':<24} {'LATENCY ms':>10}  TIMESTAMP")
    print(f"  {'─'*17} {'─'*24} {'─'*10}  {'─'*19}")
    for r in rows:
        ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["ts"]))
        print(f"  {r['key']:<17} {(r['model'] or '—')[:24]:<24} {r['latency_ms']:>10.1f}  {ts}")
    print()


def cmd_test(args) -> None:
    rotator, _ = _load()
    print("Probing every key against Gemini…\n")
    for key in rotator._keys:
        t0 = time.perf_counter()
        ok = rotator._probe_key(key)
        ms = (time.perf_counter() - t0) * 1000
        mark = f"{GREEN}✓ working{RESET}" if ok else f"{RED}✗ failed{RESET}"
        print(f"  ...{key[-8:]}  {mark}  {DIM}{ms:.0f} ms{RESET}")
    print()


def cmd_reset_cooldowns(args) -> None:
    rotator, _ = _load()
    rotator.reset_cooldowns()
    print(f"{GREEN}✓ Cooldowns cleared{RESET} (shared with other processes using the same DB/Redis).")


def cmd_reset_stats(args) -> None:
    _, db = _load()
    db.reset_stats(args.key)
    print(f"{GREEN}✓ Stats reset{RESET}" + (f" for {args.key}." if args.key else "."))


def cmd_metrics(args) -> None:
    from gemini_rotator.metrics import render_prometheus
    rotator, _ = _load()
    sys.stdout.write(render_prometheus(rotator))


def cmd_serve(args) -> None:
    from gemini_rotator.server import make_server
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    token = args.token or os.getenv("GEMINI_ROTATOR_TOKEN")
    rotator, _ = _load()
    rotator.start_auto_recheck()
    server = make_server(rotator, args.host, args.port, token)
    host, port = server.server_address[:2]
    print(f"{BOLD}gemini-rotator{RESET} proxy on http://{host}:{port}  "
          f"({rotator.total_count()} keys, strategy={rotator.config.strategy.value})")
    if not token and args.host not in ("127.0.0.1", "localhost", "::1"):
        print(f"{YELLOW}Warning: listening on a non-local address without --token.{RESET}")
    print("  POST /v1/generate · GET /status · GET /metrics · GET /health\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
    finally:
        rotator.stop_auto_recheck()
        server.server_close()


# ── Entry point ──────────────────────────────────────────────────────────────

def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="gemini-rotator",
                                description="Gemini API key rotator — management CLI and local proxy.")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="Per-key status table.").set_defaults(fn=cmd_status)
    s = sub.add_parser("stats", help="Cumulative per-key stats."); s.add_argument("--json", action="store_true")
    s.set_defaults(fn=cmd_stats)
    sub.add_parser("models", help="Per-key, per-model usage (SQLite).").set_defaults(fn=cmd_models)
    s = sub.add_parser("latency", help="Recent per-request latency log.")
    s.add_argument("--key", default=None, help="Filter by key id.")
    s.add_argument("--limit", type=int, default=50)
    s.set_defaults(fn=cmd_latency)
    sub.add_parser("test", help="Probe every key against Gemini.").set_defaults(fn=cmd_test)
    sub.add_parser("reset-cooldowns", help="Clear all cooldowns.").set_defaults(fn=cmd_reset_cooldowns)
    s = sub.add_parser("reset-stats", help="Reset stats for one key id, or all.")
    s.add_argument("key", nargs="?", default=None)
    s.set_defaults(fn=cmd_reset_stats)
    sub.add_parser("metrics", help="Print Prometheus metrics.").set_defaults(fn=cmd_metrics)
    s = sub.add_parser("serve", help="Run the local HTTP proxy.")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--token", default=None, help="Require 'Authorization: Bearer <token>'.")
    s.set_defaults(fn=cmd_serve)

    args = p.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
