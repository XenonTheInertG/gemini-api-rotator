"""
gemini_rotator.adapters.sqlite — persistent SQLite adapter (stdlib only).

Stores, per key_id: suspension state, cumulative counters + latency aggregates,
token totals, shared cooldowns, and a capped per-request log (latency, model,
tokens). Safe to share between processes on one machine (WAL mode).

Tables
------
suspended_keys  key_id, suspended_at
key_stats       one row per key_id (counters, latency aggregates, tokens)
cooldowns       (key_id, model) -> until   (model '' = key-wide)
request_log     one row per request; pruned to ``log_max_rows``

Databases created by gemini-rotator 2.0 are migrated automatically.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Dict, Optional, Set, Tuple

from gemini_rotator.models import KeyStats

_STATS_COLS = (
    "key, total_requests, total_success, total_rate_limit, total_suspended, "
    "total_transient, total_error, total_input_tokens, total_output_tokens, "
    "latency_sum, latency_min, latency_max, latency_count, last_used_at"
)

_SCHEMA = [
    """CREATE TABLE IF NOT EXISTS suspended_keys (
           key TEXT PRIMARY KEY, suspended_at REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS key_stats (
           key TEXT PRIMARY KEY,
           total_requests      INTEGER NOT NULL DEFAULT 0,
           total_success       INTEGER NOT NULL DEFAULT 0,
           total_rate_limit    INTEGER NOT NULL DEFAULT 0,
           total_suspended     INTEGER NOT NULL DEFAULT 0,
           total_transient     INTEGER NOT NULL DEFAULT 0,
           total_error         INTEGER NOT NULL DEFAULT 0,
           total_input_tokens  INTEGER NOT NULL DEFAULT 0,
           total_output_tokens INTEGER NOT NULL DEFAULT 0,
           latency_sum   REAL NOT NULL DEFAULT 0.0,
           latency_min   REAL,
           latency_max   REAL,
           latency_count INTEGER NOT NULL DEFAULT 0,
           last_used_at  REAL NOT NULL DEFAULT 0.0)""",
    """CREATE TABLE IF NOT EXISTS cooldowns (
           key TEXT NOT NULL, model TEXT NOT NULL, until REAL NOT NULL,
           PRIMARY KEY (key, model))""",
]

_LOG_SCHEMA = [
    """CREATE TABLE IF NOT EXISTS request_log (
           id INTEGER PRIMARY KEY AUTOINCREMENT,
           key TEXT NOT NULL, event TEXT NOT NULL,
           latency_ms REAL, model TEXT,
           input_tokens INTEGER NOT NULL DEFAULT 0,
           output_tokens INTEGER NOT NULL DEFAULT 0,
           ts REAL NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS idx_log_key ON request_log(key)",
    "CREATE INDEX IF NOT EXISTS idx_log_ts  ON request_log(ts)",
]

# Columns added after 2.0 — applied to pre-existing databases.
_MIGRATIONS = {
    "key_stats": [("total_input_tokens", "INTEGER NOT NULL DEFAULT 0"),
                  ("total_output_tokens", "INTEGER NOT NULL DEFAULT 0")],
    "request_log": [("input_tokens", "INTEGER NOT NULL DEFAULT 0"),
                    ("output_tokens", "INTEGER NOT NULL DEFAULT 0")],
}

_EVENT_COLUMN = {
    "success":    "total_success",
    "rate_limit": "total_rate_limit",
    "suspended":  "total_suspended",
    "transient":  "total_transient",
}


class SQLiteAdapter:
    """
    Parameters
    ----------
    path : str | Path
        Database file, or ``":memory:"``.
    log_max_rows : int
        Rows kept in ``request_log`` (pruned every 500 inserts). 0 disables the log.
    """

    _PRUNE_EVERY = 500

    def __init__(self, path: str | Path = "gemini_rotator.db", log_max_rows: int = 100_000) -> None:
        self._path         = str(path)
        self._log_max_rows = log_max_rows
        self._lock         = threading.RLock()
        self._insert_count = 0

        is_new_file = self._path != ":memory:" and not os.path.exists(self._path)
        self._conn = sqlite3.connect(self._path, check_same_thread=False, timeout=30)
        if is_new_file:
            try:
                os.chmod(self._path, 0o600)     # owner-only; it holds usage data
            except OSError:
                pass
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._migrate()

    # ── Lifecycle ─────────────────────────────────────────────────────────

    def _migrate(self) -> None:
        with self._lock, self._conn:
            for stmt in _SCHEMA:
                self._conn.execute(stmt)
            if self._log_max_rows > 0:
                for stmt in _LOG_SCHEMA[:1]:
                    self._conn.execute(stmt)
            for table, cols in _MIGRATIONS.items():
                existing = {r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")}
                if not existing:
                    continue
                for name, ddl in cols:
                    if name not in existing:
                        self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
            if self._log_max_rows > 0:
                for stmt in _LOG_SCHEMA[1:]:
                    self._conn.execute(stmt)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # ── Suspension ────────────────────────────────────────────────────────

    def get_suspended_keys(self) -> Set[str]:
        with self._lock:
            return {r[0] for r in self._conn.execute("SELECT key FROM suspended_keys")}

    def mark_key_suspended(self, key: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO suspended_keys(key, suspended_at) VALUES (?, ?)",
                (key, time.time()))

    def unmark_key_suspended(self, key: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM suspended_keys WHERE key = ?", (key,))

    # ── Shared cooldowns ──────────────────────────────────────────────────

    def set_cooldown(self, key: str, model: str, until: float) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO cooldowns(key, model, until) VALUES (?, ?, ?)",
                (key, model or "", until))

    def get_cooldowns(self) -> Dict[Tuple[str, str], float]:
        now = time.time()
        with self._lock:
            with self._conn:
                self._conn.execute("DELETE FROM cooldowns WHERE until <= ?", (now,))
            rows = self._conn.execute("SELECT key, model, until FROM cooldowns").fetchall()
        return {(k, m): u for k, m, u in rows}

    def clear_cooldowns(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cooldowns")

    # ── Stats ─────────────────────────────────────────────────────────────

    def record_request(
        self,
        key:           str,
        event:         str,
        latency:       Optional[float] = None,
        model:         Optional[str]   = None,
        input_tokens:  int = 0,
        output_tokens: int = 0,
    ) -> None:
        now    = time.time()
        col    = _EVENT_COLUMN.get(event, "total_error")
        has_lat = latency is not None and latency >= 0
        lat    = float(latency) if has_lat else 0.0
        tin    = max(0, int(input_tokens))
        tout   = max(0, int(output_tokens))

        with self._lock, self._conn:
            self._conn.execute(
                f"""INSERT INTO key_stats(key, total_requests, {col},
                        total_input_tokens, total_output_tokens,
                        latency_sum, latency_min, latency_max, latency_count, last_used_at)
                    VALUES (?, 1, 1, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        total_requests      = total_requests + 1,
                        {col}               = {col} + 1,
                        total_input_tokens  = total_input_tokens + excluded.total_input_tokens,
                        total_output_tokens = total_output_tokens + excluded.total_output_tokens,
                        latency_sum   = latency_sum + excluded.latency_sum,
                        latency_count = latency_count + excluded.latency_count,
                        latency_min   = CASE WHEN excluded.latency_count = 0 THEN latency_min
                                             WHEN latency_min IS NULL THEN excluded.latency_min
                                             ELSE MIN(latency_min, excluded.latency_min) END,
                        latency_max   = CASE WHEN excluded.latency_count = 0 THEN latency_max
                                             ELSE MAX(COALESCE(latency_max, 0), excluded.latency_max) END,
                        last_used_at  = excluded.last_used_at""",
                (key, tin, tout,
                 lat, lat if has_lat else None, lat if has_lat else None,
                 1 if has_lat else 0, now))

            if self._log_max_rows > 0:
                self._conn.execute(
                    "INSERT INTO request_log(key, event, latency_ms, model, input_tokens, output_tokens, ts)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (key, event, lat * 1000 if has_lat else None, model, tin, tout, now))
                self._insert_count += 1
                if self._insert_count % self._PRUNE_EVERY == 0:
                    self._conn.execute(
                        "DELETE FROM request_log WHERE id NOT IN "
                        "(SELECT id FROM request_log ORDER BY id DESC LIMIT ?)",
                        (self._log_max_rows,))

    def get_stats(self, key: str) -> KeyStats:
        with self._lock:
            row = self._conn.execute(
                f"SELECT {_STATS_COLS} FROM key_stats WHERE key = ?", (key,)).fetchone()
        return self._row_to_stats(row) if row else KeyStats(key=key)

    def get_all_stats(self) -> list[KeyStats]:
        with self._lock:
            rows = self._conn.execute(f"SELECT {_STATS_COLS} FROM key_stats").fetchall()
        return [self._row_to_stats(r) for r in rows]

    def reset_stats(self, key: Optional[str] = None) -> None:
        with self._lock, self._conn:
            if key:
                self._conn.execute("DELETE FROM key_stats WHERE key = ?", (key,))
                if self._log_max_rows > 0:
                    self._conn.execute("DELETE FROM request_log WHERE key = ?", (key,))
            else:
                self._conn.execute("DELETE FROM key_stats")
                if self._log_max_rows > 0:
                    self._conn.execute("DELETE FROM request_log")

    # ── Request-log queries ───────────────────────────────────────────────

    def get_latency_history(self, key: Optional[str] = None, limit: int = 500,
                            model: Optional[str] = None) -> list[dict]:
        """Recent successful requests, newest first."""
        if self._log_max_rows == 0:
            return []
        clauses, params = ["event = 'success'", "latency_ms IS NOT NULL"], []
        if key:
            clauses.append("key = ?"); params.append(key)
        if model:
            clauses.append("model = ?"); params.append(model)
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(
                "SELECT key, event, latency_ms, model, ts, input_tokens, output_tokens "
                f"FROM request_log WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?",
                params).fetchall()
        return [{"key": r[0], "event": r[1], "latency_ms": r[2], "model": r[3], "ts": r[4],
                 "input_tokens": r[5], "output_tokens": r[6]} for r in rows]

    def get_model_usage(self, since: Optional[float] = None) -> list[dict]:
        """Per (key, model) request counts, outcomes, tokens and latency from the request log."""
        if self._log_max_rows == 0:
            return []
        where, params = ("WHERE ts >= ?", [since]) if since else ("", [])
        with self._lock:
            rows = self._conn.execute(
                f"""SELECT key, COALESCE(model, '?'), COUNT(*),
                           SUM(event = 'success'), SUM(event = 'rate_limit'),
                           SUM(input_tokens), SUM(output_tokens), AVG(latency_ms)
                    FROM request_log {where}
                    GROUP BY key, model ORDER BY key, COUNT(*) DESC""", params).fetchall()
        return [{"key": r[0], "model": r[1], "requests": r[2], "success": r[3] or 0,
                 "rate_limited": r[4] or 0, "input_tokens": r[5] or 0,
                 "output_tokens": r[6] or 0,
                 "avg_latency_ms": round(r[7], 1) if r[7] is not None else None}
                for r in rows]

    @staticmethod
    def _row_to_stats(row) -> KeyStats:
        (key, req, ok, rl, sus, tr, err, tin, tout,
         lsum, lmin, lmax, lcount, last) = row
        s = KeyStats(key=key)
        s.total_requests, s.total_success, s.total_rate_limit = req, ok, rl
        s.total_suspended, s.total_transient, s.total_error   = sus, tr, err
        s.total_input_tokens, s.total_output_tokens           = tin or 0, tout or 0
        s.latency_sum   = lsum or 0.0
        s.latency_min   = lmin if lmin is not None else float("inf")
        s.latency_max   = lmax or 0.0
        s.latency_count = lcount or 0
        s.last_used_at  = last or 0.0
        return s
