"""
gemini_rotator.adapters.redis — Redis adapter for multi-process / multi-host setups.

Requirements: ``pip install "gemini-rotator[redis]"``

Several workers (gunicorn processes, containers, bots on different machines)
can share one Redis. A 429 seen by worker A becomes a cooldown that worker B
honours immediately, and a suspended key is suspended everywhere.

Layout (all under ``<prefix>:``)
    suspended          SET   key_ids
    cooldowns          HASH  "<key_id>|<model>" -> until (unix ts)
    stat_keys          SET   key_ids that have stats
    stats:<key_id>     HASH  counters, token totals, latency aggregates
    log                LIST  recent request records (JSON, capped)
"""

from __future__ import annotations

import json
import time
from typing import Dict, Optional, Set, Tuple

from gemini_rotator.models import KeyStats

_EVENT_FIELD = {
    "success":    "total_success",
    "rate_limit": "total_rate_limit",
    "suspended":  "total_suspended",
    "transient":  "total_transient",
}


class RedisAdapter:
    """
    Parameters
    ----------
    url : str
        Redis URL, e.g. ``redis://localhost:6379/0``.
    prefix : str
        Key namespace; use different prefixes for unrelated apps sharing a Redis.
    log_max_entries : int
        Request-log length cap. 0 disables the log.
    client :
        Pre-built redis client (must use ``decode_responses=True``). Mainly for tests.
    """

    def __init__(self, url: str = "redis://localhost:6379/0", *, prefix: str = "gemini_rotator",
                 log_max_entries: int = 10_000, client=None) -> None:
        if client is None:
            try:
                import redis
            except ImportError:
                raise ImportError(
                    "redis is required for RedisAdapter. "
                    'Install it: pip install "gemini-rotator[redis]"')
            client = redis.Redis.from_url(url, decode_responses=True)
        self._r        = client
        self._p        = prefix
        self._log_max  = log_max_entries

    def _k(self, name: str) -> str:
        return f"{self._p}:{name}"

    # ── Suspension ────────────────────────────────────────────────────────

    def get_suspended_keys(self) -> Set[str]:
        return set(self._r.smembers(self._k("suspended")))

    def mark_key_suspended(self, key: str) -> None:
        self._r.sadd(self._k("suspended"), key)

    def unmark_key_suspended(self, key: str) -> None:
        self._r.srem(self._k("suspended"), key)

    # ── Shared cooldowns ──────────────────────────────────────────────────

    def set_cooldown(self, key: str, model: str, until: float) -> None:
        self._r.hset(self._k("cooldowns"), f"{key}|{model or ''}", repr(float(until)))

    def get_cooldowns(self) -> Dict[Tuple[str, str], float]:
        now, out, stale = time.time(), {}, []
        for field, raw in self._r.hgetall(self._k("cooldowns")).items():
            try:
                until = float(raw)
            except (TypeError, ValueError):
                stale.append(field)
                continue
            if until <= now:
                stale.append(field)
                continue
            kid, _, model = field.partition("|")
            out[(kid, model)] = until
        for field in stale:
            self._r.hdel(self._k("cooldowns"), field)
        return out

    def clear_cooldowns(self) -> None:
        self._r.delete(self._k("cooldowns"))

    # ── Stats ─────────────────────────────────────────────────────────────

    def record_request(self, key: str, event: str, latency: Optional[float] = None,
                      model: Optional[str] = None, input_tokens: int = 0,
                      output_tokens: int = 0) -> None:
        h = self._k(f"stats:{key}")
        self._r.sadd(self._k("stat_keys"), key)
        self._r.hincrby(h, "total_requests", 1)
        self._r.hincrby(h, _EVENT_FIELD.get(event, "total_error"), 1)
        if input_tokens:
            self._r.hincrby(h, "total_input_tokens", max(0, int(input_tokens)))
        if output_tokens:
            self._r.hincrby(h, "total_output_tokens", max(0, int(output_tokens)))
        self._r.hset(h, "last_used_at", repr(time.time()))

        if latency is not None and latency >= 0:
            self._r.hincrbyfloat(h, "latency_sum", float(latency))
            self._r.hincrby(h, "latency_count", 1)
            # min/max are read-modify-write: a rare race can skew them slightly.
            cur_min, cur_max = self._r.hget(h, "latency_min"), self._r.hget(h, "latency_max")
            if cur_min is None or latency < float(cur_min):
                self._r.hset(h, "latency_min", repr(float(latency)))
            if cur_max is None or latency > float(cur_max):
                self._r.hset(h, "latency_max", repr(float(latency)))

        if self._log_max > 0:
            self._r.lpush(self._k("log"), json.dumps({
                "key": key, "event": event, "model": model,
                "latency_ms": latency * 1000 if latency is not None else None,
                "input_tokens": input_tokens, "output_tokens": output_tokens,
                "ts": time.time()}))
            self._r.ltrim(self._k("log"), 0, self._log_max - 1)

    def get_stats(self, key: str) -> KeyStats:
        data = self._r.hgetall(self._k(f"stats:{key}"))
        return self._to_stats(key, data) if data else KeyStats(key=key)

    def get_all_stats(self) -> list[KeyStats]:
        return [self.get_stats(k) for k in sorted(self._r.smembers(self._k("stat_keys")))]

    def reset_stats(self, key: Optional[str] = None) -> None:
        keys = [key] if key else list(self._r.smembers(self._k("stat_keys")))
        for k in keys:
            self._r.delete(self._k(f"stats:{k}"))
            self._r.srem(self._k("stat_keys"), k)
        if not key:
            self._r.delete(self._k("log"))

    def get_latency_history(self, key: Optional[str] = None, limit: int = 500,
                            model: Optional[str] = None) -> list[dict]:
        if self._log_max == 0:
            return []
        out = []
        for raw in self._r.lrange(self._k("log"), 0, -1):
            rec = json.loads(raw)
            if rec["event"] != "success" or rec["latency_ms"] is None:
                continue
            if key and rec["key"] != key:
                continue
            if model and rec["model"] != model:
                continue
            out.append(rec)
            if len(out) >= limit:
                break
        return out

    @staticmethod
    def _to_stats(key: str, d: dict) -> KeyStats:
        i = lambda n: int(float(d.get(n, 0) or 0))
        f = lambda n, default: float(d[n]) if d.get(n) is not None else default
        s = KeyStats(key=key)
        s.total_requests, s.total_success    = i("total_requests"), i("total_success")
        s.total_rate_limit, s.total_suspended = i("total_rate_limit"), i("total_suspended")
        s.total_transient, s.total_error     = i("total_transient"), i("total_error")
        s.total_input_tokens, s.total_output_tokens = i("total_input_tokens"), i("total_output_tokens")
        s.latency_sum, s.latency_count       = f("latency_sum", 0.0), i("latency_count")
        s.latency_min, s.latency_max         = f("latency_min", float("inf")), f("latency_max", 0.0)
        s.last_used_at                       = f("last_used_at", 0.0)
        return s
