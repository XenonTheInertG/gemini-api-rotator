"""
gemini_rotator.quota — per-(key, model) quota tracking.

Gemini enforces limits per project *per model*, so a key can be out of Pro
quota while Flash is untouched. This tracker keeps rolling RPM / TPM windows
and a daily request counter that resets at midnight Pacific (Google's quota
reset time).
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Set, Tuple

from gemini_rotator.models import ModelLimits, RotatorConfig

WINDOW_SECONDS = 60.0

_tz = None


def _quota_tz():
    global _tz
    if _tz is None:
        try:
            from zoneinfo import ZoneInfo
            _tz = ZoneInfo("America/Los_Angeles")
        except Exception:          # tzdata missing (e.g. minimal Windows installs)
            _tz = timezone.utc
    return _tz


def day_stamp(now: Optional[float] = None) -> str:
    """Quota-day identifier (Pacific date)."""
    now = time.time() if now is None else now
    return datetime.fromtimestamp(now, _quota_tz()).strftime("%Y-%m-%d")


def next_daily_reset(now: Optional[float] = None) -> float:
    """Unix timestamp of the next midnight Pacific."""
    now = time.time() if now is None else now
    dt  = datetime.fromtimestamp(now, _quota_tz())
    nxt = (dt + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return nxt.timestamp()


class QuotaTracker:
    """Thread-safe per-(key, model) usage tracker."""

    def __init__(self, config: RotatorConfig) -> None:
        self._cfg  = config
        self._lock = threading.RLock()
        self._req:     Dict[Tuple[str, str], List[float]]            = {}
        self._tok:     Dict[Tuple[str, str], List[Tuple[float, int]]] = {}
        self._daily:   Dict[Tuple[str, str], Tuple[str, int]]        = {}
        self._blocked: Dict[Tuple[str, str], float]                  = {}

    # ── Limits ────────────────────────────────────────────────────────────

    def limits_for(self, model: str) -> ModelLimits:
        return self._cfg.model_limits.get(model) or self._cfg.default_model_limits

    # ── Internals ─────────────────────────────────────────────────────────

    def _recent_requests(self, key: str, model: str, now: float) -> List[float]:
        k = (key, model)
        r = [t for t in self._req.get(k, ()) if now - t < WINDOW_SECONDS]
        if r:
            self._req[k] = r
        else:
            self._req.pop(k, None)
        return r

    def _recent_tokens(self, key: str, model: str, now: float) -> List[Tuple[float, int]]:
        k = (key, model)
        t = [(ts, n) for ts, n in self._tok.get(k, ()) if now - ts < WINDOW_SECONDS]
        if t:
            self._tok[k] = t
        else:
            self._tok.pop(k, None)
        return t

    def _daily_count(self, key: str, model: str, now: float) -> int:
        stamp, count = self._daily.get((key, model), ("", 0))
        return count if stamp == day_stamp(now) else 0

    # ── Queries ───────────────────────────────────────────────────────────

    def check(self, key: str, model: str, now: float,
              est_tokens: int = 0) -> Tuple[Optional[str], float]:
        """
        Return ``(reason, wait_seconds)``; ``reason`` is None when the pair is free.
        Reasons: ``"daily"`` (hard), ``"rpm"`` and ``"tpm"`` (soft).
        """
        lim = self.limits_for(model)
        with self._lock:
            until = self._blocked.get((key, model), 0.0)
            if now < until:
                return "daily", until - now

            if lim.rpd is not None and self._daily_count(key, model, now) >= lim.rpd:
                return "daily", max(0.0, next_daily_reset(now) - now)

            if lim.rpm is not None:
                r = self._recent_requests(key, model, now)
                if len(r) >= lim.rpm:
                    return "rpm", max(0.0, r[0] + WINDOW_SECONDS - now)

            if lim.tpm is not None:
                toks = self._recent_tokens(key, model, now)
                used = sum(n for _, n in toks)
                # A single oversized request must still be allowed through when idle.
                if used > 0 and used + est_tokens > lim.tpm:
                    return "tpm", max(0.0, toks[0][0] + WINDOW_SECONDS - now)
        return None, 0.0

    def usage(self, key: str, model: str, now: float) -> dict:
        lim = self.limits_for(model)
        with self._lock:
            return {
                "rpm_used":          len(self._recent_requests(key, model, now)),
                "tpm_used":          sum(n for _, n in self._recent_tokens(key, model, now)),
                "rpd_used":          self._daily_count(key, model, now),
                "rpm_limit":         lim.rpm,
                "tpm_limit":         lim.tpm,
                "rpd_limit":         lim.rpd,
                "daily_blocked_for": max(0.0, self._blocked.get((key, model), 0.0) - now),
            }

    def models_for(self, key: str) -> Set[str]:
        with self._lock:
            names: Set[str] = set()
            for table in (self._req, self._tok, self._daily, self._blocked):
                names.update(m for (k, m) in table if k == key)
            return names

    # ── Updates ───────────────────────────────────────────────────────────

    def reserve(self, key: str, model: str, now: float) -> None:
        """Count one request (RPM window + daily counter) at dispatch time."""
        with self._lock:
            self._req.setdefault((key, model), []).append(now)
            stamp, count = self._daily.get((key, model), ("", 0))
            today = day_stamp(now)
            self._daily[(key, model)] = (today, count + 1 if stamp == today else 1)

    def add_tokens(self, key: str, model: str, n: int, now: float) -> None:
        if n <= 0:
            return
        with self._lock:
            self._tok.setdefault((key, model), []).append((now, n))

    def mark_daily_exhausted(self, key: str, model: str, now: float) -> float:
        """Block (key, model) until the next quota reset. Returns the reset time."""
        until = next_daily_reset(now)
        with self._lock:
            self._blocked[(key, model)] = until
        return until

    def clear_blocks(self) -> None:
        with self._lock:
            self._blocked.clear()

    def remove_key(self, key: str) -> None:
        with self._lock:
            for table in (self._req, self._tok, self._daily, self._blocked):
                for k in [k for k in table if k[0] == key]:
                    del table[k]
