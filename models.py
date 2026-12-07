"""
gemini_rotator.models — shared dataclasses, enums, config and error helpers.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import dataclass, field
from enum import Enum, IntEnum
from typing import Any, Dict, Optional


# ── Enums ─────────────────────────────────────────────────────────────────────

class KeyState(str, Enum):
    ACTIVE       = "active"
    COOLING      = "cooling"
    SUSPENDED    = "suspended"
    CIRCUIT_OPEN = "circuit_open"   # tripped by consecutive transient failures


class ErrorType(str, Enum):
    RATE_LIMIT  = "rate_limit"    # 429 RESOURCE_EXHAUSTED
    SUSPENDED   = "suspended"     # 401/403, CONSUMER_SUSPENDED, PERMISSION_DENIED
    TRANSIENT   = "transient"     # 5xx, timeouts, connection errors
    MODEL_ERROR = "model_error"   # 404 / model not found — try another model
    UNKNOWN     = "unknown"


class RateLimitKind(str, Enum):
    MINUTE  = "minute"
    DAILY   = "daily"
    UNKNOWN = "unknown"


class Strategy(str, Enum):
    ROUND_ROBIN    = "round_robin"
    LEAST_USED     = "least_used"
    LOWEST_LATENCY = "lowest_latency"
    WEIGHTED       = "weighted"
    RANDOM         = "random"


class Priority(IntEnum):
    """Lower value = served first when keys are saturated."""
    HIGH   = 0
    NORMAL = 5
    LOW    = 10


# ── Exceptions ────────────────────────────────────────────────────────────────

class AllKeysExhausted(RuntimeError):
    """No key can serve the request (all suspended, or none free in time)."""


class QueueTimeout(AllKeysExhausted):
    """A key did not become available within ``max_wait_seconds``."""


# ── Identity helpers ──────────────────────────────────────────────────────────

def key_id(key: str) -> str:
    """
    Stable, non-reversible identifier for a key.

    Databases only ever see this — raw API keys are never written to disk.
    """
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def mask_key(key: str) -> str:
    if len(key) <= 8:
        return "****"
    return f"{key[:4]}...{key[-8:]}"


# ── Stats / status models ─────────────────────────────────────────────────────

@dataclass
class KeyStats:
    """Cumulative stats for a single API key (keyed by ``key_id``)."""
    key:                 str
    total_requests:      int   = 0
    total_success:       int   = 0
    total_rate_limit:    int   = 0
    total_suspended:     int   = 0
    total_transient:     int   = 0
    total_error:         int   = 0
    total_input_tokens:  int   = 0
    total_output_tokens: int   = 0
    latency_sum:         float = 0.0
    latency_min:         float = float("inf")
    latency_max:         float = 0.0
    latency_count:       int   = 0
    last_used_at:        float = 0.0

    @property
    def success_rate(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return self.total_success / self.total_requests

    @property
    def avg_latency(self) -> Optional[float]:
        if self.latency_count == 0:
            return None
        return self.latency_sum / self.latency_count

    def to_dict(self) -> dict:
        return {
            "key":                 self.key,
            "total_requests":      self.total_requests,
            "total_success":       self.total_success,
            "total_rate_limit":    self.total_rate_limit,
            "total_suspended":     self.total_suspended,
            "total_transient":     self.total_transient,
            "total_error":         self.total_error,
            "total_input_tokens":  self.total_input_tokens,
            "total_output_tokens": self.total_output_tokens,
            "success_rate":        round(self.success_rate, 4),
            "avg_latency_ms":      round(self.avg_latency * 1000, 2) if self.avg_latency else None,
            "min_latency_ms":      round(self.latency_min * 1000, 2) if self.latency_count else None,
            "max_latency_ms":      round(self.latency_max * 1000, 2) if self.latency_count else None,
            "last_used_at":        self.last_used_at,
        }


@dataclass
class KeyStatus:
    """Point-in-time snapshot of a single key — returned by ``rotator.status()``."""
    masked:             str
    state:              KeyState
    cooldown_remaining: float          = 0.0
    consecutive_limits: int            = 0
    rpm_used:           int            = 0
    rpm_limit:          int            = 15
    inflight:           int            = 0
    weight:             float          = 1.0
    ewma_latency:       Optional[float] = None
    models:             Dict[str, dict] = field(default_factory=dict)
    stats:              KeyStats       = field(default_factory=lambda: KeyStats(key=""))

    def to_dict(self) -> dict:
        d = {
            "masked":             self.masked,
            "state":              self.state.value,
            "cooldown_remaining": round(self.cooldown_remaining, 1),
            "consecutive_limits": self.consecutive_limits,
            "rpm_used":           self.rpm_used,
            "rpm_limit":          self.rpm_limit,
            "inflight":           self.inflight,
            "weight":             self.weight,
            "ewma_latency_ms":    round(self.ewma_latency * 1000, 2) if self.ewma_latency else None,
            "models":             self.models,
        }
        d.update(self.stats.to_dict())
        return d


@dataclass
class ExecuteResult:
    """Returned by ``execute_ex()`` — the response plus who served it."""
    response:      Any
    model:         str
    key:           str          # masked
    latency:       float
    attempts:      int
    input_tokens:  int = 0
    output_tokens: int = 0

    @property
    def text(self) -> Optional[str]:
        try:
            return self.response.text
        except Exception:
            return None


# ── Config ────────────────────────────────────────────────────────────────────

@dataclass
class ModelLimits:
    """
    Per-model quota ceilings (per key). ``None`` = not enforced proactively.

    Gemini enforces limits per project per model, so Pro can be exhausted while
    Flash is still free. Check AI Studio for the limits that apply to your tier.
    """
    rpm: Optional[int] = None    # requests / minute
    tpm: Optional[int] = None    # tokens / minute
    rpd: Optional[int] = None    # requests / day (resets midnight Pacific)


@dataclass
class RotatorConfig:
    """Full configuration for GeminiAPIRotator. Override only what you need."""

    # Selection
    strategy:               Strategy = Strategy.ROUND_ROBIN
    weights:                Dict[str, float] = field(default_factory=dict)  # raw key -> weight
    ewma_alpha:             float = 0.3     # smoothing for lowest_latency
    latency_explore_ratio:  float = 0.05    # lowest_latency: chance to re-probe a random key

    # Rate-limit handling
    cooldown_base_seconds:  int   = 60
    cooldown_max_seconds:   int   = 30 * 60
    respect_retry_after:    bool  = True    # use the server's Retry-After / retryDelay
    rpm_per_key:            int   = 15      # key-level proactive ceiling (all models)
    rpm_window_seconds:     int   = 60

    # Per-model quotas
    model_limits:           Dict[str, ModelLimits] = field(default_factory=dict)
    default_model_limits:   ModelLimits = field(default_factory=ModelLimits)

    # Concurrency
    max_concurrent_per_key: int   = 5

    # Retry / timeouts
    max_retries:            int   = 3       # extra attempts for transient errors
    retry_delay_seconds:    float = 0.5
    request_timeout:        Optional[float] = None

    # Queue
    max_wait_seconds:       float = 30.0    # how long a request waits for a free key
    queue_aging_per_second: float = 0.1     # anti-starvation for low-priority waiters

    # Circuit breaker (consecutive transient failures per key); 0 disables
    circuit_breaker_threshold:        int = 5
    circuit_breaker_cooldown_seconds: int = 30
    circuit_breaker_max_seconds:      int = 300

    # Shared state (SQLite / Redis adapters)
    shared_sync_interval_seconds: float = 2.0

    # Suspended-key recheck
    recheck_interval_seconds: int = 6 * 60 * 60
    recheck_model:            str = "gemini-2.5-flash"
    recheck_prompt:           str = "ping"
    recheck_max_tokens:       int = 8

    def __post_init__(self) -> None:
        self.strategy = Strategy(self.strategy)
        if self.rpm_per_key < 1:
            raise ValueError("rpm_per_key must be >= 1")
        if self.max_concurrent_per_key < 1:
            raise ValueError("max_concurrent_per_key must be >= 1")
        if self.cooldown_base_seconds < 1:
            raise ValueError("cooldown_base_seconds must be >= 1")


# ── Error classification ──────────────────────────────────────────────────────

_SUSPEND_MARKERS = (
    "CONSUMER_SUSPENDED", "PERMISSION_DENIED", "API_KEY_INVALID",
    "API KEY NOT VALID", "API KEY EXPIRED", "SERVICE_DISABLED",
)
_TRANSIENT_MARKERS = (
    "UNAVAILABLE", "INTERNAL", "OVERLOADED", "DEADLINE_EXCEEDED",
    "TIMED OUT", "TIMEOUT", "CONNECTION RESET", "CONNECTION ERROR", "CONNECTERROR",
)


def _error_text(exc: BaseException) -> str:
    parts = [str(exc)]
    for attr in ("status", "message"):
        v = getattr(exc, attr, None)
        if isinstance(v, str):
            parts.append(v)
    details = getattr(exc, "details", None)
    if details is not None:
        parts.append(str(details))
    return " ".join(parts)


def _status_code(exc: BaseException) -> Optional[int]:
    candidates = [getattr(exc, "code", None), getattr(exc, "status_code", None),
                  getattr(getattr(exc, "response", None), "status_code", None)]
    for v in candidates:
        if isinstance(v, int) and not isinstance(v, bool) and 100 <= v <= 599:
            return v
    return None


def classify_error(exc: BaseException) -> ErrorType:
    """
    Map a google-genai (or HTTP) exception to an ErrorType.

    Uses the numeric status code when the exception exposes one, and falls back
    to the message text — so it does not depend on google-genai's class hierarchy.
    """
    text = _error_text(exc).upper()
    code = _status_code(exc)

    if code in (401, 403) or any(m in text for m in _SUSPEND_MARKERS):
        return ErrorType.SUSPENDED
    if (code == 429 or "RESOURCE_EXHAUSTED" in text or "QUOTA" in text
            or re.search(r"\b429\b", text)):
        return ErrorType.RATE_LIMIT
    if code == 404 or "NOT_FOUND" in text or "IS NOT FOUND" in text:
        return ErrorType.MODEL_ERROR
    if ((code is not None and code >= 500)
            or re.search(r"\b50[0234]\b", text)
            or any(m in text for m in _TRANSIENT_MARKERS)
            or isinstance(exc, (asyncio.TimeoutError, TimeoutError, ConnectionError))):
        return ErrorType.TRANSIENT
    return ErrorType.UNKNOWN


def classify_rate_limit(exc: BaseException) -> RateLimitKind:
    """Tell a per-minute 429 from a per-day quota exhaustion."""
    t = _error_text(exc).upper().replace(" ", "").replace("_", "")
    if "PERDAY" in t or "DAILY" in t:
        return RateLimitKind.DAILY
    if "PERMINUTE" in t:
        return RateLimitKind.MINUTE
    return RateLimitKind.UNKNOWN


_RETRY_PATTERNS = (
    re.compile(r"retryDelay\W{0,4}(\d+(?:\.\d+)?)\s*s", re.I),
    re.compile(r"retry[ _-]?after\W{0,4}(\d+(?:\.\d+)?)", re.I),
    re.compile(r"retry in\s+(\d+(?:\.\d+)?)\s*s", re.I),
)


def parse_retry_after(exc: BaseException) -> Optional[float]:
    """
    Extract the server-suggested wait (seconds) from an error, or None.

    Understands ``exc.retry_after``, a ``Retry-After`` response header, Gemini's
    ``retryDelay: "34s"`` detail, and "Please retry in 34.5s" messages.
    """
    v = getattr(exc, "retry_after", None)
    if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
        return float(v)

    headers = getattr(getattr(exc, "response", None), "headers", None)
    if headers is not None:
        try:
            raw = headers.get("retry-after") or headers.get("Retry-After")
            if raw is not None:
                return float(raw)
        except (TypeError, ValueError, AttributeError):
            pass

    text = _error_text(exc)
    for pat in _RETRY_PATTERNS:
        m = pat.search(text)
        if m:
            return float(m.group(1))
    return None
