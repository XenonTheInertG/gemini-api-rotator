"""
gemini_rotator.rotator — core key rotation engine.

Key states
----------
active        usable
cooling       rate-limited (key-wide, or per model) — skipped until the cooldown ends
circuit_open  tripped after N consecutive transient failures — short timeout
suspended     disabled by Google; persisted; re-probed on a schedule

Selection order for each request
--------------------------------
1. hard filters   suspended / cooling / circuit open / daily quota spent
2. soft filters   at max concurrency / over RPM or TPM ceiling
3. strategy       round_robin | least_used | lowest_latency | weighted | random
If nothing is fully free the request waits in a priority queue (see
``_acquire_slot``) instead of hammering a limited key.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import threading
import time
from typing import Callable, Dict, FrozenSet, List, Optional, Tuple

from gemini_rotator.adapters.memory import MemoryAdapter
from gemini_rotator.middleware import RotatorMiddleware
from gemini_rotator.models import (
    AllKeysExhausted,
    ErrorType,
    KeyState,
    KeyStats,
    KeyStatus,
    Priority,
    QueueTimeout,
    RateLimitKind,
    RotatorConfig,
    classify_error,
    classify_rate_limit,
    key_id,
    mask_key,
    parse_retry_after,
)
from gemini_rotator.quota import QuotaTracker
from gemini_rotator.strategies import select_key

logger = logging.getLogger(__name__)

_SOFT = ("concurrency", "rpm", "tpm")      # usable as a last resort
_MIN_POLL, _MAX_POLL = 0.01, 0.25


class GeminiAPIRotator(RotatorMiddleware):
    """
    Parameters
    ----------
    keys : list[str]
        Gemini API keys (duplicates removed). Keys from the same Google Cloud
        project share one quota — rotation only helps across *different* projects.
    config : RotatorConfig | None
    db : DBAdapter | None
        Persistence. Defaults to in-memory. Adapters only ever see hashed key ids.
    on_key_suspended / on_key_recovered : callable(key) | None
        Alert hooks.
    client_factory : callable(key) -> client | None
        Build the google-genai client for a key (default: ``genai.Client``).
        Useful for custom HTTP options, Vertex, or tests.
    """

    def __init__(
        self,
        keys: List[str],
        *,
        config:           Optional[RotatorConfig] = None,
        db                = None,
        on_key_suspended: Optional[Callable[[str], None]] = None,
        on_key_recovered: Optional[Callable[[str], None]] = None,
        client_factory:   Optional[Callable[[str], object]] = None,
    ) -> None:
        keys = [k.strip() for k in (keys or []) if k and k.strip()]
        if not keys:
            raise ValueError("At least one API key is required.")

        self.config = config or RotatorConfig()
        self._db    = db if db is not None else MemoryAdapter()

        self._keys: List[str] = list(dict.fromkeys(keys))
        self._lock            = threading.RLock()
        self._last_index      = -1
        self._kid:    Dict[str, str] = {k: key_id(k) for k in self._keys}
        self._by_kid: Dict[str, str] = {v: k for k, v in self._kid.items()}

        # rate-limit / health state (all in-memory; shared via the adapter if it supports it)
        self._cooling:            Dict[str, float]            = {}
        self._model_cooling:      Dict[Tuple[str, str], float] = {}
        self._suspended:          set                         = set()
        self._consecutive_limits: Dict[str, int]              = {}
        self._model_consec:       Dict[Tuple[str, str], int]  = {}
        self._transient_streak:   Dict[str, int]              = {}
        self._circuit_until:      Dict[str, float]            = {}

        # load accounting
        self._call_times:  Dict[str, list] = {}
        self._inflight:    Dict[str, int]  = {}
        self._unrecorded:  Dict[str, int]  = {}
        self._uses:        Dict[str, int]  = {}
        self._ewma:        Dict[str, float] = {}
        self._wrr:         Dict[str, float] = {}

        self._quota = QuotaTracker(self.config)

        # priority queue bookkeeping
        self._waiters: Dict[int, Tuple[int, float, FrozenSet[str]]] = {}
        self._ticket = itertools.count()

        self._on_suspended = on_key_suspended
        self._on_recovered = on_key_recovered
        self._client_factory = client_factory
        self._clients: Dict[str, object] = {}
        self._last_sync = 0.0
        self._recheck_thread: Optional[threading.Thread] = None
        self._recheck_stop = threading.Event()

        self._load_initial_state()

        active = len([k for k in self._keys if k not in self._suspended])
        logger.info(
            "[Rotator] Ready — %d key(s) (%d active, %d suspended) | strategy=%s | "
            "rpm_limit=%d | max_concurrent=%d",
            len(self._keys), active, len(self._suspended), self.config.strategy.value,
            self.config.rpm_per_key, self.config.max_concurrent_per_key)

    # ── Startup ───────────────────────────────────────────────────────────────

    def _load_initial_state(self) -> None:
        try:
            self._suspended = {self._by_kid[i] for i in self._db.get_suspended_keys()
                               if i in self._by_kid}
            if self._suspended:
                logger.info("[Rotator] %d suspended key(s) loaded from DB.", len(self._suspended))
        except Exception as exc:
            logger.warning("[Rotator] Could not load suspended keys: %s", exc)

        # Seed the latency estimate so `lowest_latency` works from the first request.
        try:
            for s in self._db.get_all_stats():
                k = self._by_kid.get(s.key)
                if k and s.avg_latency:
                    self._ewma[k] = s.avg_latency
        except Exception:
            pass

        self._sync_shared(time.time(), force=True)

    # ── Shared state (SQLite / Redis) ────────────────────────────────────────

    def _sync_shared(self, now: float, force: bool = False) -> None:
        if not hasattr(self._db, "get_cooldowns"):
            return
        if not force and now - self._last_sync < self.config.shared_sync_interval_seconds:
            return
        self._last_sync = now
        try:
            entries   = self._db.get_cooldowns()
            suspended = self._db.get_suspended_keys()
        except Exception as exc:
            logger.debug("[Rotator] shared-state sync failed: %s", exc)
            return

        key_level: Dict[str, float] = {}
        model_level: Dict[Tuple[str, str], float] = {}
        for (kid, model), until in entries.items():
            k = self._by_kid.get(kid)
            if k is None or until <= now:
                continue
            if model:
                model_level[(k, model)] = until
            else:
                key_level[k] = until
        self._cooling       = key_level
        self._model_cooling = model_level
        self._suspended     = {self._by_kid[i] for i in suspended if i in self._by_kid}

    def _kid_of(self, key: str) -> str:
        return self._kid.get(key) or key_id(key)

    def _db_record(self, key: str, event: str, latency: Optional[float] = None,
                   model: Optional[str] = None, input_tokens: int = 0,
                   output_tokens: int = 0) -> None:
        kw: dict = {"latency": latency, "model": model}
        if input_tokens or output_tokens:
            kw.update(input_tokens=input_tokens, output_tokens=output_tokens)
        try:
            self._db.record_request(self._kid_of(key), event, **kw)
        except Exception as exc:       # stats must never break live traffic
            logger.warning("[Rotator] DB write failed: %s", exc)

    def _publish_cooldown(self, key: str, model: Optional[str], until: float) -> None:
        setter = getattr(self._db, "set_cooldown", None)
        if setter:
            try:
                setter(self._kid_of(key), model or "", until)
            except Exception as exc:
                logger.warning("[Rotator] could not publish cooldown: %s", exc)

    # ── Eligibility + selection ──────────────────────────────────────────────

    def _calls_in_window(self, key: str, now: float) -> int:
        window = self.config.rpm_window_seconds
        times  = [t for t in self._call_times.get(key, []) if now - t < window]
        self._call_times[key] = times
        return len(times)

    def _check(self, key: str, model: Optional[str], now: float,
               est_tokens: int = 0) -> Tuple[str, float]:
        """Classify a key for a model: ``(status, wait_seconds)``; status 'ok' = free."""
        if key in self._suspended:
            return "suspended", float("inf")
        t = self._cooling.get(key, 0.0)
        if now < t:
            return "cooling", t - now
        if model:
            t = self._model_cooling.get((key, model), 0.0)
            if now < t:
                return "cooling", t - now
        t = self._circuit_until.get(key, 0.0)
        if now < t:
            return "circuit", t - now

        quota_reason, quota_wait = (None, 0.0)
        if model:
            quota_reason, quota_wait = self._quota.check(key, model, now, est_tokens)
            if quota_reason == "daily":
                return "daily", quota_wait

        if self._inflight.get(key, 0) >= self.config.max_concurrent_per_key:
            return "concurrency", 0.0
        if self._calls_in_window(key, now) >= self.config.rpm_per_key:
            oldest = min(self._call_times[key])
            return "rpm", max(0.0, oldest + self.config.rpm_window_seconds - now)
        if quota_reason:
            return quota_reason, quota_wait
        return "ok", 0.0

    def get_next_working_key(self, model: Optional[str] = None, *,
                             strict: bool = False, est_tokens: int = 0) -> Optional[str]:
        """
        Return the next usable key.

        Parameters
        ----------
        model : check per-model cooldowns and quotas for this model.
        strict : return None unless a key is *fully* free (no soft-limit or
            cooling fallback). Used for model fallback and the queue.
        est_tokens : estimated prompt tokens, for the TPM check.

        Non-strict fallback order: key at its concurrency limit → key over its
        RPM/TPM ceiling → key whose cooldown ends soonest → None (all suspended).
        """
        with self._lock:
            return self._pick(model, strict, est_tokens)

    def _pick(self, model: Optional[str], strict: bool, est_tokens: int) -> Optional[str]:
        now = time.time()
        self._sync_shared(now)
        n = len(self._keys)
        if n == 0:
            return None

        ok:   List[str] = []
        soft: List[Tuple[int, str]] = []
        hard: List[Tuple[float, str]] = []
        for offset in range(1, n + 1):
            key = self._keys[(self._last_index + offset) % n]
            status, wait = self._check(key, model, now, est_tokens)
            if status == "ok":
                ok.append(key)
            elif status in _SOFT:
                soft.append((_SOFT.index(status), key))
            elif status != "suspended":
                hard.append((wait, key))

        chosen: Optional[str] = None
        if ok:
            chosen = select_key(self, ok)
        elif not strict:
            if soft:
                soft.sort(key=lambda t: t[0])
                chosen = soft[0][1]
            elif hard:
                return min(hard, key=lambda t: t[0])[1]

        if chosen is not None:
            self._last_index = self._keys.index(chosen)
        return chosen

    # ── Reservation (concurrency + RPM accounting) ───────────────────────────

    def acquire(self, key: str, model: Optional[str] = None) -> None:
        """Reserve a slot for one in-flight request. Pair with ``release()`` in a finally."""
        with self._lock:
            now = time.time()
            self._inflight[key]   = self._inflight.get(key, 0) + 1
            self._unrecorded[key] = self._unrecorded.get(key, 0) + 1
            self._uses[key]       = self._uses.get(key, 0) + 1
            self._call_times.setdefault(key, []).append(now)
            if model:
                self._quota.reserve(key, model, now)

    def release(self, key: str) -> None:
        with self._lock:
            cur = max(0, self._inflight.get(key, 0) - 1)
            self._inflight[key] = cur
            # A reservation that never got an outcome must not outlive its request.
            if self._unrecorded.get(key, 0) > cur:
                self._unrecorded[key] = cur

    def _count_call(self, key: str) -> None:
        """Record a call for RPM purposes unless acquire() already did."""
        if self._unrecorded.get(key, 0) > 0:
            self._unrecorded[key] -= 1
            return
        now = time.time()
        bucket = self._call_times.setdefault(key, [])
        bucket.append(now)
        self._call_times[key] = [t for t in bucket if now - t < self.config.rpm_window_seconds]

    def _checkout(self, models: List[str], est_tokens: int) -> Optional[Tuple[str, str]]:
        """Atomically pick a (key, model) and reserve it. Caller holds the lock."""
        for model in models:
            key = self._pick(model, True, est_tokens)
            if key is not None:
                self.acquire(key, model)
                return key, model
        return None

    # ── Priority queue ───────────────────────────────────────────────────────

    def _effective_priority(self, entry, now_mono: float) -> float:
        priority, t0, _ = entry
        return priority - self.config.queue_aging_per_second * (now_mono - t0)

    def _is_my_turn(self, ticket: int) -> bool:
        """Only yield to waiters that want one of the same models and rank higher."""
        now_mono = time.monotonic()
        mine = self._waiters[ticket]
        my_rank = (self._effective_priority(mine, now_mono), ticket)
        for other, entry in self._waiters.items():
            if other != ticket and (entry[2] & mine[2]) \
                    and (self._effective_priority(entry, now_mono), other) < my_rank:
                return False
        return True

    def _wait_hint(self, models: List[str], est_tokens: int) -> Optional[float]:
        """Seconds until some key may serve one of ``models``; None if all keys are suspended."""
        now, best = time.time(), None
        for model in models:
            for key in self._keys:
                status, wait = self._check(key, model, now, est_tokens)
                if status == "suspended":
                    continue
                w = max(wait, _MIN_POLL) if status != "ok" else 0.0
                best = w if best is None else min(best, w)
        return best

    def time_until_available(self, models: Optional[List[str]] = None) -> Optional[float]:
        """Estimated seconds until a request could be served (0 = now, None = all suspended)."""
        with self._lock:
            return self._wait_hint(models or [None], 0)

    @property
    def queue_depth(self) -> int:
        """Requests currently waiting for a free key."""
        return len(self._waiters)

    async def _acquire_slot(self, models: List[str], priority: int = Priority.NORMAL,
                            est_tokens: int = 0,
                            timeout: Optional[float] = None) -> Tuple[str, str]:
        """
        Wait for a free key, honouring priority (lower value first, with aging
        so low-priority work cannot starve). Returns ``(key, model)`` already
        reserved — the caller must ``release(key)``.
        """
        ticket     = next(self._ticket)
        wait_limit = self.config.max_wait_seconds if timeout is None else timeout
        t0         = time.monotonic()
        deadline   = t0 + wait_limit
        with self._lock:
            self._waiters[ticket] = (int(priority), t0, frozenset(models))
        try:
            while True:
                with self._lock:
                    if self._is_my_turn(ticket):
                        got = self._checkout(models, est_tokens)
                        if got:
                            return got
                    hint = self._wait_hint(models, est_tokens)
                if hint is None:
                    raise AllKeysExhausted(
                        "All API keys are suspended. Check rotator.status() or run "
                        "revalidate_suspended_keys().")
                remaining = deadline - time.monotonic()
                if remaining <= 0 or hint > remaining:
                    raise QueueTimeout(
                        f"No API key available for {', '.join(models)}: next one frees up "
                        f"in ~{hint:.0f}s (max_wait_seconds={wait_limit:g}).")
                await asyncio.sleep(min(max(hint, _MIN_POLL), _MAX_POLL, remaining))
        finally:
            with self._lock:
                self._waiters.pop(ticket, None)

    # ── Outcome reporting ────────────────────────────────────────────────────

    def record_success(self, key: str, latency: Optional[float] = None,
                       model: Optional[str] = None, *,
                       input_tokens: int = 0, output_tokens: int = 0) -> None:
        """Call after a successful request."""
        with self._lock:
            self._consecutive_limits[key] = 0
            if model:
                self._model_consec.pop((key, model), None)
            self._transient_streak[key] = 0
            self._circuit_until.pop(key, None)
            self._count_call(key)
            if latency is not None and latency >= 0:
                a = self.config.ewma_alpha
                prev = self._ewma.get(key)
                self._ewma[key] = latency if prev is None else a * latency + (1 - a) * prev
            if model:
                self._quota.add_tokens(key, model, input_tokens + output_tokens, time.time())
        self._db_record(key, "success", latency, model, input_tokens, output_tokens)

    def mark_rate_limited(self, key: str, model: Optional[str] = None, *,
                          retry_after: Optional[float] = None, daily: bool = False) -> None:
        """
        Call on 429. With ``model`` the cooldown applies to that model only (Gemini
        quotas are per model); without it the whole key cools down.

        ``retry_after`` (seconds) overrides exponential backoff when
        ``respect_retry_after`` is on. ``daily=True`` blocks until the quota reset.
        """
        cfg = self.config
        with self._lock:
            now = time.time()
            if daily and model:
                until = self._quota.mark_daily_exhausted(key, model, now)
                self._model_cooling[(key, model)] = until
                msg = f"daily quota exhausted — blocked until reset ({until - now:.0f}s)"
            else:
                table = self._model_consec if model else self._consecutive_limits
                ck    = (key, model) if model else key
                hits  = table.get(ck, 0) + 1
                table[ck] = hits
                if retry_after is not None and cfg.respect_retry_after:
                    cooldown = min(max(float(retry_after), 1.0) + 0.5, cfg.cooldown_max_seconds)
                    why = f"server asked for {retry_after:g}s"
                else:
                    cooldown = min(cfg.cooldown_base_seconds * (2 ** (hits - 1)),
                                   cfg.cooldown_max_seconds)
                    why = f"hit #{hits}"
                until = now + cooldown
                if model:
                    self._model_cooling[(key, model)] = until
                else:
                    self._cooling[key] = until
                msg = f"{why} — cooling {cooldown:.0f}s"
            logger.warning("[Rotator] %s%s rate-limited: %s", mask_key(key),
                           f" [{model}]" if model else "", msg)
        self._publish_cooldown(key, model, until)
        self._db_record(key, "rate_limit", model=model)

    def mark_suspended(self, key: str, model: Optional[str] = None) -> None:
        """Call on 403 CONSUMER_SUSPENDED / PERMISSION_DENIED."""
        with self._lock:
            self._suspended.add(key)
            self._consecutive_limits.pop(key, None)
            remaining = len([k for k in self._keys if k not in self._suspended])
            logger.error("[Rotator] %s SUSPENDED. %d key(s) remaining.", mask_key(key), remaining)
        try:
            self._db.mark_key_suspended(self._kid_of(key))
        except Exception as exc:
            logger.warning("[Rotator] could not persist suspension: %s", exc)
        self._db_record(key, "suspended", model=model)
        if self._on_suspended:
            try:
                self._on_suspended(key)
            except Exception:
                logger.exception("on_key_suspended hook failed")

    def record_error(self, key: str, latency: Optional[float] = None,
                     model: Optional[str] = None) -> None:
        """Call on transient errors (5xx, timeouts). Repeated failures trip the circuit breaker."""
        cfg = self.config
        with self._lock:
            self._count_call(key)
            streak = self._transient_streak.get(key, 0) + 1
            self._transient_streak[key] = streak
            if cfg.circuit_breaker_threshold and streak >= cfg.circuit_breaker_threshold:
                cooldown = min(cfg.circuit_breaker_cooldown_seconds
                               * (2 ** (streak - cfg.circuit_breaker_threshold)),
                               cfg.circuit_breaker_max_seconds)
                self._circuit_until[key] = time.time() + cooldown
                logger.warning("[Rotator] %s circuit OPEN after %d consecutive failures — %ds timeout.",
                               mask_key(key), streak, cooldown)
        self._db_record(key, "transient", latency, model)

    def record_outcome(self, key: str, exc: Optional[BaseException] = None,
                       latency: Optional[float] = None, model: Optional[str] = None, *,
                       input_tokens: int = 0, output_tokens: int = 0) -> None:
        """Classify ``exc`` and call the right ``record_*`` / ``mark_*`` (None = success)."""
        if exc is None:
            self.record_success(key, latency, model,
                                input_tokens=input_tokens, output_tokens=output_tokens)
            return

        etype = classify_error(exc)
        if etype is ErrorType.RATE_LIMIT:
            self.mark_rate_limited(
                key, model, retry_after=parse_retry_after(exc),
                daily=classify_rate_limit(exc) is RateLimitKind.DAILY)
        elif etype is ErrorType.SUSPENDED:
            self.mark_suspended(key, model)
        elif etype is ErrorType.MODEL_ERROR:      # the model's fault, not the key's
            with self._lock:
                self._count_call(key)
            self._db_record(key, "error", latency, model)
        else:
            self.record_error(key, latency, model)

    # ── Clients ──────────────────────────────────────────────────────────────

    def _get_client(self, key: str):
        client = self._clients.get(key)
        if client is None:
            if self._client_factory is not None:
                client = self._client_factory(key)
            else:
                try:
                    import google.genai as genai
                except ImportError:
                    raise ImportError(
                        "google-genai is required to make API calls. "
                        'Install it: pip install "gemini-rotator[genai]"')
                client = genai.Client(api_key=key)
            self._clients[key] = client
        return client

    # ── Suspended-key recovery ───────────────────────────────────────────────

    async def revalidate_suspended_keys(self) -> int:
        """Probe every suspended key in parallel; returns how many recovered."""
        with self._lock:
            snapshot = list(self._suspended)
        if not snapshot:
            return 0

        logger.info("[Rotator] Recheck: probing %d suspended key(s)…", len(snapshot))
        loop    = asyncio.get_running_loop()
        results = await asyncio.gather(
            *(loop.run_in_executor(None, self._probe_key, k) for k in snapshot),
            return_exceptions=True)

        recovered = 0
        for key, ok in zip(snapshot, results):
            if ok is not True:
                continue
            with self._lock:
                self._suspended.discard(key)
                self._cooling.pop(key, None)
                self._consecutive_limits[key] = 0
            try:
                self._db.unmark_key_suspended(self._kid_of(key))
            except Exception as exc:
                logger.warning("[Rotator] could not clear suspension: %s", exc)
            recovered += 1
            logger.info("[Rotator] %s RECOVERED — rejoining rotation.", mask_key(key))
            if self._on_recovered:
                try:
                    self._on_recovered(key)
                except Exception:
                    logger.exception("on_key_recovered hook failed")

        logger.info("[Rotator] Recheck complete: %d/%d recovered.", recovered, len(snapshot))
        return recovered

    def _probe_key(self, key: str) -> bool:
        """Cheap live call. True = the key works (a 429 still proves the key is alive)."""
        cfg = self.config
        try:
            self._get_client(key).models.generate_content(
                model=cfg.recheck_model, contents=[cfg.recheck_prompt],
                config={"max_output_tokens": cfg.recheck_max_tokens})
            return True
        except Exception as exc:
            if classify_error(exc) is ErrorType.RATE_LIMIT:
                return True
            logger.debug("[Rotator] probe for %s failed: %s", mask_key(key), exc)
            return False

    def start_auto_recheck(self) -> None:
        """Re-probe suspended keys every ``recheck_interval_seconds`` in a background thread."""
        if self._recheck_thread and self._recheck_thread.is_alive():
            return
        self._recheck_stop.clear()

        def loop() -> None:
            while not self._recheck_stop.wait(self.config.recheck_interval_seconds):
                try:
                    asyncio.run(self.revalidate_suspended_keys())
                except Exception:
                    logger.exception("auto-recheck failed")

        self._recheck_thread = threading.Thread(target=loop, name="gemini-rotator-recheck", daemon=True)
        self._recheck_thread.start()

    def stop_auto_recheck(self) -> None:
        self._recheck_stop.set()

    # ── Observability ────────────────────────────────────────────────────────

    def _state_of(self, key: str, now: float) -> KeyState:
        if key in self._suspended:
            return KeyState.SUSPENDED
        if now < self._cooling.get(key, 0.0):
            return KeyState.COOLING
        if now < self._circuit_until.get(key, 0.0):
            return KeyState.CIRCUIT_OPEN
        return KeyState.ACTIVE

    def status(self) -> List[KeyStatus]:
        """Full per-key snapshot, including per-model quota usage."""
        now = time.time()
        out: List[KeyStatus] = []
        with self._lock:
            self._sync_shared(now)
            keys = list(self._keys)
        for key in keys:
            with self._lock:
                state  = self._state_of(key, now)
                cd     = max(self._cooling.get(key, 0.0), self._circuit_until.get(key, 0.0)) - now
                models: Dict[str, dict] = {}
                names = self._quota.models_for(key) | {m for (k, m) in self._model_cooling if k == key}
                for m in sorted(names):
                    u = self._quota.usage(key, m, now)
                    u["cooldown_remaining"] = round(max(0.0, self._model_cooling.get((key, m), 0.0) - now), 1)
                    models[m] = u
                consec, rpm = self._consecutive_limits.get(key, 0), self._calls_in_window(key, now)
                inflight, ewma = self._inflight.get(key, 0), self._ewma.get(key)
            try:
                stats = self._db.get_stats(self._kid_of(key))
            except Exception:
                stats = KeyStats(key=self._kid_of(key))
            out.append(KeyStatus(
                masked=mask_key(key), state=state, cooldown_remaining=max(0.0, cd),
                consecutive_limits=consec, rpm_used=rpm, rpm_limit=self.config.rpm_per_key,
                inflight=inflight, weight=float(self.config.weights.get(key, 1.0)),
                ewma_latency=ewma, models=models, stats=stats))
        return out

    def summary(self) -> str:
        now = time.time()
        with self._lock:
            self._sync_shared(now)
            states = [self._state_of(k, now) for k in self._keys]
        count = lambda s: states.count(s)
        line = (f"Keys: {len(states)} total | {count(KeyState.ACTIVE)} active | "
                f"{count(KeyState.COOLING)} cooling | {count(KeyState.SUSPENDED)} suspended")
        if count(KeyState.CIRCUIT_OPEN):
            line += f" | {count(KeyState.CIRCUIT_OPEN)} tripped"
        return line

    def export_stats(self) -> List[dict]:
        """Cumulative stats for all keys as JSON-serialisable dicts."""
        out = []
        for s in self._db.get_all_stats():
            d = s.to_dict()
            real = self._by_kid.get(s.key)
            d["masked"] = mask_key(real) if real else s.key
            out.append(d)
        return out

    # ── Key management ───────────────────────────────────────────────────────

    def add_key(self, key: str) -> bool:
        key = key.strip()
        with self._lock:
            if not key or key in self._keys:
                return False
            self._keys.append(key)
            self._kid[key] = key_id(key)
            self._by_kid[self._kid[key]] = key
        logger.info("[Rotator] Key added. Total: %d.", len(self._keys))
        return True

    def remove_key(self, key: str) -> bool:
        """Remove a key. Raises ValueError if it is the last one."""
        with self._lock:
            if key not in self._keys:
                return False
            if len(self._keys) == 1:
                raise ValueError("Cannot remove the last API key.")
            self._keys.remove(key)
            self._by_kid.pop(self._kid.pop(key, ""), None)
            self._suspended.discard(key)
            for table in (self._cooling, self._consecutive_limits, self._call_times, self._inflight,
                          self._unrecorded, self._uses, self._ewma, self._wrr,
                          self._transient_streak, self._circuit_until, self._clients):
                table.pop(key, None)
            for table in (self._model_cooling, self._model_consec):
                for k in [k for k in table if k[0] == key]:
                    del table[k]
            self._quota.remove_key(key)
            if self._last_index >= len(self._keys):
                self._last_index = -1
        logger.info("[Rotator] Key removed. Total: %d.", len(self._keys))
        return True

    def reset_cooldowns(self) -> None:
        """Clear every cooldown, backoff streak, circuit and daily block (also in shared storage)."""
        with self._lock:
            self._cooling.clear()
            self._model_cooling.clear()
            self._consecutive_limits.clear()
            self._model_consec.clear()
            self._transient_streak.clear()
            self._circuit_until.clear()
            self._quota.clear_blocks()
        clear = getattr(self._db, "clear_cooldowns", None)
        if clear:
            try:
                clear()
            except Exception as exc:
                logger.warning("[Rotator] could not clear shared cooldowns: %s", exc)
        logger.info("[Rotator] All cooldowns cleared.")

    def get_active_count(self) -> int:
        now = time.time()
        with self._lock:
            self._sync_shared(now)
            return sum(1 for k in self._keys if self._state_of(k, now) is KeyState.ACTIVE)

    def total_count(self) -> int:
        return len(self._keys)

    def __repr__(self) -> str:
        return (f"<GeminiAPIRotator total={len(self._keys)} active={self.get_active_count()} "
                f"strategy={self.config.strategy.value} rpm_limit={self.config.rpm_per_key}>")
