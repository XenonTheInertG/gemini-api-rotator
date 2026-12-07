"""
gemini_rotator.middleware — the high-level request API (mixed into GeminiAPIRotator).

    response = await rotator.execute("hello")
    response = await rotator.execute("hello", models=["gemini-2.5-pro", "gemini-2.5-flash"])
    async for chunk in rotator.execute_stream("write a story"): ...
    response = rotator.execute_sync("hello")          # no asyncio needed

Each call handles key selection, queueing by priority, timing, error
classification, retry with key/model switching, token accounting and stats.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import queue
import random
import threading
import time
from typing import Any, AsyncIterator, Iterator, List, Optional, Sequence, Union

from gemini_rotator.models import (
    AllKeysExhausted,
    ErrorType,
    ExecuteResult,
    Priority,
    classify_error,
    mask_key,
)

logger = logging.getLogger(__name__)

DEFAULT_MODEL = "gemini-2.5-flash"
Prompt = Union[str, list]


# ── Helpers ───────────────────────────────────────────────────────────────────

def extract_usage(response: Any) -> tuple[int, int]:
    """(input_tokens, output_tokens) from a response's ``usage_metadata``; (0, 0) if absent."""
    um = getattr(response, "usage_metadata", None)
    if um is None:
        return 0, 0

    def num(name: str) -> int:
        v = getattr(um, name, 0)
        return int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else 0

    tin, total = num("prompt_token_count"), num("total_token_count")
    out = num("candidates_token_count") + num("thoughts_token_count")
    if not out:
        out = max(0, total - tin)
    return tin, out


def _estimate_tokens(prompt: Prompt) -> int:
    """Rough prompt size (≈4 chars/token) used only for the proactive TPM check."""
    if isinstance(prompt, str):
        return len(prompt) // 4 + 1
    return sum(len(p) // 4 + 1 for p in prompt if isinstance(p, str))


class _SyncRunner:
    """One shared background event loop so sync callers never touch asyncio."""

    _lock   = threading.Lock()
    _loop:   Optional[asyncio.AbstractEventLoop] = None
    _thread: Optional[threading.Thread] = None

    @classmethod
    def loop(cls) -> asyncio.AbstractEventLoop:
        with cls._lock:
            if cls._loop is None or not cls._thread or not cls._thread.is_alive():
                cls._loop = asyncio.new_event_loop()
                cls._thread = threading.Thread(target=cls._loop.run_forever,
                                               name="gemini-rotator-sync", daemon=True)
                cls._thread.start()
            return cls._loop

    @classmethod
    def run(cls, coro, timeout: Optional[float] = None):
        loop = cls.loop()
        if threading.current_thread() is cls._thread:
            coro.close()
            raise RuntimeError("Sync methods cannot be called from the rotator's own loop; "
                               "use the async API (await rotator.execute(...)).")
        return asyncio.run_coroutine_threadsafe(coro, loop).result(timeout)


# ── Mixin ─────────────────────────────────────────────────────────────────────

class RotatorMiddleware:
    """Adds execute*/stream/sync methods. Mixed into ``GeminiAPIRotator``."""

    # ── Request building ─────────────────────────────────────────────────

    @staticmethod
    def _build_config(max_tokens: int, temperature: Optional[float],
                      system: Optional[str], extra_config: Optional[dict]) -> dict:
        cfg: dict = {"max_output_tokens": max_tokens}
        if temperature is not None:
            cfg["temperature"] = temperature
        if system is not None:
            cfg["system_instruction"] = system
        if extra_config:
            cfg.update(extra_config)
        return cfg

    @staticmethod
    def _model_order(model: str, models: Optional[Sequence[str]]) -> List[str]:
        order = list(dict.fromkeys(models)) if models else [model]
        if not order:
            raise ValueError("models must not be empty")
        return order

    def _max_attempts(self) -> int:
        return self.config.max_retries + len(self._keys)

    async def _slot_or_raise(self, order, priority, est, timeout, last_exc):
        """Wait for a key; if none can serve after an earlier failure, keep that failure as __cause__."""
        try:
            return await self._acquire_slot(order, priority, est, timeout)
        except AllKeysExhausted as exc:
            if last_exc is not None:
                raise exc from last_exc
            raise

    async def _transient_backoff(self, failures: int) -> None:
        base = self.config.retry_delay_seconds * (2 ** max(0, failures - 1))
        await asyncio.sleep(min(base, 10.0) * random.uniform(0.5, 1.0))

    # ── execute ──────────────────────────────────────────────────────────

    async def execute_ex(
        self,
        prompt:       Prompt,
        *,
        model:        str = DEFAULT_MODEL,
        models:       Optional[Sequence[str]] = None,
        max_tokens:   int = 1024,
        temperature:  Optional[float] = None,
        system:       Optional[str] = None,
        extra_config: Optional[dict] = None,
        priority:     int = Priority.NORMAL,
        timeout:      Optional[float] = None,
    ) -> ExecuteResult:
        """
        Like ``execute()`` but returns an ``ExecuteResult`` (response + which
        model/key served it, latency, attempts, token usage).

        Parameters
        ----------
        model / models : a single model, or an ordered fallback chain. The first
            model that has a free key is used; if every key is limited for it
            the next model is tried.
        priority : ``Priority.HIGH`` / ``NORMAL`` / ``LOW`` (or any int; lower
            is served first when keys are saturated).
        timeout : max seconds to wait for a free key (default: ``max_wait_seconds``).

        Raises
        ------
        AllKeysExhausted / QueueTimeout
            No key could serve the request.
        Exception
            The last API error once retries are exhausted, or an unrecoverable one.
        """
        cfg      = self.config
        order    = self._model_order(model, models)
        contents = prompt if isinstance(prompt, list) else [prompt]
        gen_cfg  = self._build_config(max_tokens, temperature, system, extra_config)
        est      = _estimate_tokens(prompt)
        max_attempts, last_exc, transient_failures = self._max_attempts(), None, 0

        for attempt in range(1, max_attempts + 1):
            key, m = await self._slot_or_raise(order, priority, est, timeout, last_exc)
            t0 = time.perf_counter()
            try:
                call = self._get_client(key).aio.models.generate_content(
                    model=m, contents=contents, config=gen_cfg)
                response = await (asyncio.wait_for(call, cfg.request_timeout)
                                  if cfg.request_timeout else call)
                latency  = time.perf_counter() - t0
                tin, tout = extract_usage(response)
                self.record_success(key, latency, m, input_tokens=tin, output_tokens=tout)
                return ExecuteResult(response, m, mask_key(key), latency, attempt, tin, tout)

            except asyncio.CancelledError:
                raise                       # caller gave up — not the key's fault
            except Exception as exc:
                last_exc = exc
                etype    = classify_error(exc)
                self.record_outcome(key, exc=exc, latency=time.perf_counter() - t0, model=m)

                if etype in (ErrorType.RATE_LIMIT, ErrorType.SUSPENDED):
                    continue                # switch key immediately, no sleeping
                if etype is ErrorType.MODEL_ERROR:
                    order.remove(m)
                    if not order:
                        raise
                    continue
                if etype is ErrorType.TRANSIENT:
                    if len(order) > 1:      # likely model-wide trouble: try the next model first
                        order.remove(m)
                        order.append(m)
                    transient_failures += 1
                    if attempt < max_attempts:
                        await self._transient_backoff(transient_failures)
                    continue
                raise                       # unknown / non-retryable (e.g. 400 bad request)
            finally:
                self.release(key)

        raise last_exc  # type: ignore[misc]

    async def execute(self, prompt: Prompt, **kwargs) -> Any:
        """Run a request with rotation, retry and fallback. Returns the raw response (``.text``)."""
        return (await self.execute_ex(prompt, **kwargs)).response

    async def execute_batch(
        self,
        prompts:     List[Prompt],
        *,
        concurrency: int = 5,
        **kwargs,
    ) -> List[Any]:
        """
        Run many prompts concurrently (at most ``concurrency`` in flight).
        Results keep input order; failures are returned as Exception instances.
        """
        sem     = asyncio.Semaphore(concurrency)
        results: List[Any] = [None] * len(prompts)

        async def one(i: int, p: Prompt) -> None:
            async with sem:
                try:
                    results[i] = await self.execute(p, **kwargs)
                except Exception as exc:
                    results[i] = exc

        await asyncio.gather(*(one(i, p) for i, p in enumerate(prompts)))
        return results

    # ── streaming ────────────────────────────────────────────────────────

    async def execute_stream(
        self,
        prompt:       Prompt,
        *,
        model:        str = DEFAULT_MODEL,
        models:       Optional[Sequence[str]] = None,
        max_tokens:   int = 1024,
        temperature:  Optional[float] = None,
        system:       Optional[str] = None,
        extra_config: Optional[dict] = None,
        priority:     int = Priority.NORMAL,
        timeout:      Optional[float] = None,
    ) -> AsyncIterator[Any]:
        """
        Stream response chunks::

            async for chunk in rotator.execute_stream("Tell me a story"):
                print(chunk.text, end="")

        If a key fails *before the first chunk*, the request transparently moves
        to another key/model. Once output has started it cannot be replayed, so
        a mid-stream failure is recorded and re-raised.
        """
        cfg      = self.config
        order    = self._model_order(model, models)
        contents = prompt if isinstance(prompt, list) else [prompt]
        gen_cfg  = self._build_config(max_tokens, temperature, system, extra_config)
        est      = _estimate_tokens(prompt)
        max_attempts, last_exc, transient_failures = self._max_attempts(), None, 0

        for attempt in range(1, max_attempts + 1):
            key, m   = await self._slot_or_raise(order, priority, est, timeout, last_exc)
            t0       = time.perf_counter()
            started  = recorded = False
            last_chunk = None
            try:
                stream = self._get_client(key).aio.models.generate_content_stream(
                    model=m, contents=contents, config=gen_cfg)
                if inspect.isawaitable(stream):
                    stream = await stream
                async for chunk in stream:
                    started, last_chunk = True, chunk
                    yield chunk
                tin, tout = extract_usage(last_chunk)
                self.record_success(key, time.perf_counter() - t0, m,
                                    input_tokens=tin, output_tokens=tout)
                recorded = True
                return

            except Exception as exc:
                recorded = True
                last_exc = exc
                etype    = classify_error(exc)
                self.record_outcome(key, exc=exc, latency=time.perf_counter() - t0, model=m)
                if started:
                    raise                   # cannot replay a partially delivered stream

                if etype in (ErrorType.RATE_LIMIT, ErrorType.SUSPENDED):
                    continue
                if etype is ErrorType.MODEL_ERROR:
                    order.remove(m)
                    if not order:
                        raise
                    continue
                if etype is ErrorType.TRANSIENT:
                    if len(order) > 1:
                        order.remove(m)
                        order.append(m)
                    transient_failures += 1
                    if attempt < max_attempts:
                        await self._transient_backoff(transient_failures)
                    continue
                raise
            finally:
                if not recorded and started:   # consumer stopped early / cancelled mid-stream
                    tin, tout = extract_usage(last_chunk)
                    self.record_success(key, time.perf_counter() - t0, m,
                                        input_tokens=tin, output_tokens=tout)
                self.release(key)

        raise last_exc  # type: ignore[misc]

    # ── sync API ─────────────────────────────────────────────────────────

    def execute_ex_sync(self, prompt: Prompt, **kwargs) -> ExecuteResult:
        """Blocking ``execute_ex`` — safe from any thread, with or without a running event loop."""
        return _SyncRunner.run(self.execute_ex(prompt, **kwargs))

    def execute_sync(self, prompt: Prompt, **kwargs) -> Any:
        """Blocking ``execute`` for scripts, Flask/Django views, cron jobs, notebooks."""
        return _SyncRunner.run(self.execute(prompt, **kwargs))

    def execute_batch_sync(self, prompts: List[Prompt], **kwargs) -> List[Any]:
        return _SyncRunner.run(self.execute_batch(prompts, **kwargs))

    def execute_stream_sync(self, prompt: Prompt, **kwargs) -> Iterator[Any]:
        """Blocking iterator over stream chunks."""
        q: "queue.Queue" = queue.Queue()      # unbounded: never blocks the loop thread
        done = object()
        loop = _SyncRunner.loop()

        async def pump() -> None:
            try:
                async for chunk in self.execute_stream(prompt, **kwargs):
                    q.put(chunk)
            except BaseException as exc:            # noqa: BLE001 — forwarded to the consumer
                q.put(exc)
            else:
                q.put(done)

        fut = asyncio.run_coroutine_threadsafe(pump(), loop)
        try:
            while True:
                item = q.get()
                if item is done:
                    return
                if isinstance(item, BaseException):
                    raise item
                yield item
        finally:
            fut.cancel()
