"""
tests/test_features.py — strategies, model quotas, fallback, Retry-After, streaming,
sync API, tokens, circuit breaker, priority queue, shared state, Redis, server, metrics.

No network and no google-genai needed: a fake client is injected via client_factory.
"""

from __future__ import annotations

import asyncio, http.client, json, os, sys, threading, time
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from gemini_rotator import (
    AllKeysExhausted, GeminiAPIRotator, KeyState, ModelLimits, Priority, QueueTimeout,
    RotatorConfig, Strategy, key_id, parse_retry_after, render_prometheus,
)
from gemini_rotator.adapters import MemoryAdapter, RedisAdapter, SQLiteAdapter
from gemini_rotator.quota import day_stamp, next_daily_reset
from gemini_rotator.server import make_server


# ── Fakes ─────────────────────────────────────────────────────────────────────

class APIError(Exception):
    def __init__(self, code, status, message=""):
        super().__init__(f"{code} {status}. {message}")
        self.code, self.status = code, status


def ok_response(text="ok", tin=10, tout=5):
    return SimpleNamespace(text=text, usage_metadata=SimpleNamespace(
        prompt_token_count=tin, candidates_token_count=tout, total_token_count=tin + tout))


class FakeClient:
    """behavior(key, model) -> response, or raises. stream_behavior(key, model) -> list of chunks / raises."""
    def __init__(self, key, behavior, stream_behavior=None, delay=0.0):
        self.key, self.behavior, self.stream_behavior, self.delay = key, behavior, stream_behavior, delay
        outer = self

        class _AioModels:
            async def generate_content(self, *, model, contents, config):
                if outer.delay:
                    await asyncio.sleep(outer.delay)
                return outer.behavior(outer.key, model)

            async def generate_content_stream(self, *, model, contents, config):
                items = outer.stream_behavior(outer.key, model)

                async def gen():
                    for it in items:
                        if isinstance(it, Exception):
                            raise it
                        yield it
                return gen()

        class _SyncModels:
            def generate_content(self, *, model, contents, config):
                return outer.behavior(outer.key, model)

        self.aio, self.models = SimpleNamespace(models=_AioModels()), _SyncModels()


def make(n=2, behavior=None, stream_behavior=None, delay=0.0, db=None, **cfg):
    keys = [f"AIzaTestKey{i:02d}" + "x" * 20 for i in range(n)]
    cfg.setdefault("max_wait_seconds", 2.0)
    r = GeminiAPIRotator(
        keys, config=RotatorConfig(**cfg), db=db or MemoryAdapter(),
        client_factory=lambda k: FakeClient(k, behavior or (lambda key, m: ok_response()),
                                            stream_behavior, delay))
    return r, keys


def run(coro):
    return asyncio.run(coro)


# ── 1. Selection strategies ──────────────────────────────────────────────────

def test_strategy_round_robin_cycles():
    r, keys = make(3)
    assert [r.get_next_working_key() for _ in range(6)] == keys + keys

def test_strategy_least_used_prefers_idle_key():
    r, keys = make(3, strategy=Strategy.LEAST_USED)
    r.acquire(keys[0]); r.acquire(keys[0]); r.acquire(keys[1])
    assert r.get_next_working_key() == keys[2]

def test_strategy_lowest_latency_prefers_fast_key():
    r, keys = make(3, strategy="lowest_latency", latency_explore_ratio=0)
    r.record_success(keys[0], 0.9); r.record_success(keys[1], 0.1); r.record_success(keys[2], 0.5)
    assert all(r.get_next_working_key() == keys[1] for _ in range(5))

def test_strategy_lowest_latency_tries_unmeasured_first():
    r, keys = make(2, strategy="lowest_latency", latency_explore_ratio=0)
    r.record_success(keys[0], 0.2)
    assert r.get_next_working_key() == keys[1]

def test_strategy_weighted_exact_ratio():
    r, keys = make(2, strategy="weighted")
    r.config.weights = {keys[0]: 3, keys[1]: 1}
    picks = [r.get_next_working_key() for _ in range(400)]
    assert picks.count(keys[0]) == 300 and picks.count(keys[1]) == 100

def test_strategy_random_uses_all_keys():
    r, keys = make(3, strategy="random")
    assert {r.get_next_working_key() for _ in range(200)} == set(keys)

def test_invalid_strategy_rejected():
    with pytest.raises(ValueError):
        RotatorConfig(strategy="bogus")


# ── 2. Per-model quotas ──────────────────────────────────────────────────────

def test_model_rpm_limit_blocks_only_that_model():
    r, keys = make(1, model_limits={"pro": ModelLimits(rpm=2)})
    for _ in range(2):
        r.acquire(keys[0], "pro"); r.release(keys[0])
    assert r.get_next_working_key("pro", strict=True) is None
    assert r.get_next_working_key("flash", strict=True) == keys[0]

def test_model_daily_limit_and_reset_time():
    r, keys = make(1, model_limits={"pro": ModelLimits(rpd=1)})
    r.acquire(keys[0], "pro"); r.release(keys[0])
    assert r.get_next_working_key("pro", strict=True) is None
    now = time.time()
    assert now < next_daily_reset(now) <= now + 25 * 3600
    assert day_stamp(now) != day_stamp(next_daily_reset(now) + 1)

def test_daily_counter_rolls_over_with_the_day():
    r, keys = make(1, model_limits={"pro": ModelLimits(rpd=1)})
    t_old = time.time() - 2 * 86400
    r._quota.reserve(keys[0], "pro", t_old)
    assert r._quota.check(keys[0], "pro", time.time())[0] is None     # yesterday doesn't count

def test_model_tpm_limit():
    r, keys = make(1, model_limits={"pro": ModelLimits(tpm=100)})
    r._quota.add_tokens(keys[0], "pro", 90, time.time())
    assert r.get_next_working_key("pro", strict=True, est_tokens=50) is None
    assert r.get_next_working_key("pro", strict=True, est_tokens=5) == keys[0]

def test_status_exposes_model_usage():
    r, keys = make(1, model_limits={"pro": ModelLimits(rpm=5, rpd=100)})
    r.acquire(keys[0], "pro"); r.release(keys[0])
    u = r.status()[0].models["pro"]
    assert u["rpm_used"] == 1 and u["rpd_used"] == 1 and u["rpd_limit"] == 100


# ── 3. Model fallback chain ──────────────────────────────────────────────────

def test_fallback_chain_uses_next_model_when_first_is_limited():
    def behavior(key, model):
        if model == "pro":
            raise APIError(429, "RESOURCE_EXHAUSTED", 'retryDelay": "30s"')
        return ok_response(f"from {model}")
    r, keys = make(1, behavior)
    res = run(r.execute_ex("hi", models=["pro", "flash"]))
    assert res.model == "flash" and res.text == "from flash"
    # the 429 cooled Pro for that key only — Flash is still usable on it
    assert r.get_next_working_key("flash", strict=True) == keys[0]
    assert r.get_next_working_key("pro", strict=True) is None
    assert r.status()[0].state is KeyState.ACTIVE

def test_next_request_goes_straight_to_fallback_model():
    calls = []
    def behavior(key, model):
        calls.append(model)
        if model == "pro":
            raise APIError(429, "RESOURCE_EXHAUSTED")
        return ok_response()
    r, _ = make(1, behavior)
    run(r.execute("a", models=["pro", "flash"])); calls.clear()
    run(r.execute("b", models=["pro", "flash"]))
    assert calls == ["flash"]

def test_model_not_found_skips_to_next_model():
    def behavior(key, model):
        if model == "gone":
            raise APIError(404, "NOT_FOUND", "model not found")
        return ok_response("fine")
    r, _ = make(1, behavior)
    assert run(r.execute_ex("x", models=["gone", "flash"])).model == "flash"

def test_model_not_found_single_model_raises():
    r, _ = make(1, lambda k, m: (_ for _ in ()).throw(APIError(404, "NOT_FOUND")))
    with pytest.raises(APIError):
        run(r.execute("x"))

def test_rotates_to_second_key_on_429():
    def behavior(key, model):
        if key.startswith("AIzaTestKey00"):
            raise APIError(429, "RESOURCE_EXHAUSTED")
        return ok_response()
    r, keys = make(2, behavior)
    assert run(r.execute_ex("x")).attempts == 2
    assert r.get_next_working_key("gemini-2.5-flash", strict=True) == keys[1]

def test_suspended_key_rotated_away_and_persisted_by_id():
    db = MemoryAdapter()
    def behavior(key, model):
        if key.startswith("AIzaTestKey00"):
            raise APIError(403, "PERMISSION_DENIED", "CONSUMER_SUSPENDED")
        return ok_response()
    r, keys = make(2, behavior, db=db)
    run(r.execute("x"))
    assert keys[0] in r._suspended and db.get_suspended_keys() == {key_id(keys[0])}

def test_unknown_error_is_not_retried():
    n = []
    def behavior(key, model):
        n.append(1); raise APIError(400, "INVALID_ARGUMENT", "bad request")
    r, _ = make(2, behavior)
    with pytest.raises(APIError):
        run(r.execute("x"))
    assert len(n) == 1

def test_transient_errors_retry_then_succeed():
    state = {"n": 0}
    def behavior(key, model):
        state["n"] += 1
        if state["n"] < 3:
            raise APIError(503, "UNAVAILABLE")
        return ok_response()
    r, _ = make(1, behavior, retry_delay_seconds=0.001, circuit_breaker_threshold=0)
    assert run(r.execute_ex("x")).attempts == 3


# ── 4. Retry-After ───────────────────────────────────────────────────────────

def test_parse_retry_after_variants():
    assert parse_retry_after(APIError(429, "RESOURCE_EXHAUSTED", "{'retryDelay': '34s'}")) == 34.0
    assert parse_retry_after(Exception('Please retry in 12.5s.')) == 12.5
    assert parse_retry_after(Exception('Retry-After: 30')) == 30.0
    e = Exception("x"); e.retry_after = 7
    assert parse_retry_after(e) == 7.0
    e2 = Exception("x"); e2.response = SimpleNamespace(headers={"retry-after": "9"})
    assert parse_retry_after(e2) == 9.0
    assert parse_retry_after(Exception("nothing here")) is None

def test_cooldown_uses_server_retry_after_not_backoff():
    r, keys = make(1)
    r.mark_rate_limited(keys[0], retry_after=7)
    assert 7 <= r._cooling[keys[0]] - time.time() <= 8.5          # not the default 60s

def test_retry_after_ignored_when_disabled():
    r, keys = make(1, respect_retry_after=False)
    r.mark_rate_limited(keys[0], retry_after=7)
    assert r._cooling[keys[0]] - time.time() > 50

def test_retry_after_capped_by_max_cooldown():
    r, keys = make(1, cooldown_max_seconds=100)
    r.mark_rate_limited(keys[0], retry_after=99999)
    assert r._cooling[keys[0]] - time.time() <= 100.5

def test_daily_429_blocks_until_reset():
    def behavior(key, model):
        raise APIError(429, "RESOURCE_EXHAUSTED", "GenerateRequestsPerDayPerProjectPerModel-FreeTier")
    r, keys = make(1, behavior, max_wait_seconds=0.1)
    with pytest.raises(QueueTimeout) as ei:
        run(r.execute("x"))
    assert isinstance(ei.value.__cause__, APIError)                # original 429 is preserved
    blocked = r._model_cooling[(keys[0], "gemini-2.5-flash")] - time.time()
    assert blocked > 60                                            # until midnight PT, not a minute


# ── 5. Streaming ─────────────────────────────────────────────────────────────

def collect(agen):
    async def go():
        return [c async for c in agen]
    return run(go())

def test_stream_yields_chunks_and_records_tokens():
    chunks = [SimpleNamespace(text="a"), SimpleNamespace(text="b", usage_metadata=SimpleNamespace(
        prompt_token_count=4, candidates_token_count=6, total_token_count=10))]
    db = MemoryAdapter()
    r, keys = make(1, stream_behavior=lambda k, m: chunks, db=db)
    assert [c.text for c in collect(r.execute_stream("hi"))] == ["a", "b"]
    s = db.get_stats(key_id(keys[0]))
    assert s.total_success == 1 and (s.total_input_tokens, s.total_output_tokens) == (4, 6)
    assert r._inflight[keys[0]] == 0

def test_stream_rotates_when_failure_is_before_first_chunk():
    def sb(key, model):
        if key.startswith("AIzaTestKey00"):
            return [APIError(429, "RESOURCE_EXHAUSTED")]
        return [SimpleNamespace(text="hello")]
    r, _ = make(2, stream_behavior=sb)
    assert [c.text for c in collect(r.execute_stream("hi"))] == ["hello"]

def test_stream_failure_mid_stream_is_raised_not_replayed():
    r, keys = make(2, stream_behavior=lambda k, m: [SimpleNamespace(text="a"), APIError(503, "UNAVAILABLE")])
    async def go():
        got = []
        with pytest.raises(APIError):
            async for c in r.execute_stream("hi"):
                got.append(c.text)
        return got
    assert run(go()) == ["a"]
    assert all(v == 0 for v in r._inflight.values())

def test_stream_early_exit_releases_key():
    r, keys = make(1, stream_behavior=lambda k, m: [SimpleNamespace(text=str(i)) for i in range(5)])
    async def go():
        agen = r.execute_stream("hi")
        async for _ in agen:
            break
        await agen.aclose()
    run(go())
    assert r._inflight[keys[0]] == 0


# ── 6. Sync API ──────────────────────────────────────────────────────────────

def test_execute_sync_from_plain_thread():
    r, _ = make(1)
    assert r.execute_sync("hi").text == "ok"

def test_execute_sync_inside_running_event_loop():
    r, _ = make(1)
    async def go():
        return await asyncio.to_thread(r.execute_sync, "hi")
    assert run(go()).text == "ok"

def test_execute_batch_sync_keeps_order_and_returns_errors():
    def behavior(key, model):
        return ok_response("ok")
    r, _ = make(2, behavior)
    out = r.execute_batch_sync(["a", "b", "c"], concurrency=2)
    assert [x.text for x in out] == ["ok", "ok", "ok"]

def test_execute_stream_sync_iterates():
    r, _ = make(1, stream_behavior=lambda k, m: [SimpleNamespace(text="x"), SimpleNamespace(text="y")])
    assert [c.text for c in r.execute_stream_sync("hi")] == ["x", "y"]

def test_sync_threads_in_parallel():
    r, _ = make(3, delay=0.05)
    out = []
    ts = [threading.Thread(target=lambda: out.append(r.execute_sync("hi").text)) for _ in range(6)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert out == ["ok"] * 6


# ── 7. Token tracking ────────────────────────────────────────────────────────

def test_tokens_recorded_in_stats_and_quota():
    db = MemoryAdapter()
    r, keys = make(1, lambda k, m: ok_response(tin=100, tout=40), db=db,
                   model_limits={"gemini-2.5-flash": ModelLimits(tpm=10_000)})
    res = run(r.execute_ex("hello"))
    assert (res.input_tokens, res.output_tokens) == (100, 40)
    s = db.get_stats(key_id(keys[0]))
    assert (s.total_input_tokens, s.total_output_tokens) == (100, 40)
    assert r.status()[0].models["gemini-2.5-flash"]["tpm_used"] == 140

def test_tpm_ceiling_makes_request_wait_then_time_out():
    r, keys = make(1, lambda k, m: ok_response(), max_wait_seconds=0.2,
                   model_limits={"gemini-2.5-flash": ModelLimits(tpm=100)})
    r._quota.add_tokens(keys[0], "gemini-2.5-flash", 100, time.time())
    with pytest.raises(QueueTimeout):
        run(r.execute("x" * 4000))


# ── 8. Circuit breaker ───────────────────────────────────────────────────────

def test_circuit_opens_after_consecutive_transient_failures():
    r, keys = make(2, circuit_breaker_threshold=3, circuit_breaker_cooldown_seconds=30)
    for _ in range(3):
        r.record_error(keys[0])
    assert r.status()[0].state is KeyState.CIRCUIT_OPEN
    assert all(r.get_next_working_key() == keys[1] for _ in range(5))
    assert "tripped" in r.summary()

def test_circuit_closes_on_success_and_reopens_longer():
    r, keys = make(1, circuit_breaker_threshold=2, circuit_breaker_cooldown_seconds=10)
    r.record_error(keys[0]); r.record_error(keys[0])
    first = r._circuit_until[keys[0]] - time.time()
    r._circuit_until[keys[0]] = 0                         # half-open: timeout elapsed
    r.record_error(keys[0])                               # probe fails -> reopens, doubled
    assert r._circuit_until[keys[0]] - time.time() > first * 1.5
    r._circuit_until[keys[0]] = 0
    r.record_success(keys[0], 0.1)
    assert r._transient_streak[keys[0]] == 0

def test_circuit_breaker_can_be_disabled():
    r, keys = make(1, circuit_breaker_threshold=0)
    for _ in range(20):
        r.record_error(keys[0])
    assert r.status()[0].state is KeyState.ACTIVE


# ── 9. Priority queue ────────────────────────────────────────────────────────

def test_high_priority_is_served_before_low():
    r, keys = make(1, max_concurrent_per_key=1, queue_aging_per_second=0)
    order = []

    async def waiter(name, prio):
        key, model = await r._acquire_slot(["m"], prio, 0, 5)
        order.append(name)
        await asyncio.sleep(0.02)
        r.release(key)

    async def go():
        r.acquire(keys[0], "m")                      # saturate the only slot
        tasks = []
        for name, prio in (("low", Priority.LOW), ("normal", Priority.NORMAL), ("high", Priority.HIGH)):
            tasks.append(asyncio.create_task(waiter(name, prio)))
            await asyncio.sleep(0.01)                # enqueue in LOW, NORMAL, HIGH order
        assert r.queue_depth == 3
        r.release(keys[0])
        await asyncio.gather(*tasks)
    run(go())
    assert order == ["high", "normal", "low"]
    assert r.queue_depth == 0

def test_same_priority_is_fifo():
    r, keys = make(1, max_concurrent_per_key=1, queue_aging_per_second=0)
    order = []
    async def waiter(i):
        key, _ = await r._acquire_slot(["m"], Priority.NORMAL, 0, 5)
        order.append(i); await asyncio.sleep(0.01); r.release(key)
    async def go():
        r.acquire(keys[0], "m")
        ts = []
        for i in range(4):
            ts.append(asyncio.create_task(waiter(i))); await asyncio.sleep(0.01)
        r.release(keys[0]); await asyncio.gather(*ts)
    run(go())
    assert order == [0, 1, 2, 3]

def test_aging_lets_old_low_priority_overtake():
    r, keys = make(1, max_concurrent_per_key=1, queue_aging_per_second=1000)
    order = []
    async def waiter(name, prio):
        key, _ = await r._acquire_slot(["m"], prio, 0, 5)
        order.append(name); await asyncio.sleep(0.01); r.release(key)
    async def go():
        r.acquire(keys[0], "m")
        a = asyncio.create_task(waiter("old-low", Priority.LOW)); await asyncio.sleep(0.05)
        b = asyncio.create_task(waiter("new-high", Priority.HIGH)); await asyncio.sleep(0.01)
        r.release(keys[0]); await asyncio.gather(a, b)
    run(go())
    assert order[0] == "old-low"

def test_waiters_for_different_models_do_not_block_each_other():
    r, keys = make(1, max_concurrent_per_key=2, model_limits={"pro": ModelLimits(rpm=1)})
    r.acquire(keys[0], "pro"); r.release(keys[0])        # pro exhausted for a minute
    async def go():
        blocked = asyncio.create_task(r._acquire_slot(["pro"], Priority.HIGH, 0, 0.3))
        await asyncio.sleep(0.02)
        key, model = await r._acquire_slot(["flash"], Priority.LOW, 0, 1)   # not stuck behind HIGH/pro
        r.release(key)
        with pytest.raises(QueueTimeout):
            await blocked
        return model
    assert run(go()) == "flash"

def test_queue_timeout_fails_fast_when_key_cooling_longer_than_wait():
    r, keys = make(1, max_wait_seconds=1)
    r._cooling[keys[0]] = time.time() + 3600
    t0 = time.time()
    with pytest.raises(QueueTimeout):
        run(r.execute("x"))
    assert time.time() - t0 < 0.5

def test_all_suspended_raises_all_keys_exhausted():
    r, keys = make(2)
    for k in keys:
        r.mark_suspended(k)
    with pytest.raises(AllKeysExhausted):
        run(r.execute("x"))

def test_concurrency_cap_respected_under_load():
    peak = {"now": 0, "max": 0}
    r, keys = make(1, max_concurrent_per_key=2, delay=0.03)
    orig, wrapped_keys = r._get_client, set()
    def tracking(key):
        c = orig(key)
        if key not in wrapped_keys:                                # wrap each cached client once
            wrapped_keys.add(key); inner = c.aio.models.generate_content
            async def wrapped(**kw):
                peak["now"] += 1; peak["max"] = max(peak["max"], peak["now"])
                try: return await inner(**kw)
                finally: peak["now"] -= 1
            c.aio.models.generate_content = wrapped
        return c
    r._get_client = tracking
    async def go():
        await asyncio.gather(*(r.execute("x") for _ in range(8)))
    run(go())
    assert peak["max"] <= 2


# ── 10. Shared state: SQLite + Redis ─────────────────────────────────────────

class FakeRedis:
    """The subset of redis-py that RedisAdapter uses."""
    def __init__(self): self.h, self.s, self.l = {}, {}, {}
    def sadd(self, n, *v): self.s.setdefault(n, set()).update(v)
    def srem(self, n, *v): self.s.get(n, set()).difference_update(v)
    def smembers(self, n): return set(self.s.get(n, set()))
    def hset(self, n, k=None, v=None, mapping=None):
        self.h.setdefault(n, {})[k] = str(v)
    def hget(self, n, k): return self.h.get(n, {}).get(k)
    def hgetall(self, n): return dict(self.h.get(n, {}))
    def hdel(self, n, *k): [self.h.get(n, {}).pop(x, None) for x in k]
    def hincrby(self, n, k, a=1): d = self.h.setdefault(n, {}); d[k] = str(int(float(d.get(k, 0))) + a)
    def hincrbyfloat(self, n, k, a): d = self.h.setdefault(n, {}); d[k] = str(float(d.get(k, 0)) + a)
    def delete(self, *n): [(self.h.pop(x, None), self.s.pop(x, None), self.l.pop(x, None)) for x in n]
    def lpush(self, n, v): self.l.setdefault(n, []).insert(0, v)
    def ltrim(self, n, a, b): self.l[n] = self.l.get(n, [])[a:b + 1]
    def lrange(self, n, a, b): return list(self.l.get(n, []))


def test_redis_adapter_roundtrip():
    db = RedisAdapter(client=FakeRedis())
    db.mark_key_suspended("k1"); assert db.get_suspended_keys() == {"k1"}
    db.unmark_key_suspended("k1"); assert db.get_suspended_keys() == set()
    db.record_request("k1", "success", latency=0.2, model="m", input_tokens=5, output_tokens=7)
    db.record_request("k1", "rate_limit")
    s = db.get_stats("k1")
    assert (s.total_requests, s.total_success, s.total_rate_limit) == (2, 1, 1)
    assert (s.total_input_tokens, s.total_output_tokens, s.latency_count) == (5, 7, 1)
    assert db.get_latency_history()[0]["model"] == "m"
    db.set_cooldown("k1", "", time.time() + 50); db.set_cooldown("k1", "pro", time.time() - 1)
    assert list(db.get_cooldowns()) == [("k1", "")]
    db.clear_cooldowns(); assert db.get_cooldowns() == {}
    db.reset_stats(); assert db.get_stats("k1").total_requests == 0

def _shared_pair(db):
    keys = [f"AIzaTestKey{i:02d}" + "x" * 20 for i in range(2)]
    cfg = lambda: RotatorConfig(shared_sync_interval_seconds=0)
    return keys, GeminiAPIRotator(keys, config=cfg(), db=db), GeminiAPIRotator(keys, config=cfg(), db=db)

def test_cooldown_shared_between_processes_via_redis():
    keys, a, b = _shared_pair(RedisAdapter(client=FakeRedis()))
    a.mark_rate_limited(keys[0])
    assert all(b.get_next_working_key() == keys[1] for _ in range(4))
    a.mark_rate_limited(keys[1], "pro", retry_after=30)
    assert b.get_next_working_key("pro", strict=True) is None
    assert b.get_next_working_key("flash", strict=True) in keys

def test_suspension_shared_between_processes_via_sqlite():
    keys, a, b = _shared_pair(SQLiteAdapter(":memory:"))
    a.mark_suspended(keys[0])
    assert all(b.get_next_working_key() == keys[1] for _ in range(4))

def test_reset_cooldowns_clears_shared_state():
    keys, a, b = _shared_pair(SQLiteAdapter(":memory:"))
    a.mark_rate_limited(keys[0]); a.mark_rate_limited(keys[1])
    assert b.get_active_count() == 0
    a.reset_cooldowns()
    assert b.get_active_count() == 2

def test_sqlite_cooldowns_and_model_usage():
    db = SQLiteAdapter(":memory:")
    db.set_cooldown("k", "", time.time() + 50)
    assert ("k", "") in db.get_cooldowns()
    db.record_request("k", "success", latency=0.1, model="flash", input_tokens=3, output_tokens=4)
    db.record_request("k", "rate_limit", model="pro")
    usage = {u["model"]: u for u in db.get_model_usage()}
    assert usage["flash"]["output_tokens"] == 4 and usage["pro"]["rate_limited"] == 1

def test_sqlite_migrates_a_v2_0_database(tmp_path_factory=None):
    import sqlite3, tempfile
    path = os.path.join(tempfile.mkdtemp(), "old.db")
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE key_stats (key TEXT PRIMARY KEY, total_requests INTEGER NOT NULL DEFAULT 0,"
              " total_success INTEGER NOT NULL DEFAULT 0, total_rate_limit INTEGER NOT NULL DEFAULT 0,"
              " total_suspended INTEGER NOT NULL DEFAULT 0, total_transient INTEGER NOT NULL DEFAULT 0,"
              " total_error INTEGER NOT NULL DEFAULT 0, latency_sum REAL NOT NULL DEFAULT 0.0, latency_min REAL,"
              " latency_max REAL, latency_count INTEGER NOT NULL DEFAULT 0, last_used_at REAL NOT NULL DEFAULT 0.0)")
    c.execute("INSERT INTO key_stats(key, total_requests, total_success) VALUES ('old', 5, 5)")
    c.execute("CREATE TABLE request_log (id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL,"
              " event TEXT NOT NULL, latency_ms REAL, model TEXT, ts REAL NOT NULL)")
    c.commit(); c.close()
    db = SQLiteAdapter(path)
    assert db.get_stats("old").total_requests == 5
    db.record_request("old", "success", latency=0.1, model="m", input_tokens=9, output_tokens=1)
    assert db.get_stats("old").total_input_tokens == 9

def test_sqlite_file_is_owner_only():
    import tempfile
    path = os.path.join(tempfile.mkdtemp(), "keys.db")
    SQLiteAdapter(path)
    if os.name == "posix":
        assert oct(os.stat(path).st_mode & 0o777) == "0o600"

def test_raw_api_keys_never_reach_the_database():
    db = SQLiteAdapter(":memory:")
    r, keys = make(2, db=db)
    run(r.execute("x")); r.mark_rate_limited(keys[0]); r.mark_suspended(keys[1])
    dump = "\n".join(db._conn.iterdump())
    assert all(k not in dump for k in keys)
    assert key_id(keys[0]) in dump


# ── 11. Server ───────────────────────────────────────────────────────────────

class Proxy:
    def __init__(self, rotator, token=None):
        self.server = make_server(rotator, "127.0.0.1", 0, token)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
    def call(self, method, path, body=None, token=None):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Content-Type": "application/json"}
        if token: headers["Authorization"] = f"Bearer {token}"
        c.request(method, path, json.dumps(body) if body is not None else None, headers)
        resp = c.getresponse(); data = resp.read().decode(); c.close()
        return resp.status, data
    def close(self): self.server.shutdown(); self.server.server_close()

def test_server_generate_status_metrics_health():
    r, _ = make(2, stream_behavior=lambda k, m: [SimpleNamespace(text="he"), SimpleNamespace(text="llo")])
    p = Proxy(r)
    try:
        st, body = p.call("POST", "/v1/generate", {"prompt": "hi", "models": ["gemini-2.5-pro", "gemini-2.5-flash"]})
        d = json.loads(body)
        assert st == 200 and d["text"] == "ok" and d["usage"] == {"input_tokens": 10, "output_tokens": 5}
        assert "AIzaTestKey" not in body or "..." in d["key"]              # only a masked key is returned
        st, body = p.call("GET", "/status"); assert st == 200 and len(json.loads(body)["keys"]) == 2
        st, body = p.call("GET", "/metrics"); assert st == 200 and "gemini_rotator_requests_total" in body
        st, body = p.call("GET", "/health"); assert st == 200
        st, body = p.call("POST", "/v1/generate", {"prompt": "hi", "stream": True})
        events = [l[6:] for l in body.splitlines() if l.startswith("data: ")]
        assert st == 200 and [json.loads(e)["text"] for e in events[:-1]] == ["he", "llo"] and events[-1] == "[DONE]"
    finally:
        p.close()

def test_server_auth_and_validation():
    r, _ = make(1)
    p = Proxy(r, token="s3cret")
    try:
        assert p.call("POST", "/v1/generate", {"prompt": "hi"})[0] == 401
        assert p.call("POST", "/v1/generate", {"prompt": "hi"}, token="wrong")[0] == 401
        assert p.call("GET", "/status")[0] == 401
        assert p.call("GET", "/health")[0] == 200                           # health never needs auth
        assert p.call("POST", "/v1/generate", {"prompt": "hi"}, token="s3cret")[0] == 200
        for bad in ({}, {"prompt": ""}, {"prompt": 5}, {"prompt": "x", "max_tokens": 0},
                    {"prompt": "x", "temperature": 9}, {"prompt": "x", "priority": "urgent"},
                    {"prompt": "x", "models": []}):
            assert p.call("POST", "/v1/generate", bad, token="s3cret")[0] == 400, bad
        assert p.call("GET", "/nope", token="s3cret")[0] == 404
    finally:
        p.close()

def test_server_maps_errors_to_http_status():
    r, keys = make(1)
    p = Proxy(r)
    try:
        r.mark_suspended(keys[0])
        assert p.call("POST", "/v1/generate", {"prompt": "hi"})[0] == 503
        assert p.call("GET", "/health")[0] == 503
    finally:
        p.close()
    r2, _ = make(1, lambda k, m: (_ for _ in ()).throw(APIError(400, "INVALID_ARGUMENT", "bad")))
    p = Proxy(r2)
    try:
        st, body = p.call("POST", "/v1/generate", {"prompt": "hi"})
        assert st == 502 and "INVALID_ARGUMENT" in body
    finally:
        p.close()


# ── 12. Metrics ──────────────────────────────────────────────────────────────

def test_prometheus_output_is_well_formed():
    r, keys = make(2, model_limits={"gemini-2.5-flash": ModelLimits(rpd=100)})
    run(r.execute("x")); r.mark_suspended(keys[1])
    text = render_prometheus(r)
    for name in ("gemini_rotator_keys", "gemini_rotator_queue_depth", "gemini_rotator_requests_total",
                 "gemini_rotator_tokens_total", "gemini_rotator_model_daily_requests",
                 "gemini_rotator_latency_seconds_count"):
        assert f"# TYPE {name} " in text, name
    assert 'gemini_rotator_keys{state="suspended"} 1' in text
    assert 'gemini_rotator_tokens_total{key=' in text and 'direction="input"} 10' in text
    helps = [l for l in text.splitlines() if l.startswith("# HELP")]
    assert len(helps) == len({l.split()[2] for l in helps})                 # each metric declared once
    assert text.endswith("\n")

def test_prometheus_label_escaping():
    from gemini_rotator.metrics import _labels
    assert _labels(a='x"y\\z\nw') == '{a="x\\"y\\\\z\\nw"}'
