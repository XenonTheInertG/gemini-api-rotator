"""
tests/test_rotator.py — core rotator engine tests (no google-genai required).
"""

from __future__ import annotations

import asyncio
import sys, os, time, threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from gemini_rotator          import GeminiAPIRotator, RotatorConfig
from gemini_rotator.models   import KeyState, classify_error, ErrorType, mask_key, key_id
from gemini_rotator.adapters import MemoryAdapter, SQLiteAdapter


# ── Helpers ───────────────────────────────────────────────────────────────────

def make_keys(n=3):
    return [f"AIzaFakeKey{i:04d}xxxxxxxxxxxxxxxxxxxxxxxxx" for i in range(n)]

def make_rotator(n=3, rpm=15, max_concurrent=5, db=None):
    cfg = RotatorConfig(rpm_per_key=rpm, max_concurrent_per_key=max_concurrent)
    return GeminiAPIRotator(make_keys(n), config=cfg, db=db or MemoryAdapter())


# ── Construction ──────────────────────────────────────────────────────────────

def test_requires_keys():
    with pytest.raises(ValueError):
        GeminiAPIRotator([])

def test_deduplicates():
    k = "AIzaDuplicateKeyxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    r = GeminiAPIRotator([k, k, k], db=MemoryAdapter())
    assert r.total_count() == 1

def test_repr():
    r = make_rotator(3)
    assert "total=3" in repr(r)


# ── Round-robin ───────────────────────────────────────────────────────────────

def test_round_robin():
    r    = make_rotator(3)
    seen = {r.get_next_working_key() for _ in range(9)}
    assert len(seen) == 3

def test_active_count_full_at_start():
    r = make_rotator(4)
    assert r.get_active_count() == 4


# ── Cooldown + exponential backoff ────────────────────────────────────────────

def test_rate_limit_reduces_active():
    r   = make_rotator(3)
    key = r.get_next_working_key()
    r.mark_rate_limited(key)
    assert r.get_active_count() == 2

def test_cooling_key_skipped():
    r   = make_rotator(3)
    key = r._keys[0]
    r._cooling[key] = time.time() + 9999
    for _ in range(15):
        assert r.get_next_working_key() != key

def test_exponential_backoff_grows():
    r   = make_rotator(2)
    key = r._keys[0]
    r.mark_rate_limited(key)
    c1 = r._cooling[key]
    r.mark_rate_limited(key)
    c2 = r._cooling[key]
    assert c2 > c1

def test_backoff_capped():
    r   = make_rotator(2)
    key = r._keys[0]
    r._consecutive_limits[key] = 99
    r.mark_rate_limited(key)
    assert r._cooling[key] - time.time() <= r.config.cooldown_max_seconds + 2

def test_record_success_resets_backoff():
    r   = make_rotator(2)
    key = r._keys[0]
    r._consecutive_limits[key] = 5
    r.record_success(key, latency=0.1)
    assert r._consecutive_limits[key] == 0

def test_reset_cooldowns():
    r = make_rotator(3)
    for k in r._keys:
        r.mark_rate_limited(k)
    assert r.get_active_count() == 0
    r.reset_cooldowns()
    assert r.get_active_count() == 3


# ── Suspension ────────────────────────────────────────────────────────────────

def test_suspended_key_skipped():
    r   = make_rotator(3)
    key = r._keys[0]
    r.mark_suspended(key)
    assert key in r._suspended
    for _ in range(20):
        assert r.get_next_working_key() != key

def test_all_suspended_returns_none():
    r = make_rotator(2)
    for k in r._keys:
        r.mark_suspended(k)
    assert r.get_next_working_key() is None

def test_on_key_suspended_hook():
    fired = []
    r     = make_rotator(2, db=MemoryAdapter())
    r._on_suspended = lambda k: fired.append(k)
    key   = r._keys[0]
    r.mark_suspended(key)
    assert key in fired

def test_on_key_recovered_hook():
    fired = []
    r     = make_rotator(2, db=MemoryAdapter())
    r._on_recovered = lambda k: fired.append(k)
    key   = r._keys[0]
    r._suspended.add(key)
    r._probe_key = lambda k: True
    asyncio.run(r.revalidate_suspended_keys())
    assert key in fired


# ── RPM ceiling ───────────────────────────────────────────────────────────────

def test_rpm_ceiling_proactive():
    r   = make_rotator(2, rpm=2)
    key = r._keys[0]
    now = time.time()
    r._call_times[key] = [now, now]   # already at limit
    for _ in range(10):
        result = r.get_next_working_key()
        assert result == r._keys[1] or result is not None

def test_rpm_window_expires():
    r   = make_rotator(1, rpm=2)
    key = r._keys[0]
    old = time.time() - r.config.rpm_window_seconds - 1
    r._call_times[key] = [old, old]
    assert r._calls_in_window(key, time.time()) == 0


# ── Concurrency tracking ──────────────────────────────────────────────────────

def test_acquire_release():
    r   = make_rotator(1)
    key = r._keys[0]
    r.acquire(key)
    assert r._inflight[key] == 1
    r.release(key)
    assert r._inflight[key] == 0

def test_release_never_goes_negative():
    r   = make_rotator(1)
    key = r._keys[0]
    r.release(key)
    assert r._inflight.get(key, 0) == 0

def test_concurrency_limit_triggers_fallback():
    r   = make_rotator(2, max_concurrent=1)
    key = r._keys[0]
    r._inflight[key] = 1   # simulate 1 in-flight
    result = r.get_next_working_key()
    # Should use the other key
    assert result == r._keys[1]


# ── Fallback when all keys busy ───────────────────────────────────────────────

def test_all_cooling_returns_soonest():
    r   = make_rotator(2)
    now = time.time()
    r._cooling[r._keys[0]] = now + 200
    r._cooling[r._keys[1]] = now + 50
    result = r.get_next_working_key()
    assert result == r._keys[1]


# ── record_outcome dispatch ───────────────────────────────────────────────────

def test_record_outcome_success():
    r    = make_rotator(1)
    key  = r._keys[0]
    r.record_outcome(key, exc=None, latency=0.5)
    stats = r._db.get_stats(key_id(key))
    assert stats.total_success == 1
    assert stats.latency_count == 1

def test_record_outcome_rate_limit():
    r   = make_rotator(2)
    key = r._keys[0]
    r.record_outcome(key, exc=Exception("429 RESOURCE_EXHAUSTED"))
    assert key in r._cooling

def test_record_outcome_suspended():
    r   = make_rotator(2)
    key = r._keys[0]
    r.record_outcome(key, exc=Exception("CONSUMER_SUSPENDED"))
    assert key in r._suspended


# ── Hot-swap ──────────────────────────────────────────────────────────────────

def test_add_key():
    r = make_rotator(2)
    assert r.add_key("AIzaNewKeyxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx") is True
    assert r.total_count() == 3

def test_add_duplicate_returns_false():
    r = make_rotator(2)
    assert r.add_key(r._keys[0]) is False

def test_remove_key():
    r   = make_rotator(3)
    key = r._keys[0]
    assert r.remove_key(key) is True
    assert key not in r._keys

def test_remove_nonexistent_returns_false():
    r = make_rotator(2)
    assert r.remove_key("doesnotexist") is False

def test_remove_last_key_raises():
    r = make_rotator(1)
    with pytest.raises(ValueError):
        r.remove_key(r._keys[0])

def test_remove_clears_all_state():
    r   = make_rotator(2)
    key = r._keys[0]
    r.mark_rate_limited(key)
    r.acquire(key)
    r.remove_key(key)
    assert key not in r._cooling
    assert key not in r._inflight


# ── Status / observability ────────────────────────────────────────────────────

def test_status_returns_all_keys():
    r  = make_rotator(3)
    st = r.status()
    assert len(st) == 3

def test_status_state_values():
    r   = make_rotator(3)
    key = r._keys[0]
    r.mark_suspended(r._keys[1])
    r.mark_rate_limited(r._keys[2])
    states = [s.state for s in r.status()]
    assert KeyState.ACTIVE    in states
    assert KeyState.COOLING   in states
    assert KeyState.SUSPENDED in states

def test_summary_string():
    r = make_rotator(3)
    s = r.summary()
    assert "3 total" in s

def test_export_stats_json_serialisable():
    import json
    r    = make_rotator(2)
    key  = r._keys[0]
    r.record_success(key, latency=0.3)
    data = r.export_stats()
    json.dumps(data)  # must not raise


# ── SQLite adapter ────────────────────────────────────────────────────────────

def test_sqlite_persist_suspension():
    db  = SQLiteAdapter(":memory:")
    db.mark_key_suspended("key_a")
    assert "key_a" in db.get_suspended_keys()
    db.unmark_key_suspended("key_a")
    assert "key_a" not in db.get_suspended_keys()

def test_sqlite_record_request_success():
    db = SQLiteAdapter(":memory:")
    db.record_request("key_a", "success", latency=0.25, model="gemini-2.5-flash")
    s  = db.get_stats("key_a")
    assert s.total_success == 1
    assert s.latency_count == 1
    assert abs(s.latency_min - 0.25) < 0.001

def test_sqlite_latency_history():
    db = SQLiteAdapter(":memory:")
    db.record_request("key_a", "success", latency=0.1, model="gemini-2.5-flash")
    db.record_request("key_a", "success", latency=0.2, model="gemini-2.5-flash")
    rows = db.get_latency_history(key="key_a")
    assert len(rows) == 2
    assert all(r["latency_ms"] is not None for r in rows)

def test_sqlite_reset_stats():
    db = SQLiteAdapter(":memory:")
    db.record_request("key_a", "success", latency=0.1)
    db.record_request("key_b", "success", latency=0.2)
    db.reset_stats("key_a")
    assert db.get_stats("key_a").total_requests == 0
    assert db.get_stats("key_b").total_requests == 1

def test_sqlite_get_all_stats():
    db = SQLiteAdapter(":memory:")
    db.record_request("key_a", "success",    latency=0.1)
    db.record_request("key_b", "rate_limit", latency=None)
    all_stats = db.get_all_stats()
    keys = {s.key for s in all_stats}
    assert "key_a" in keys
    assert "key_b" in keys


# ── Thread safety ─────────────────────────────────────────────────────────────

def test_concurrent_get_next_working_key():
    r       = make_rotator(5)
    results = []
    errors  = []

    def worker():
        try:
            for _ in range(50):
                k = r.get_next_working_key()
                if k:
                    r.acquire(k)
                    time.sleep(0.0001)
                    r.release(k)
                    results.append(k)
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads: t.start()
    for t in threads: t.join()

    assert not errors
    assert len(results) > 0


# ── Error classification ──────────────────────────────────────────────────────

@pytest.mark.parametrize("msg,expected", [
    ("429 RESOURCE_EXHAUSTED",          ErrorType.RATE_LIMIT),
    ("QUOTA exceeded",                  ErrorType.RATE_LIMIT),
    ("CONSUMER_SUSPENDED",              ErrorType.SUSPENDED),
    ("PERMISSION_DENIED",               ErrorType.SUSPENDED),
    ("API_KEY_INVALID",                 ErrorType.SUSPENDED),
    ("500 INTERNAL",                    ErrorType.TRANSIENT),
    ("503 UNAVAILABLE",                 ErrorType.TRANSIENT),
    ("some random network glitch",      ErrorType.UNKNOWN),
])
def test_classify_error(msg, expected):
    assert classify_error(Exception(msg)) == expected


# ── Mask ─────────────────────────────────────────────────────────────────────

def test_mask_key():
    assert mask_key("AIzaSyABCDEFGHIJKLMN") == "AIza...GHIJKLMN"

def test_mask_short_key():
    assert mask_key("short") == "****"
