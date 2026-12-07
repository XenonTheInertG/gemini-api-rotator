# gemini-rotator

Rotate multiple Gemini API keys behind one call. It spreads load, backs off when a key is rate-limited, falls back to another model, and survives restarts. Use it as a library or as a local HTTP proxy.

```bash
pip install "gemini-rotator[genai]"
```

```python
from gemini_rotator import GeminiAPIRotator

rotator = GeminiAPIRotator(["AIza...1", "AIza...2", "AIza...3"])

response = rotator.execute_sync("Explain DNS in one sentence.")      # blocking
response = await rotator.execute("Explain DNS in one sentence.")     # or async
print(response.text)
```

> **Keys must come from different Google Cloud projects.**
> Gemini quotas are per *project* (and per model). Several keys created in the same project share one quota, so rotating between them gives you nothing. Create each key in its own project in AI Studio.

---

## Features

| | |
|---|---|
| **Selection strategies** | `round_robin`, `least_used`, `lowest_latency`, `weighted`, `random` |
| **Per-model quotas** | RPM / TPM / requests-per-day tracked per key *and* model; daily reset at midnight Pacific |
| **Model fallback chain** | `models=["gemini-2.5-pro", "gemini-2.5-flash"]` — falls through when a model is exhausted |
| **Retry-After aware** | Uses the server's own wait time instead of guessing; detects *daily* quota 429s |
| **Streaming** | `async for chunk in rotator.execute_stream(...)`, rotates if a key fails before the first chunk |
| **Sync API** | `execute_sync`, `execute_batch_sync`, `execute_stream_sync` — no asyncio needed |
| **Token tracking** | Input/output tokens per key, TPM ceiling |
| **Circuit breaker** | Short timeout for a key after N consecutive 5xx/timeouts |
| **Priority queue** | `HIGH` / `NORMAL` / `LOW` when keys are saturated, with anti-starvation aging |
| **Shared state** | SQLite (multi-process) or Redis (multi-host): one worker's 429 protects the others |
| **Local proxy** | `gemini-rotator serve` — one HTTP endpoint any language can call |
| **Prometheus metrics** | `/metrics` for Grafana, or `render_prometheus(rotator)` |
| **No secrets on disk** | Databases store a hashed `key_id`, never the API key |

Core library has zero dependencies. `google-genai` is only needed to make calls; `redis` / `pymongo` only for those adapters.

---

## Install

```bash
pip install gemini-rotator                 # core only
pip install "gemini-rotator[genai]"        # + google-genai (needed for execute())
pip install "gemini-rotator[redis]"        # + Redis adapter
pip install "gemini-rotator[all]"          # everything
```

Python 3.10+.

---

## Usage

### Basics

```python
import asyncio
from gemini_rotator import GeminiAPIRotator

rotator = GeminiAPIRotator(keys)

async def main():
    r = await rotator.execute_ex("Hello", max_tokens=256, temperature=0.2, system="Be brief.")
    print(r.text, r.model, r.key, f"{r.latency:.2f}s", r.input_tokens, r.output_tokens)

asyncio.run(main())
```

`execute()` returns the raw `google-genai` response. `execute_ex()` returns an `ExecuteResult` with the response plus which model and (masked) key served it, latency, attempts and token usage.

Batch:

```python
results = await rotator.execute_batch(prompts, concurrency=10)   # order kept; failures are Exception values
```

### Selection strategies

```python
from gemini_rotator import RotatorConfig

cfg = RotatorConfig(strategy="lowest_latency")      # or least_used, weighted, random, round_robin
```

| Strategy | Picks |
|---|---|
| `round_robin` | Next key in order (default) |
| `least_used` | Fewest in-flight requests, then fewest served |
| `lowest_latency` | Lowest smoothed latency (EWMA). Unmeasured keys are tried first; 5% of picks re-probe a random key |
| `weighted` | Proportional to `weights={key: weight}` (smooth weighted round-robin, exact long-run ratio) |
| `random` | Uniformly random |

Strategies only choose among keys that are *eligible* (not suspended, cooling, over a limit).

### Per-model quotas and fallback chain

Gemini limits apply per project **per model**, so Pro can be exhausted while Flash is untouched. A 429 on a model cools down that model for that key only.

```python
from gemini_rotator import RotatorConfig, ModelLimits

cfg = RotatorConfig(model_limits={
    "gemini-2.5-pro":   ModelLimits(rpm=5,  rpd=100),
    "gemini-2.5-flash": ModelLimits(rpm=10, tpm=250_000, rpd=250),
})
rotator = GeminiAPIRotator(keys, config=cfg)

# Try Pro first; if no key has Pro capacity, use Flash.
response = await rotator.execute("...", models=["gemini-2.5-pro", "gemini-2.5-flash"])
```

> The numbers above are examples. Limits depend on your tier and change over time — copy the ones shown in AI Studio for your project. Anything left as `None` isn't enforced proactively; the rotator still reacts to real 429s.

If a model is overloaded (503) it's moved to the back of the chain for that request; if it doesn't exist (404) it's dropped.

### Rate limits: Retry-After and daily quota

On a 429 the rotator reads the server's suggested wait (`retryDelay`, `Retry-After`, "retry in 34s") and cools down for exactly that long (plus a small margin). With no hint it backs off exponentially: 60s → 120s → 240s … capped at 30 min. If the error is a **per-day** quota, the key/model is blocked until the quota resets (midnight Pacific), not retried every minute.

```python
RotatorConfig(respect_retry_after=False)   # always use exponential backoff instead
```

### Streaming

```python
async for chunk in rotator.execute_stream("Write a haiku about keys", models=["gemini-2.5-pro", "gemini-2.5-flash"]):
    print(chunk.text, end="", flush=True)

for chunk in rotator.execute_stream_sync("..."):      # blocking iterator
    print(chunk.text, end="")
```

If the key fails *before the first chunk*, the request moves to another key/model transparently. After output has started it can't be replayed, so a mid-stream failure is raised to you.

### Sync API

Works from scripts, Flask/Django views, notebooks and worker threads, with or without a running event loop (it uses one shared background loop).

```python
rotator.execute_sync("...")
rotator.execute_ex_sync("...")
rotator.execute_batch_sync(["a", "b", "c"], concurrency=5)
```

### Priority queue

When every key is busy or limited, requests wait in a priority queue instead of hammering a key.

```python
from gemini_rotator import Priority

await rotator.execute("user is waiting", priority=Priority.HIGH)
await rotator.execute("nightly backfill", priority=Priority.LOW)
```

Lower value = served first (`HIGH=0`, `NORMAL=5`, `LOW=10`; any int works). Waiting low-priority requests gradually gain rank (`queue_aging_per_second`) so they can't starve. Waiters for different models don't block each other.

A request waits up to `max_wait_seconds` (default 30). If every key is cooling for longer than that it fails immediately with `QueueTimeout` rather than hanging. If all keys are suspended it raises `AllKeysExhausted`. Both are `RuntimeError` subclasses, and the original API error is attached as `__cause__`.

### Circuit breaker

After `circuit_breaker_threshold` (default 5) consecutive transient failures (5xx, timeouts) a key is skipped for 30s, doubling on repeat failures up to 5 min. One success closes it. Set the threshold to `0` to disable.

### Token tracking

Input/output tokens are read from each response, stored per key, and counted against `ModelLimits(tpm=...)`. They appear in `status()`, `export_stats()`, the CLI and Prometheus.

---

## Persistence and sharing across processes

By default state is in memory. Pass an adapter to persist stats and suspensions:

```python
from gemini_rotator.adapters import SQLiteAdapter, RedisAdapter

db = SQLiteAdapter("rotator.db")                         # stdlib, survives restarts, shared by processes on one host
db = RedisAdapter("redis://localhost:6379/0")            # shared across hosts

rotator = GeminiAPIRotator(keys, db=db)
```

With SQLite or Redis, cooldowns and suspensions are **shared**: if worker A is rate-limited on a key, worker B stops using it within `shared_sync_interval_seconds` (default 2s) instead of finding out with its own 429. `rotator.reset_cooldowns()` clears them for everyone.

**API keys are never written to storage.** Adapters only see `key_id(key)`, a short SHA-256 fingerprint. SQLite files are created owner-only (`0600`). Per-request latency and token rows are kept in a capped log (`log_max_rows`).

```python
db.get_latency_history(limit=100)     # recent requests: latency, model, tokens   (SQLite / Redis)
db.get_model_usage()                  # per key+model totals                        (SQLite)
```

A MongoDB adapter (`MongoDBAdapter`) is also included (stats and suspension only; no cross-process cooldown sharing).

Custom backend? Implement `DBAdapter` (and optionally `SharedStateAdapter` for cooldown sharing) — see `gemini_rotator/adapters/base.py`.

---

## Local proxy

Run one process that owns the keys; everything else just makes HTTP calls.

```bash
export GEMINI_API_KEYS="key1,key2,key3"
gemini-rotator serve --port 8080 --token "change-me"
```

```bash
curl localhost:8080/v1/generate \
  -H "Authorization: Bearer change-me" -H "Content-Type: application/json" \
  -d '{"prompt": "Say hi", "models": ["gemini-2.5-pro", "gemini-2.5-flash"], "priority": "high"}'
```

```json
{"text": "Hi!", "model": "gemini-2.5-flash", "key": "AIza...abcd1234", "attempts": 2,
 "latency_ms": 412.3, "usage": {"input_tokens": 3, "output_tokens": 4}}
```

| Endpoint | |
|---|---|
| `POST /v1/generate` | Body: `prompt` (string or list of strings), `model` or `models`, `max_tokens`, `temperature`, `system`, `priority` (`high`/`normal`/`low` or int), `stream` |
| `POST /v1/generate` with `"stream": true` | Server-Sent Events: `data: {"text": "..."}` … `data: [DONE]` |
| `GET /status` | Per-key status (JSON) |
| `GET /metrics` | Prometheus |
| `GET /health` | `200` while at least one key isn't suspended, else `503` (no auth required) |

It binds to `127.0.0.1` by default. If you expose it beyond localhost, always set `--token` and put TLS in front. Errors map to `400` (bad input), `401`, `503` (no key available, with `Retry-After`) and `502` (upstream error). The proxy also re-probes suspended keys automatically in the background.

---

## Prometheus metrics

```python
from gemini_rotator import render_prometheus
body = render_prometheus(rotator)      # mount at /metrics in FastAPI, Flask, aiohttp, ...
```

or scrape the proxy:

```yaml
scrape_configs:
  - job_name: gemini-rotator
    authorization: { credentials: change-me }
    static_configs: [{ targets: ["localhost:8080"] }]
```

Key series: `gemini_rotator_keys{state}`, `gemini_rotator_requests_total{key,outcome}`, `gemini_rotator_latency_seconds_{sum,count}`, `gemini_rotator_tokens_total{key,direction}`, `gemini_rotator_model_daily_requests{key,model}`, `gemini_rotator_model_cooldown_seconds`, `gemini_rotator_queue_depth`.

---

## CLI

Configure with environment variables, then:

```bash
export GEMINI_API_KEYS="key1,key2"            # or GEMINI_API_KEYS_FILE=keys.txt (one per line)
export GEMINI_ROTATOR_DB=rotator.db           # SQLite (default ./gemini_rotator.db)
# export GEMINI_ROTATOR_REDIS_URL=redis://...   # use Redis instead
# export GEMINI_ROTATOR_STRATEGY=lowest_latency

gemini-rotator status                # per-key table: state, cooldown, RPM, success %, latency, tokens
gemini-rotator stats [--json]
gemini-rotator models                # per-key, per-model usage
gemini-rotator latency --limit 100
gemini-rotator test                  # live-probe every key
gemini-rotator reset-cooldowns       # clears them for all processes sharing the DB/Redis
gemini-rotator reset-stats [KEY_ID]
gemini-rotator metrics               # print Prometheus metrics once
gemini-rotator serve --port 8080
```

---

## Observability

```python
rotator.summary()     # "Keys: 4 total | 2 active | 1 cooling | 1 suspended"
rotator.status()      # list[KeyStatus]: state, cooldown, rpm, inflight, ewma latency, per-model usage, stats
rotator.export_stats()
rotator.queue_depth
```

Key states: `active`, `cooling`, `circuit_open`, `suspended`. A key that is cooling for one model only still shows `active`; the per-model detail is in `status()[i].models`.

---

## Hooks and recovery

```python
rotator = GeminiAPIRotator(
    keys,
    on_key_suspended=lambda k: alert(f"key ...{k[-6:]} suspended"),
    on_key_recovered=lambda k: log.info("key recovered"),
)

rotator.start_auto_recheck()                 # background thread, every recheck_interval_seconds (6h)
# or, inside your own async app:
await rotator.revalidate_suspended_keys()
```

A suspended key is probed with a tiny request; if it answers (even with a 429) it rejoins rotation.

---

## Manual mode

Prefer to make the call yourself? Use the bookkeeping API:

```python
key = rotator.get_next_working_key("gemini-2.5-flash")
rotator.acquire(key, "gemini-2.5-flash")
try:
    resp = my_client(key).models.generate_content(...)
    rotator.record_success(key, latency, "gemini-2.5-flash", input_tokens=10, output_tokens=20)
except Exception as exc:
    rotator.record_outcome(key, exc=exc, model="gemini-2.5-flash")   # classifies + cools down / suspends
finally:
    rotator.release(key)
```

`get_next_working_key(model, strict=True)` returns `None` instead of falling back to a limited key.

---

## Configuration reference

`RotatorConfig(...)` — every field is optional.

| Field | Default | |
|---|---|---|
| `strategy` | `round_robin` | Key selection strategy |
| `weights` | `{}` | `{key: weight}` for `weighted` |
| `rpm_per_key` | `15` | Key-wide proactive requests/minute ceiling |
| `model_limits` | `{}` | `{model: ModelLimits(rpm, tpm, rpd)}` |
| `max_concurrent_per_key` | `5` | In-flight requests per key |
| `cooldown_base_seconds` / `cooldown_max_seconds` | `60` / `1800` | Exponential backoff bounds |
| `respect_retry_after` | `True` | Use the server's wait time |
| `max_retries` | `3` | Extra attempts for transient errors (key/model switches are on top) |
| `retry_delay_seconds` | `0.5` | Base for transient backoff (jittered) |
| `request_timeout` | `None` | Per-call timeout in seconds |
| `max_wait_seconds` | `30` | How long a request waits for a free key |
| `queue_aging_per_second` | `0.1` | Priority aging (anti-starvation) |
| `circuit_breaker_threshold` | `5` | `0` disables |
| `circuit_breaker_cooldown_seconds` / `_max_seconds` | `30` / `300` | |
| `shared_sync_interval_seconds` | `2` | How often shared cooldowns are re-read |
| `recheck_interval_seconds` | `21600` | Suspended-key re-probe period |

`GeminiAPIRotator(keys, config=, db=, on_key_suspended=, on_key_recovered=, client_factory=)` — pass `client_factory=lambda key: genai.Client(api_key=key, http_options=...)` to customise the client.

---

## Upgrading from 2.0

- Adapters now receive `key_id` fingerprints instead of raw keys, so existing 2.0 databases are migrated for new columns but old rows (stored under raw keys) won't match; reset stats once with `gemini-rotator reset-stats`. Custom adapters: `record_request` gains `input_tokens` / `output_tokens`.
- The `add` / `remove` CLI commands are gone — they only changed an in-process list and never persisted. Supply keys with `GEMINI_API_KEYS` or `GEMINI_API_KEYS_FILE`.
- `execute()` no longer sleeps on a 429; it switches key/model immediately and waits only if nothing is free.
- Rate-limited requests that can't be served now raise `QueueTimeout` / `AllKeysExhausted` (still `RuntimeError`) with the API error as `__cause__`.

---

## Development

```bash
pip install -e ".[dev]"
pytest
```

The test suite uses an injected fake client — no network or API keys needed.

## License

MIT — see [LICENSE](LICENSE).
