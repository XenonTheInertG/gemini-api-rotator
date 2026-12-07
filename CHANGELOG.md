# Changelog

## [2.1.0] — 2026-12-08

### Added
- **Selection strategies** — `round_robin`, `least_used`, `lowest_latency` (EWMA), `weighted` (smooth WRR), `random`
- **Per-model quotas** — RPM / TPM / requests-per-day per key and model (`ModelLimits`), daily reset at midnight Pacific; a 429 now cools down only the affected model
- **Model fallback chain** — `execute(..., models=[...])`; 503 rotates the model to the back, 404 drops it
- **Retry-After support** — uses `retryDelay` / `Retry-After`; per-day quota 429s block until reset
- **Streaming** — `execute_stream()` (async) and `execute_stream_sync()`; rotates if a key fails before the first chunk
- **Sync API** — `execute_sync`, `execute_ex_sync`, `execute_batch_sync`
- **Token tracking** — input/output tokens per key, TPM enforcement, `ExecuteResult` via `execute_ex()`
- **Circuit breaker** — per-key timeout after consecutive transient failures
- **Priority queue** — `Priority.HIGH/NORMAL/LOW`, aging, `QueueTimeout` / `AllKeysExhausted`, `queue_depth`
- **Shared state** — cooldowns and suspensions shared across processes via SQLite or the new `RedisAdapter` (`SharedStateAdapter` protocol)
- **Local proxy** — `gemini-rotator serve` (JSON + SSE, bearer auth, `/status`, `/metrics`, `/health`)
- **Prometheus** — `render_prometheus()` and `gemini-rotator metrics`
- `gemini-rotator models` command, `start_auto_recheck()`, `client_factory=` hook, `py.typed`, CI and publish workflows

### Changed
- **API keys are no longer written to storage.** Adapters receive a hashed `key_id`; SQLite files are created `0600`.
- Clients are cached per key instead of rebuilt per request; requests use the async client natively.
- A 429 switches key/model immediately instead of sleeping.
- `status()` reports `inflight`, EWMA latency and per-model usage; `summary()` reports tripped keys.
- Probing a suspended key that answers 429 now counts as recovered (the key is alive).
- Error classification prefers the numeric status code and no longer treats any number containing "500" as a server error.
- SQLite adapter migrates 2.0 databases (token columns) automatically.

### Removed
- CLI `add` / `remove`: they only edited an in-process list and never persisted. Use `GEMINI_API_KEYS` / `GEMINI_API_KEYS_FILE`.

### Fixed
- CLI `stats` crashed with a `KeyError` (`masked`).
- RPM accounting now happens at dispatch, so concurrent bursts no longer overshoot the per-minute ceiling.

## [2.0.0] — 2026-08-28

Rewrite as an installable library: `execute()`, `SQLiteAdapter` / `MongoDBAdapter`, `RotatorConfig`, hooks, thread-safe state, per-request latency log, CLI.

## [1.0.0] — 2026-06-24

Initial single-file rotator.
