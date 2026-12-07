"""
gemini-rotator — production-grade Gemini API key rotation.

    >>> from gemini_rotator import GeminiAPIRotator
    >>> rotator = GeminiAPIRotator(["AIza...1", "AIza...2"])
    >>> response = await rotator.execute("Hello!")          # async
    >>> response = rotator.execute_sync("Hello!")           # or blocking

See https://pypi.org/project/gemini-rotator/ for the full documentation.
"""

from gemini_rotator.adapters import (
    DBAdapter,
    MemoryAdapter,
    MongoDBAdapter,
    RedisAdapter,
    SharedStateAdapter,
    SQLiteAdapter,
)
from gemini_rotator.metrics import render_prometheus
from gemini_rotator.models import (
    AllKeysExhausted,
    ErrorType,
    ExecuteResult,
    KeyState,
    KeyStats,
    KeyStatus,
    ModelLimits,
    Priority,
    QueueTimeout,
    RateLimitKind,
    RotatorConfig,
    Strategy,
    classify_error,
    classify_rate_limit,
    key_id,
    mask_key,
    parse_retry_after,
)
from gemini_rotator.rotator import GeminiAPIRotator

__all__ = [
    "GeminiAPIRotator", "RotatorConfig", "ModelLimits", "Strategy", "Priority",
    "ExecuteResult", "AllKeysExhausted", "QueueTimeout",
    "ErrorType", "RateLimitKind", "KeyState", "KeyStats", "KeyStatus",
    "DBAdapter", "SharedStateAdapter", "MemoryAdapter", "SQLiteAdapter",
    "RedisAdapter", "MongoDBAdapter",
    "render_prometheus", "classify_error", "classify_rate_limit",
    "parse_retry_after", "key_id", "mask_key",
]

__version__ = "2.1.0"
