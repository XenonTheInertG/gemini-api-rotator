"""
gemini_rotator.adapters.base — adapter protocols.

Adapters never receive raw API keys. Every ``key`` argument below is a
``key_id`` (see ``gemini_rotator.models.key_id``) — a short SHA-256 fingerprint —
so a leaked database file does not leak credentials.
"""

from __future__ import annotations

from typing import Dict, Optional, Protocol, Set, Tuple, runtime_checkable

from gemini_rotator.models import KeyStats


@runtime_checkable
class DBAdapter(Protocol):
    """Persistence interface. Implement it to plug in any storage backend."""

    def get_suspended_keys(self) -> Set[str]:
        """Return the key_ids currently suspended."""
        ...

    def mark_key_suspended(self, key: str) -> None: ...

    def unmark_key_suspended(self, key: str) -> None: ...

    def record_request(
        self,
        key:           str,
        event:         str,                  # success | rate_limit | suspended | transient | error
        latency:       Optional[float] = None,   # seconds
        model:         Optional[str]   = None,
        input_tokens:  int = 0,
        output_tokens: int = 0,
    ) -> None:
        """Called after every API call, success or failure. Must not raise on bad input."""
        ...

    def get_stats(self, key: str) -> KeyStats: ...

    def get_all_stats(self) -> list[KeyStats]: ...

    def reset_stats(self, key: Optional[str] = None) -> None: ...


@runtime_checkable
class SharedStateAdapter(Protocol):
    """
    Optional extension: share cooldowns across processes / machines.

    If the adapter you pass to the rotator also implements these methods
    (SQLiteAdapter and RedisAdapter do), several workers hitting the same keys
    see each other's rate limits and suspensions instead of each rediscovering
    them with a 429.
    """

    def set_cooldown(self, key: str, model: str, until: float) -> None:
        """Publish a cooldown. ``model`` is "" for a key-wide cooldown."""
        ...

    def get_cooldowns(self) -> Dict[Tuple[str, str], float]:
        """Return live cooldowns as ``{(key_id, model): until_timestamp}``."""
        ...

    def clear_cooldowns(self) -> None: ...
