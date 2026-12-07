"""
gemini_rotator.strategies — pick one key from the eligible candidates.

``candidates`` arrive already filtered (not suspended, not cooling, under every
limit) and ordered round-robin starting just after the last-used key, so
"first candidate" == classic round-robin and ties resolve fairly.
"""

from __future__ import annotations

import random
from typing import TYPE_CHECKING, List

from gemini_rotator.models import Strategy

if TYPE_CHECKING:  # pragma: no cover
    from gemini_rotator.rotator import GeminiAPIRotator


def select_key(rotator: "GeminiAPIRotator", candidates: List[str]) -> str:
    if len(candidates) == 1:
        return candidates[0]

    cfg      = rotator.config
    strategy = cfg.strategy

    if strategy is Strategy.ROUND_ROBIN:
        return candidates[0]

    if strategy is Strategy.RANDOM:
        return random.choice(candidates)

    if strategy is Strategy.LEAST_USED:
        # Fewest in-flight first, then fewest requests served this session.
        return min(candidates,
                   key=lambda k: (rotator._inflight.get(k, 0), rotator._uses.get(k, 0)))

    if strategy is Strategy.LOWEST_LATENCY:
        if cfg.latency_explore_ratio and random.random() < cfg.latency_explore_ratio:
            return random.choice(candidates)       # keep latency estimates fresh
        # Keys with no measurement score 0 → each gets tried before we exploit.
        return min(candidates, key=lambda k: rotator._ewma.get(k, 0.0))

    if strategy is Strategy.WEIGHTED:
        # Smooth weighted round-robin (the nginx algorithm): deterministic,
        # evenly interleaved, exact long-run proportions.
        total = 0.0
        for k in candidates:
            w = max(0.0, float(cfg.weights.get(k, 1.0)))
            rotator._wrr[k] = rotator._wrr.get(k, 0.0) + w
            total += w
        best = max(candidates, key=lambda k: rotator._wrr[k])
        rotator._wrr[best] -= total
        return best

    return candidates[0]
