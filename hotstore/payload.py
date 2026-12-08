"""Deterministic fixed-seed pseudo-random payload generation.

A single global :class:`random.Random` instance (seed ``20261208``) drives a
stream of byte payloads so every run of the workload produces byte-identical
payloads in the same draw order.
"""

from __future__ import annotations

import random

SEED = 20261208

_rng = random.Random(SEED)


def reset(seed: int = SEED) -> None:
    """Reset the payload stream (used so verify reproduces the same bytes)."""
    global _rng
    _rng = random.Random(seed)


def pseudo_bytes(n: int) -> bytes:
    """Draw *n* deterministic pseudo-random bytes from the fixed stream."""
    if not isinstance(n, int) or isinstance(n, bool) or n < 0:
        raise ValueError("pseudo_bytes length must be a non-negative integer")
    return _rng.getrandbits(8 * n).to_bytes(n, "big") if n else b""
