"""Pure replay-planning primitives shared by the gateway and the cost model.

No sockets, no disk, no threading: given the durable confirmed set and the
stream high-water mark, these functions decide which sequence numbers a
reconnecting client must receive.
"""

from __future__ import annotations

from typing import List, Set


def exact_pending(confirmed: Set[int], high_water: int) -> List[int]:
    """All unacked sequences in ``[1, high_water]``, ascending (gap-aware).

    This is the bitmap policy: every hole is included and every confirmed
    sequence is excluded.
    """
    return [seq for seq in range(1, high_water + 1) if seq not in confirmed]


def contiguous_frontier(confirmed: Set[int]) -> int:
    """Largest ``C`` such that ``{1..C}`` is fully confirmed."""
    c = 0
    while c + 1 in confirmed:
        c += 1
    return c


def contiguous_suffix_pending(cursor: int, high_water: int) -> List[int]:
    """Old-protocol replay: the whole contiguous suffix after ``cursor``."""
    if cursor < 0:
        cursor = 0
    return list(range(cursor + 1, high_water + 1))
