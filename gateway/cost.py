"""Replay planning and the bitmap-vs-contiguous cost model.

The planner is pure logic (no sockets, no disk) so the same semantics are used
by the live gateway and by the benchmark:

* :func:`exact_pending` - bitmap semantics: every sequence not in the durable
  confirmed set, in ascending order.  Gaps are included; confirmed sequences
  are excluded.  This is the only policy that simultaneously satisfies
  "never skip a gap" and "never resend a confirmed command".
* :func:`contiguous_frontier` - longest confirmed prefix.
* :func:`contiguous_suffix_pending` - old-client semantics: resend everything
  after one scalar cursor.  Safe (never skips) but may re-send confirmed
  islands that lie beyond the frontier.
* The :class:`CostModel` also models the unsafe naive ``max(ack)`` cursor,
  which advances over gaps and therefore *skips* unacked sequences.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Set

from .planner import contiguous_frontier, contiguous_suffix_pending, exact_pending

__all__ = [
    "Episode",
    "EpisodeCost",
    "BACKENDS",
    "plan_episode",
    "evaluate_trace",
    "exact_pending",
    "contiguous_frontier",
    "contiguous_suffix_pending",
]


@dataclass
class Episode:
    """A reconnect boundary with the durable ack state at that moment.

    ``confirmed`` is the ground-truth set of sequences the client has ever
    acknowledged (what a bitmap retains exactly).  ``cursor`` is the single
    contiguous position that a range-only store can actually derive from the
    wire events (last cumulative ``ack upto``).
    """

    name: str
    high_water: int
    confirmed: frozenset
    cursor: int = 0


@dataclass
class EpisodeCost:
    backend: str
    episode: str
    high_water: int
    resend_messages: int
    confirmed_resent: int
    gap_skipped: int
    replay_seqs: List[int] = field(default_factory=list)


BACKENDS = ("bitmap", "contiguous_prefix", "contiguous_wire", "cursor_max_unsafe")


def plan_episode(ep: Episode, backend: str) -> EpisodeCost:
    """Compute the replay plan and its two violation counters for one episode."""
    confirmed = set(ep.confirmed)
    if backend == "bitmap":
        replay = exact_pending(confirmed, ep.high_water)
        confirmed_resent = 0
        gap_skipped = 0
    elif backend == "contiguous_prefix":
        # Best possible scalar retention: derive the longest confirmed prefix
        # from the full confirmed set (what an ideal contiguous store could
        # know if pointwise acks were somehow all visible).
        c = contiguous_frontier(confirmed)
        replay = contiguous_suffix_pending(c, ep.high_water)
        confirmed_resent = sum(1 for s in replay if s in confirmed)
        gap_skipped = 0
    elif backend == "contiguous_wire":
        # What a real old-protocol / scalar-cursor gateway can do: only the
        # last cumulative range ack moves the cursor; pointwise acks are not
        # representable.
        c = max(0, ep.cursor)
        replay = contiguous_suffix_pending(c, ep.high_water)
        confirmed_resent = sum(1 for s in replay if s in confirmed)
        gap_skipped = 0
    elif backend == "cursor_max_unsafe":
        # Naive implementation: cursor = highest seq ever acked, even across
        # holes.  This skips unacked gaps below the cursor.
        c = max(confirmed) if confirmed else 0
        replay = contiguous_suffix_pending(c, ep.high_water)
        gap_skipped = sum(
            1 for s in range(1, c + 1) if s <= ep.high_water and s not in confirmed
        )
        confirmed_resent = 0
    else:
        raise ValueError(f"unknown backend {backend!r}")
    return EpisodeCost(
        backend=backend,
        episode=ep.name,
        high_water=ep.high_water,
        resend_messages=len(replay),
        confirmed_resent=confirmed_resent,
        gap_skipped=gap_skipped,
        replay_seqs=replay,
    )


def evaluate_trace(
    trace_name: str, episodes: List[Episode], payload_bytes: int = 256
) -> List[Dict[str, object]]:
    """Aggregate per-episode costs into one row per backend."""
    rows: List[Dict[str, object]] = []
    for backend in BACKENDS:
        costs = [plan_episode(ep, backend) for ep in episodes]
        resend = sum(c.resend_messages for c in costs)
        confirmed_resent = sum(c.confirmed_resent for c in costs)
        gap_skipped = sum(c.gap_skipped for c in costs)
        rows.append(
            {
                "trace": trace_name,
                "backend": backend,
                "episodes": len(episodes),
                "resend_messages": resend,
                "resend_bytes": resend * payload_bytes,
                "confirmed_resent": confirmed_resent,
                "gap_skipped": gap_skipped,
                "violations": confirmed_resent + gap_skipped,
                "per_episode": [
                    {
                        "episode": c.episode,
                        "resend": c.resend_messages,
                        "confirmed_resent": c.confirmed_resent,
                        "gap_skipped": c.gap_skipped,
                        "replay_seqs": c.replay_seqs,
                    }
                    for c in costs
                ],
            }
        )
    return rows
