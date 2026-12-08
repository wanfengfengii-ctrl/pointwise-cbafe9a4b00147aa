"""Low-frequency control cross-check: latest millivolt diff between channels.

For every key seen on either channel at a read point, compare the newest
record's integer millivolts.  A key absent on one side is reported as a
missing measurement (``缺测``) instead of inventing a value.
"""

from __future__ import annotations

from dataclasses import dataclass

from .store import CHANNELS, View, scan


@dataclass(frozen=True)
class KeyComparison:
    key: str
    hot_millivolts: object  # int or None
    ref_millivolts: object  # int or None
    hot_batch: object
    ref_batch: object

    @property
    def missing_side(self):
        if self.hot_millivolts is None:
            return "hot"
        if self.ref_millivolts is None:
            return "ref"
        return None

    @property
    def diff_millivolts(self):
        """Hot minus ref, or ``None`` when either side is missing."""
        if self.missing_side is not None:
            return None
        return self.hot_millivolts - self.ref_millivolts


def compare_latest(view: View) -> list:
    """Compare newest millivolts per key across both channels, key ascending."""
    hot = {r.key: r for r in scan(view, "hot")}
    ref = {r.key: r for r in scan(view, "ref")}
    out = []
    for key in sorted(set(hot) | set(ref)):
        h, r = hot.get(key), ref.get(key)
        out.append(
            KeyComparison(
                key=key,
                hot_millivolts=None if h is None else h.millivolts,
                ref_millivolts=None if r is None else r.millivolts,
                hot_batch=None if h is None else h.batch,
                ref_batch=None if r is None else r.batch,
            )
        )
    return out
