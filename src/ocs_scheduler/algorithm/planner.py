"""Reference order only. Sample cadence is checked again when dispatching."""

from datetime import datetime, timedelta
from math import ceil

import numpy as np

from ..astronomy.duration import duration
from ..astronomy.visibility import visible_points
from ..models import QueueItem, Site


def prepare_night(
    items: list[QueueItem], site: Site, start: datetime, end: datetime
) -> dict[int, datetime]:
    if not timedelta(0) < end - start <= timedelta(days=1):
        raise ValueError("provide one observing night (up to 24 h)")
    step = timedelta(minutes=1)
    times = tuple(start + i * step for i in range((end - start) // step + 1))
    slots = {}
    keys = []
    for item in items:
        r = item.request
        if (
            r.level != "normal"
            or r.mode not in site.modes
            or r.filter not in site.filters
            or r.deadline <= start
            or r.start >= end
        ):
            continue
        if r.request_id not in slots:
            slots[r.request_id] = visible_points(r, site, times)
        n = ceil(duration(item, site) / step)
        if n >= len(times):
            continue
        bad = np.r_[0, np.cumsum(~slots[r.request_id])]
        indices = np.flatnonzero(bad[n + 1 :] == bad[: -n - 1])
        valid = [
            times[i]
            for i in indices
            if max(item.ready_at, r.start) <= times[i] and times[i + n] <= r.deadline
        ]
        if valid:
            keys.append((valid[0], r.priority, valid[-1], item.qid))
    return {key[-1]: key[2] for key in sorted(keys)}
