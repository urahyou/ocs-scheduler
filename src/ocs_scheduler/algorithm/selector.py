from datetime import timedelta

from ..astronomy.duration import duration
from ..models import Decision, ObservationContext, QueueItem
from .constraints import eligible, unavailable
from .priority import ordinary_key
from .too import reserve_l2


def wait(ctx: ObservationContext, reason: str, items=()) -> Decision:
    retry = ctx.now + timedelta(seconds=ctx.site.retry_s)
    for item in items:
        if ctx.now < item.ready_at < retry:
            retry = item.ready_at
    return Decision(reason=reason, retry_at=retry)


def select_next(items: list[QueueItem], ctx: ObservationContext) -> Decision:
    if reason := unavailable(ctx):
        return wait(ctx, reason)
    # Do not delay an L0 by calculating the geometry of the entire ordinary queue.
    for level in ("L0", "L1"):
        for item in sorted((i for i in items if i.request.level == level), key=lambda i: i.qid):
            if eligible(item, ctx):
                return Decision(item=item, reason=level)
    ordinary = sorted(
        (i for i in items if i.request.level == "normal"),
        key=lambda i: ordinary_key(i, ctx.site, ctx.now),
    )
    limited = [i for i in items if i.request.level == "L2" and eligible(i, ctx)]
    if limited:
        first, start = reserve_l2(limited, ctx.site)
        ordinary = [i for i in ordinary if ctx.now + duration(i, ctx.site) < start]
    for item in ordinary:
        if eligible(item, ctx):
            return Decision(item=item, reason=ctx.site.policy)
    if limited:
        return Decision(item=first, reason="L2")
    return wait(ctx, "no_candidate", items)
