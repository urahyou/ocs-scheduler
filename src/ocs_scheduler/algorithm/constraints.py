from datetime import timedelta

from ..astronomy.duration import duration
from ..astronomy.visibility import visible
from ..models import ObservationContext, QueueItem


def unavailable(ctx: ObservationContext, *, require_idle=True) -> str | None:
    c = ctx.conditions
    if c is None or not timedelta(0) <= ctx.now - c.observed_at <= timedelta(
        seconds=ctx.site.max_age_s
    ):
        return "stale_conditions"
    if not c.safe or not c.automatic:
        return "unsafe_or_manual"
    if require_idle and not c.idle:
        return "busy"
    return None


def eligible(item: QueueItem, ctx: ObservationContext) -> bool:
    r = item.request
    span = duration(item, ctx.site)
    return bool(
        ctx.conditions
        and ctx.conditions.cloud_pct <= r.max_cloud_pct
        and r.mode in ctx.site.modes
        and r.filter in ctx.site.filters
        and max(r.start, item.ready_at) <= ctx.now
        and ctx.now + span <= r.deadline
        and visible(r, ctx.site, ctx.now, span)
    )
