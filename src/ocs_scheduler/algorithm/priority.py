from ..astronomy.duration import duration
from ..models import QueueItem, Site


def ordinary_key(item: QueueItem, site: Site, now):
    order = (item.planned_order is None, item.planned_order or 0, item.qid)
    if site.policy == "fifo":
        return order
    latest = item.request.deadline - duration(item, site)
    if item.planned_latest and item.planned_latest >= now:
        latest = min(latest, item.planned_latest)
    # One rank per remaining step inside the urgency horizon, saturating at zero.
    base = max(0, item.request.priority - item.bonus)
    steps_left = max(0, int((latest - now).total_seconds() // site.urgency_step_s))
    return (min(base, steps_left), latest, *order)
