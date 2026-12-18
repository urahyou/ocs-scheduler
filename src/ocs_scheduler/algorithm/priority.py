from ..astronomy.duration import duration
from ..models import QueueItem, Site


def ordinary_key(item: QueueItem, site: Site, now):
    order = (item.planned_order is None, item.planned_order or 0, item.qid)
    if site.policy == "fifo":
        return order
    latest = item.request.end - duration(item, site)
    if item.planned_latest and item.planned_latest >= now:
        latest = min(latest, item.planned_latest)
    return (item.request.priority, latest, *order)
