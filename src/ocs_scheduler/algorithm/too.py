from ..astronomy.duration import duration
from ..models import QueueItem, Site


def should_preempt(current: QueueItem, eligible_alert: QueueItem) -> bool:
    return current.request.level == "normal" and eligible_alert.request.level == "L0"


def reserve_l2(limited: list[QueueItem], site: Site):
    """Latest possible start for a batch ordered by increasing hard deadline."""
    jobs = sorted(
        limited, key=lambda item: (item.request.deadline, item.request.priority, item.qid)
    )
    start = jobs[-1].request.deadline
    for item in reversed(jobs):
        start = min(start, item.request.deadline) - duration(item, site)
    return jobs[0], start
