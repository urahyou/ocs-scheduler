from ..astronomy.duration import duration
from ..models import ObservationContext, QueueItem, Site, Task
from .constraints import eligible, unavailable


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


def control_advice(items: list[QueueItem], ctx: ObservationContext, task: Task | None):
    """A control recommendation never authorizes the caller to release the active task."""
    if unavailable(ctx, require_idle=False):
        return None
    for alert in sorted((i for i in items if i.request.level == "L0"), key=lambda i: i.qid):
        if not eligible(alert, ctx):
            continue
        if task and should_preempt(task.item, alert):
            return {"action": "INTERRUPT", "dispatch_id": task.dispatch_id, "qid": alert.qid}
        if task is None and ctx.conditions.idle:
            return {"action": "WAKEUP", "qid": alert.qid}
        break
    return None
