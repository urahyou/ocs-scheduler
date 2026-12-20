"""Pure progress arithmetic. No reference to AAOS status codes outside this boundary."""

from ..models import QueueItem, TaskResult


def frames_left(item: QueueItem, result: TaskResult) -> int:
    if not result.released:
        raise ValueError("equipment release not confirmed")
    if result.actual_nframes > item.remaining:
        raise ValueError("frame count exceeds dispatch")
    if result.status == "COMPLETE" and result.actual_nframes != item.remaining:
        raise ValueError("incomplete file manifest")
    if result.status == "INCOMPLETE" and not result.reason:
        raise ValueError("missing termination reason")
    if item.request.allow_partial or result.status == "COMPLETE":
        return item.remaining - result.actual_nframes
    return item.request.nframes
