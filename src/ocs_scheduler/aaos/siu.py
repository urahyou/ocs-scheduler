"""Translate only at the wire boundary. AAOS adds its own numeric task_id."""

from datetime import UTC

from ..models import Decision, Site, Task


def stamp(t):
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def encode(outcome: Task | Decision, site: Site):
    if isinstance(outcome, Decision):
        # thread.c recognizes this sentinel. No GENERAL-INFO, hence no scientific task_id.
        return {
            "TARGET-INFO": {"targname": "daytime", "expired": stamp(outcome.retry_at)},
            "OCS": {"action": "WAIT", "reason": outcome.reason},
        }
    item = outcome.item
    r = item.request
    return {
        "GENERAL-INFO": {"operate": "request", "dispatch_id": outcome.dispatch_id},
        "TELESCOPE-INFO": {
            "tel_id": site.tel_id,
            "telescop": site.telescope,
            "instrume": site.instrument,
            "detname": site.detector,
            "filter": r.filter,
            "exptime": r.exptime,
            "nframes": item.remaining,
        },
        "TARGET-INFO": {
            "targname": r.target,
            "targ_ra": r.ra,
            "targ_dec": r.dec,
            "expired": stamp(r.end),
        },
    }
