"""Field names and RING pixel numbers match the AAOS station and observing thread."""

from datetime import UTC

from astropy import units as u
from astropy_healpix import lonlat_to_healpix

from ..models import Decision, Site, Task


def stamp(t):
    return t.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def encode(outcome: Task | Decision, site: Site, *, native=False):
    if isinstance(outcome, Decision):
        retry = stamp(outcome.retry_at)
        answer = {"OCS": {"action": "WAIT", "reason": outcome.reason, "retry_at": retry}}
        # Only legacy unnumbered polls go directly to thread.c. Never create a science task.
        if native:
            answer["TARGET-INFO"] = {"targname": "daytime", "expired": retry}
        return answer
    item = outcome.item
    r = item.request
    pixel = lonlat_to_healpix(r.ra * u.deg, r.dec * u.deg, site.nside, order="ring")
    return {
        "GENERAL-INFO": {
            "operate": "request",
            "dispatch_id": outcome.dispatch_id,
            "category": r.category or ("private" if r.level == "normal" else "ToO"),
        },
        "TELESCOPE-INFO": {
            "tel_id": site.tel_id,
            "telescop": site.telescope,
            "instrume": site.instrument,
            "detname": site.detector,
            "mode": r.mode,
            "filter": r.filter,
            "exptime": r.exptime,
            "nframes": item.remaining,
        },
        "TARGET-INFO": {
            "targname": r.target,
            "targ_id": int(pixel),
            "nside": site.nside,
            "targ_ra": r.ra,
            "targ_dec": r.dec,
            "epoch": 2000.0,
            "expired": stamp(r.end) if r.end else "0000-00-00T00:00:00.000",
        },
        "OCS": {
            "action": "TASK",
            "latest_start": stamp(outcome.latest_start) if outcome.latest_start else None,
        },
    }
