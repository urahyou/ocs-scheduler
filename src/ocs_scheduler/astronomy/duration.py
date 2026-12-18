from datetime import timedelta

from ..models import QueueItem, Site


def duration(item: QueueItem, site: Site) -> timedelta:
    return timedelta(
        seconds=site.setup_s + item.remaining * (item.request.exptime + site.readout_s)
    )
