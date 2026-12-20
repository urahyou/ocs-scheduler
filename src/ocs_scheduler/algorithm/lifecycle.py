"""An observing night is named for the local day on which its noon boundary falls."""

from datetime import timedelta
from zoneinfo import ZoneInfo


def night(instant, site):
    local = instant.astimezone(ZoneInfo(site.timezone))
    return (local - timedelta(hours=site.night_boundary_hour)).date()


def demotions(level, since, today):
    while level in ("L0", "L1") and since < today:
        since += timedelta(days=1)
        level = "L1" if level == "L0" else "normal"
        yield level, since
