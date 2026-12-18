"""Sample the full interval, sharing vectorized sky calculations across a planning grid."""

from datetime import datetime, timedelta
from functools import lru_cache
from math import ceil

import numpy as np
from astropy import units as u
from astropy.coordinates import AltAz, EarthLocation, SkyCoord, get_body, get_sun
from astropy.time import Time
from astropy.utils import iers

from ..models import ObservationRequest, Site

iers.conf.auto_download = False
iers.conf.auto_max_age = None


@lru_cache(maxsize=64)
def _sky(site: Site, times: tuple[datetime, ...], moon: bool):
    location = EarthLocation.from_geodetic(
        site.lon * u.deg, site.lat * u.deg, site.elevation_m * u.m
    )
    t = Time(list(times))
    frame = AltAz(obstime=t, location=location)
    return (
        frame,
        get_sun(t).transform_to(frame).alt.deg,
        get_body("moon", t, location).transform_to(frame) if moon else None,
    )


def visible_points(request: ObservationRequest, site: Site, times: tuple[datetime, ...]):
    frame, sun, moon = _sky(site, times, request.min_moon_sep > 0)
    target = SkyCoord(
        request.ra * u.deg, request.dec * u.deg, frame="fk5", equinox="J2000"
    ).transform_to(frame)
    ok = (
        (target.alt.deg >= request.min_alt)
        & (target.alt.deg <= site.max_alt)
        & (target.secz.value >= 1)
        & (target.secz.value <= request.max_airmass)
        & (sun <= site.max_sun_alt)
    )
    if moon is not None:
        ok &= target.separation(moon).deg >= request.min_moon_sep
    return np.asarray(ok)


def visible(request: ObservationRequest, site: Site, start: datetime, span: timedelta) -> bool:
    n = max(1, ceil(span.total_seconds() / 60))
    times = tuple(start + span * i / n for i in range(n + 1))
    return bool(visible_points(request, site, times).all())
