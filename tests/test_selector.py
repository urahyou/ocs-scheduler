from datetime import timedelta

import pytest
from pydantic import ValidationError

from ocs_scheduler.algorithm.planner import prepare_night
from ocs_scheduler.algorithm.selector import select_next
from ocs_scheduler.astronomy.duration import duration
from ocs_scheduler.models import ObservationContext, ObservationRequest


@pytest.fixture
def ctx(site, now, state):
    return ObservationContext(site=site, now=now, conditions=state)


def candidate(item, qid, **fields):
    return item.model_copy(
        update={
            "qid": qid,
            "request": item.request.model_copy(update={"request_id": str(qid), **fields}),
        }
    )


def test_plan_and_visibility(item, site, now):
    later = candidate(item, 2, start=now + timedelta(minutes=2), priority=1)
    first = candidate(item, 3, priority=1)
    alert = candidate(item, 4, level="L0")
    assert list(
        prepare_night([later, item, first, alert], site, now, now + timedelta(hours=1))
    ) == [
        3,
        1,
        2,
    ]
    assert duration(item, site) == timedelta(seconds=360)


def test_policy(item, ctx):
    other = candidate(item, 2, priority=1)
    assert select_next([item, other], ctx).item == other
    fifo = ctx.model_copy(update={"site": ctx.site.model_copy(update={"policy": "fifo"})})
    assert select_next([other, item], fifo).item == item


@pytest.mark.parametrize(("seconds", "expected"), [(719, 2), (720, 2), (721, 1)])
def test_reservation(item, ctx, seconds, expected):
    limited = candidate(item, 2, level="L2", end=ctx.now + timedelta(seconds=seconds))
    assert select_next([item, limited], ctx).item.qid == expected


def test_urgent_and_invalid(item, ctx):
    l0 = candidate(item, 2, level="L0")
    l1 = candidate(item, 3, level="L1")
    assert select_next([item, l1, l0], ctx).item == l0
    for fields in (
        {"dec": -89},
        {"filter": "U"},
        {"end": ctx.now + timedelta(seconds=359)},
        {"max_cloud_pct": 1},
        {"min_moon_sep": 179},
    ):
        bad = candidate(item, 2, level="L0", **fields)
        assert select_next([item, l1, bad], ctx).item == l1


@pytest.mark.parametrize("change", [{"safe": False}, {"idle": False}, {"automatic": False}])
def test_not_ready(ctx, item, change):
    c = ctx.conditions.model_copy(update=change)
    assert select_next([item], ctx.model_copy(update={"conditions": c})).item is None


def test_expired_weather_and_bad_input(ctx, item):
    delayed = ctx.model_copy(update={"now": ctx.now + timedelta(seconds=31)})
    assert select_next([item], delayed).reason == "stale_conditions"
    for change in ({"target": "daytime"}, {"ra": 360}, {"start": "2026-01-01T00:00:00"}):
        with pytest.raises(ValidationError):
            ObservationRequest.model_validate(item.request.model_dump() | change)


def test_multiple_l2_and_tight_window(ctx, item):
    limited = [
        candidate(item, j, level="L2", end=ctx.now + timedelta(minutes=m))
        for j, m in [(3, 17), (2, 13)]
    ]
    assert select_next([item, *limited], ctx).item.qid == 2
    near = candidate(item, 4).model_copy(update={"planned_latest": ctx.now + timedelta(minutes=2)})
    assert select_next([item, near], ctx).item.qid == 4


def test_short_window_and_l0_order(ctx, item):
    alerts = [candidate(item, i, level="L0") for i in (3, 2)]
    assert select_next(alerts, ctx).item.qid == 2
    assert (
        select_next([candidate(item, 5, end=ctx.now + timedelta(seconds=359))], ctx).reason
        == "no_candidate"
    )
