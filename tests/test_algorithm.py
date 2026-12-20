"""Offline cases and independent scheduling oracles. No AAOS or DB imports."""

from datetime import timedelta
from pathlib import Path
from random import Random

import pytest

from ocs_scheduler.algorithm import control_advice, demotions, night, select_next, settle
from ocs_scheduler.algorithm.__main__ import Snapshot, evaluate
from ocs_scheduler.models import ObservationContext, Task, TaskResult

ROOT = Path(__file__).resolve().parents[1]


def test_public_snapshot(site):
    snap = Snapshot.model_validate_json((ROOT / "examples/snapshot.json").read_bytes())
    assert evaluate(snap, site) == {
        "action": "TASK",
        "reason": "L2",
        "target": "M33",
        "request_id": "m33-i",
        "qid": 2,
        "level": "L2",
        "sample": 1,
        "filter": "I",
        "nframes": 5,
        "exptime": 60,
        "duration_s": 360,
    }
    assert (
        evaluate(snap.model_copy(update={"conditions": None}), site)["reason"] == "stale_conditions"
    )


def test_snapshot_rejects_invalid_candidates(item, now, state):
    for items in (
        [item, item],
        [item.model_copy(update={"remaining": 0})],
        [item.model_copy(update={"sample": item.request.samples + 1})],
    ):
        with pytest.raises(ValueError):
            Snapshot(items=items, now=now, conditions=state)


def test_preemption_and_partial_stack(now, item, state, site):
    task = Task(dispatch_id="D17", item=item)
    urgent = item.model_copy(
        update={
            "request": item.request.model_copy(update={"level": "L0", "request_id": "alert"}),
            "qid": 7,
        }
    )
    snap = Snapshot(
        items=[urgent], now=now, conditions=state.model_copy(update={"idle": False}), active=task
    )
    assert evaluate(snap, site) == {"action": "INTERRUPT", "dispatch_id": "D17", "qid": 7}
    other = urgent.model_copy(update={"qid": 4})
    assert (
        control_advice(
            [urgent, other], ObservationContext(now=now, conditions=state, site=site), task
        )["qid"]
        == 4
    )
    result = TaskResult(
        dispatch_id="D17",
        task_id="81",
        ended_at=now,
        event_id="E1",
        status="INCOMPLETE",
        reason="PREEMPTED",
        actual_nframes=3,
        released=True,
    )
    progress = settle(item, result, now, now, site)
    assert (progress.status, progress.remaining, progress.failures) == ("queued", 2, 0)
    resumed = item.model_copy(update={"remaining": progress.remaining})
    answer = evaluate(Snapshot(items=[resumed], now=now, conditions=state), site)
    assert (answer["nframes"], answer["duration_s"]) == (2, 168)


def test_overnight(now, site):
    first = night(now, site)
    assert list(demotions("L0", first, first + timedelta(days=3))) == [
        ("L1", first + timedelta(days=1)),
        ("normal", first + timedelta(days=2)),
    ]
    assert not list(demotions("L2", first, first + timedelta(days=3)))


def test_seeded_queues(monkeypatch, now, site, state, item):
    """Compare with forward completion times, independent of backward reservation logic."""
    rng = Random(20261220)
    ctx = ObservationContext(site=site, conditions=state, now=now)
    # Keep geometry constant to isolate timing and ranking. Real sky tests run separately.
    monkeypatch.setattr("ocs_scheduler.algorithm.constraints.visible", lambda *args: True)
    for run in range(1000):
        batch = []
        for qid in range(1, rng.randint(2, 16)):
            level = rng.choice(["normal"] * 6 + ["L2"] * 3 + ["L0", "L1"])
            deadline = now + timedelta(seconds=rng.randint(150, 9000))
            n = rng.randint(1, 5)
            r = item.request.model_copy(
                update={
                    "request_id": str(qid),
                    "level": level,
                    "priority": rng.randrange(100),
                    "end": deadline,
                    "nframes": n,
                    "samples": 1,
                }
            )
            batch.append(item.model_copy(update={"qid": qid, "request": r, "remaining": n}))
        rng.shuffle(batch)

        def span(i):
            return timedelta(seconds=40 + 64 * i.remaining)

        valid = [i for i in batch if now + span(i) <= i.request.end]
        urgent = sorted(
            (i for i in valid if i.request.level in ("L0", "L1")),
            key=lambda i: (i.request.level, i.qid),
        )
        limited = sorted(
            (i for i in valid if i.request.level == "L2"),
            key=lambda i: (i.request.end, i.request.priority, i.qid),
        )

        def fits(i, jobs=limited):
            finish = now + span(i)
            for job in jobs:
                finish += span(job)
                if finish >= job.request.end:
                    return False
            return True

        def score(i):
            latest = i.request.end - span(i)
            return (min(i.request.priority, (latest - now) // timedelta(minutes=10)), latest, i.qid)

        ordinary = sorted((i for i in valid if i.request.level == "normal" and fits(i)), key=score)
        expected = (urgent or ordinary or limited or [None])[0]
        assert select_next(batch, ctx).item == expected, run
