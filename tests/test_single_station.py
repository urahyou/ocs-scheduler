import socket
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import pytest
from test_database import result

from ocs_scheduler.aaos.protocol import handle, receive, send
from ocs_scheduler.aaos.siu import encode
from ocs_scheduler.algorithm.selector import select_next
from ocs_scheduler.astronomy.visibility import visible
from ocs_scheduler.models import ObservationContext, ObservationRequest, Task
from ocs_scheduler.scheduler import Scheduler


def read(s):
    with s.db.transaction() as repo:
        return repo.candidates()


def pending(req, **fields):
    return ObservationRequest.model_validate(
        req.model_dump() | {"end": None, "samples": 1} | fields
    )


def test_aaos_fields(item, site):
    import astropy.units as u
    from astropy_healpix import HEALPix

    msg = encode(Task(dispatch_id="D1", item=item), site)
    target = msg["TARGET-INFO"]
    assert target["epoch"] == 2000 and target["nside"] == 1024
    hp = HEALPix(nside=1024, order="ring")
    assert target["targ_id"] == hp.lonlat_to_healpix(
        item.request.ra * u.deg, item.request.dec * u.deg
    )
    assert msg["TELESCOPE-INFO"]["nframes"] == 5
    assert msg["TELESCOPE-INFO"]["mode"] == "image"
    assert msg["GENERAL-INFO"]["category"] == "private"
    assert "task_id" not in msg["GENERAL-INFO"]


def test_limits(req, site, now):
    r = pending(req)
    assert not visible(r, site, now.replace(day=18), timedelta(minutes=6))
    assert not visible(pending(req, max_moon_phase=0), site, now, timedelta(minutes=1))
    raw = r.model_dump(exclude={"priority", "cadence_s"})
    assert ObservationRequest(**raw, cadence=0.5).cadence_s == 1800
    assert ObservationRequest(**raw).priority == 10
    for fields in [{"priority": 100}, {"level": "L2"}, {"cadence": 1, "cadence_s": 1}]:
        with pytest.raises(ValueError):
            ObservationRequest(**(raw | fields))


def test_priority_and_l2(req, site, state, now, item):
    ctx = ObservationContext(site=site, conditions=state, now=now)
    high = item.model_copy(update={"request": pending(req, priority=4)})
    urgent = item.model_copy(
        update={"qid": 2, "request": pending(req, priority=80, end=now + timedelta(minutes=8))}
    )
    assert select_next([urgent, high], ctx).item.qid == 2
    later = item.model_copy(
        update={"request": pending(req, level="L2", end=now + timedelta(minutes=30))}
    )
    earlier = urgent.model_copy(
        update={"request": pending(req, level="L2", end=now + timedelta(minutes=15))}
    )
    assert select_next([later, earlier], ctx).item.qid == 2


def test_rollover_and_restart(scheduler, req, now):
    s = scheduler
    s.submit(
        [
            pending(req, level="L0"),
            pending(req, level="L1", request_id="old"),
            pending(req, level="L0", request_id="future", start=now + timedelta(days=3)),
            pending(req, level="L0", request_id="expired", end=now + timedelta(minutes=8)),
        ]
    )
    noon = (now + timedelta(days=1)).replace(hour=4)
    s.clock = lambda: noon - timedelta(seconds=1)
    s.maintain()
    assert [i.request.level for i in read(s)] == ["L0", "L1", "L0"]
    s.clock = lambda: noon
    s.maintain()
    assert [i.request.level for i in read(s)] == ["L1", "normal", "L0"]
    s = Scheduler(s.site, s.db, lambda: noon + timedelta(days=1))
    s.maintain()
    s.maintain()
    assert read(s)[0].request.level == "normal"
    assert read(s)[0].request.category == "ToO"
    with s.db.transaction() as repo:
        repo.cur.execute(
            "SELECT count(*) AS n FROM ocs.events WHERE tel_id=%s AND kind='demotion'",
            (s.site.tel_id,),
        )
        assert repo.cur.fetchone()["n"] == 3


def test_active_protected_and_weather(scheduler, req, now):
    s = scheduler
    s.submit([pending(req, level="L0")])
    first = s.get_next_task("r")
    s.clock = lambda: now + timedelta(days=2)
    s.maintain()
    assert s.query()["active"]["item"]["request"]["level"] == "L0"
    s.report_result(
        result(first, s.clock(), status="INCOMPLETE", actual_nframes=0, reason="WEATHER")
    )
    assert read(s)[0].request.level == "L1"


def test_skipped_nights(scheduler, req, now):
    scheduler.submit([pending(req, level="L0")])
    scheduler.clock = lambda: now + timedelta(days=4)
    scheduler.maintain()
    assert read(scheduler)[0].request.level == "normal"


def test_binding_and_replay(scheduler, req, now):
    s = scheduler
    s.submit([pending(req)])
    task = s.get_next_task("r")
    assert encode(task, s.site)["TARGET-INFO"]["expired"].startswith("0000")
    assert s.get_next_task("r") == task
    assert s.get_next_task("r2").reason == "unresolved_dispatch"
    for _ in range(2):
        s.bind(task.dispatch_id, "81")
        s.bind(task.dispatch_id, "81", now)
    with pytest.raises(ValueError):
        s.bind(task.dispatch_id, "82")
    with pytest.raises(ValueError):
        s.report_result(result(task, now, task_id="82"))
    assert s.get_next_task("r").reason == "duplicate_inquiry"
    s.report_result(result(task, now))
    assert s.lookup(task.dispatch_id)["aaos_task_id"] == "81"


def test_retry_limit(scheduler, req, now):
    s = scheduler
    s.submit([req])
    for i in range(2):
        task = s.get_next_task()
        s.report_result(
            result(
                task,
                now,
                event_id=str(i),
                task_id=str(i + 1),
                status="INCOMPLETE",
                reason="EXPOSURE_FAILED",
                actual_nframes=0,
            )
        )
    assert not read(s)
    with s.db.transaction() as repo:
        repo.cur.execute("SELECT status FROM ocs.queue_items WHERE tel_id=%s", (s.site.tel_id,))
        assert {r["status"] for r in repo.cur.fetchall()} == {"failed"}


def test_stack_and_bonus(scheduler, req, now):
    s = scheduler
    s.submit([pending(req)])
    task = s.get_next_task()
    s.report_result(result(task, now, status="INCOMPLETE", actual_nframes=3, reason="PREEMPTED"))
    assert (read(s)[0].remaining, read(s)[0].bonus) == (2, 0)
    s = Scheduler(
        s.site.model_copy(update={"detector": "different"}), s.db, lambda: now + timedelta(days=1)
    )
    s.maintain()
    s.maintain()
    assert (read(s)[0].remaining, read(s)[0].bonus) == (5, 1)


def test_start_to_start(scheduler, req, now):
    s = scheduler
    s.submit([req])
    task = s.get_next_task()
    end = now + timedelta(minutes=6)
    s.clock = lambda: end
    s.report_result(result(task, end, started_at=now + timedelta(seconds=20)))
    assert read(s)[0].ready_at == now + timedelta(seconds=1820)


def test_revision_and_withdrawal(scheduler, req):
    s = scheduler
    r = pending(req, level="L0", alert_id="grb")
    assert s.submit([r, r.model_copy(update={"request_id": "another"})]) == 1
    assert s.submit([r.model_copy(update={"revision": 2, "nframes": 8})]) == 1
    assert read(s)[0].remaining == 8
    with pytest.raises(ValueError):
        s.withdraw(r.request_id, 1)
    assert s.withdraw(r.request_id, 2) == 1
    assert not read(s)


def test_adapter_exchange(scheduler, req, now):
    def incoming(op, **fields):
        return handle(
            s,
            {
                "GENERAL-INFO": {"operate": op, "request_id": "r"},
                "TELESCOPE-INFO": {"tel_id": s.site.tel_id},
                **fields,
            },
        )

    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, socket.socket(socket.AF_UNIX) as server:
        path = str(Path(tmp) / "station")
        server.bind(path)
        server.listen(2)
        server.settimeout(5)
        s = Scheduler(
            scheduler.site.model_copy(update={"station_socket": path}),
            scheduler.db,
            scheduler.clock,
        )
        assert "TARGET-INFO" not in incoming("request")

        def station():
            for op in ["etc", "control", "query"]:
                client, _ = server.accept()
                with client:
                    msg = receive(client)
                    assert msg["GENERAL-INFO"]["operate"] == op
                    if op == "etc":
                        send(client, {"exptime": 60, "nframes": 5})
                    elif op == "control":
                        assert msg["command"]["action"] == "INTERRUPT"
                        send(client, {"accepted": True, "command_id": msg["command"]["command_id"]})
                    else:
                        send(
                            client,
                            {
                                "dispatch_id": msg["dispatch_id"],
                                "result": result(first, now).model_dump(mode="json"),
                            },
                        )

        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(station)
            raw = req.model_dump(mode="json", exclude={"exptime", "nframes"}) | {"mag_lim": 18}
            incoming("push", request=raw)
            first = s.get_next_task("r")
            reply = incoming(
                "push", request=req.model_dump(mode="json") | {"request_id": "L", "level": "L0"}
            )
            assert reply["control"]["accepted"]
            assert s.query()["active"] is not None
            s.reconcile(first.dispatch_id)
            future.result()
            assert s.query()["active"] is None


def test_receipts_and_l0_timing(scheduler, req, now):
    s = scheduler
    s.submit([pending(req, level="L0", alert_received_at=now - timedelta(seconds=3))])
    d = s.get_next_task("poll").dispatch_id

    def receipt(op, **fields):
        return handle(
            s,
            {
                "GENERAL-INFO": {"operate": op},
                "TELESCOPE-INFO": {"tel_id": s.site.tel_id},
                "receipt": {"dispatch_id": d, "task_id": "81", **fields},
            },
        )

    with pytest.raises(ValueError):
        receipt("sent", dispatched_at=now)
    assert receipt("bind") == {"ack": d}
    assert receipt("sent", dispatched_at=now) == {"ack": d}
    assert s.lookup(d)["alert_response_s"] == 3
    assert s.query()["active"]["dispatch_id"] == d


def test_no_downgrade_of_l2_or_normal(scheduler, req, now):
    s = scheduler
    s.submit(
        [pending(req, level="L2", end=now + timedelta(days=5)), pending(req, request_id="other")]
    )
    s.clock = lambda: now + timedelta(days=2)
    s.maintain()
    assert [i.request.level for i in read(s)] == ["L2", "normal"]
    with pytest.raises(ValueError):
        s.resolve(req.model_dump(mode="json") | {"exptime": None, "mag_lim": 21})


def test_unreleased_or_new_conditions_no_replay(scheduler, req, state):
    s = scheduler
    s.submit([req])
    task = s.get_next_task("r")
    s.observe_conditions(state.model_copy(update={"safe": False}))
    assert s.get_next_task("r").reason == "reconcile_dispatch"
    with pytest.raises(ValueError):
        s.withdraw(req.request_id, 1)
    assert s.query()["active"]["dispatch_id"] == task.dispatch_id
