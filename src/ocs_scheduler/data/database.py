"""Each interactive operation is serialized per telescope, including terminal reports."""

from contextlib import contextmanager
from datetime import timedelta
from importlib.resources import files
from uuid import uuid4

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

from ..algorithm.lifecycle import demotions, night
from ..astronomy.duration import duration
from ..models import Conditions, ObservationRequest, QueueItem, Task, TaskResult
from .queue import frames_left


def read_request(raw):
    # Legacy 0.1 stored its default priority as 100 and persisted its own observing limits.
    if raw.get("priority", 10) > 99:
        raw = raw | {"priority": 10 if raw["priority"] == 100 else 99}
    return ObservationRequest(**raw)


def read_result(payload):
    # Read old result JSON without changing 0.1 audit records. All external fields are plural.
    if payload and "actual_nframe" in payload:
        payload = payload.copy()
        payload["actual_nframes"] = payload.pop("actual_nframe")
        payload.setdefault("started_at", None)
    return payload


def read_task(raw):
    item = raw["item"]
    return Task(**(raw | {"item": item | {"request": read_request(item["request"])}}))


class Database:
    def __init__(self, dsn: str, tel_id: int):
        self.dsn = dsn
        self.tel_id = tel_id

    @contextmanager
    def transaction(self):
        connection = psycopg2.connect(self.dsn, connect_timeout=5)
        try:
            with connection, connection.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SET LOCAL lock_timeout TO '5s'")
                cur.execute("SELECT pg_advisory_xact_lock(%s::bigint)", (self.tel_id,))
                yield Repository(cur, self.tel_id)
        finally:
            connection.close()

    def initialize(self):
        with self.transaction() as repo:
            repo.cur.execute(files("ocs_scheduler.data").joinpath("schema.sql").read_text())


class Repository:
    def __init__(self, cur, tel_id):
        self.cur = cur
        self.tel = tel_id

    def event(self, kind, payload, event_id=None):
        self.cur.execute(
            "INSERT INTO ocs.events(tel_id,kind,payload,event_id) VALUES(%s,%s,%s,%s)",
            (self.tel, kind, Json(payload), event_id),
        )

    def conditions(self):
        self.cur.execute(
            """SELECT payload FROM ocs.events WHERE tel_id=%s AND kind='conditions'
                            ORDER BY id DESC LIMIT 1""",
            (self.tel,),
        )
        row = self.cur.fetchone()
        return Conditions(**row["payload"]) if row else None

    def ingest(self, r: ObservationRequest, now):
        data = r.model_dump(mode="json")
        self.cur.execute(
            """SELECT payload FROM ocs.obs_requests WHERE tel_id=%s
            AND (request_id=%s OR payload->>'alert_id'=%s)""",
            (self.tel, r.request_id, r.alert_id),
        )
        matches = self.cur.fetchall()
        if matches:
            if len(matches) != 1:
                raise ValueError("conflicting identities")
            old = read_request(matches[0]["payload"])
            if old.model_copy(update={"request_id": r.request_id}) == r:
                return False
            if (
                old.request_id != r.request_id
                or old.alert_id != r.alert_id
                or r.revision <= old.revision
            ):
                raise ValueError("request_id conflict")
            self.cur.execute(
                """SELECT 1 FROM ocs.queue_items WHERE tel_id=%s AND request_id=%s
                             AND (status!='queued' OR EXISTS
                              (SELECT 1 FROM ocs.tasks t WHERE t.qid=queue_items.qid))""",
                (self.tel, r.request_id),
            )
            if self.cur.fetchone():
                raise ValueError("withdraw unstarted remainder and submit a new request")
            self.event("revision", {"previous": old.model_dump(mode="json"), "next": data})
            self.cur.execute(
                "DELETE FROM ocs.queue_items WHERE tel_id=%s AND request_id=%s",
                (self.tel, r.request_id),
            )
        self.cur.execute(
            """INSERT INTO ocs.obs_requests(tel_id,request_id,payload) VALUES (%s,%s,%s)
               ON CONFLICT(tel_id,request_id) DO UPDATE SET payload=excluded.payload""",
            (self.tel, r.request_id, Json(data)),
        )
        self.cur.execute(
            """INSERT INTO ocs.queue_items(tel_id,request_id,sample,remaining,ready_at,level_since)
            SELECT %s,%s,i,%s,%s,%s FROM generate_series(1,%s) i""",
            (self.tel, r.request_id, r.nframes, r.start, max(now, r.start), r.samples),
        )
        self.event("ingest", data)
        return True

    def withdraw(self, request_id, revision):
        self.cur.execute(
            """SELECT payload FROM ocs.obs_requests WHERE tel_id=%s AND request_id=%s""",
            (self.tel, request_id),
        )
        row = self.cur.fetchone()
        if not row or read_request(row["payload"]).revision != revision:
            raise ValueError("unknown revision")
        self.cur.execute(
            """SELECT 1 FROM ocs.queue_items WHERE tel_id=%s AND request_id=%s
                            AND status='running'""",
            (self.tel, request_id),
        )
        if self.cur.fetchone():
            raise ValueError("settle active dispatch first")
        self.cur.execute(
            """UPDATE ocs.queue_items SET status='withdrawn'
                         WHERE tel_id=%s AND request_id=%s AND status='queued'""",
            (self.tel, request_id),
        )
        count = self.cur.rowcount
        if count:
            self.event("withdraw", {"request_id": request_id, "revision": revision})
        return count

    def candidates(self, *, all_samples=False):
        self.cur.execute(
            """SELECT q.qid,q.sample,q.remaining,q.ready_at,q.planned_order,q.planned_latest,
                      q.current_level,q.bonus,q.failures,q.first_start,r.payload
             FROM ocs.queue_items q JOIN ocs.obs_requests r USING(tel_id,request_id)
             WHERE q.tel_id=%s AND q.status='queued' AND (%s OR NOT EXISTS (
                SELECT 1 FROM ocs.queue_items p WHERE p.tel_id=q.tel_id AND p.request_id=q.request_id
                   AND p.sample<q.sample AND p.status!='done'))
             ORDER BY q.qid""",
            (self.tel, all_samples),
        )
        items = []
        for row in self.cur.fetchall():
            request = read_request(row.pop("payload"))
            if level := row.pop("current_level"):
                request = request.model_copy(
                    update={"level": level, "category": request.category or "ToO"}
                )
            items.append(QueueItem(request=request, **row))
        return items

    def refresh(self, now, site):
        self.cur.execute(
            """UPDATE ocs.queue_items q SET status='expired' FROM ocs.obs_requests r
              WHERE q.tel_id=r.tel_id AND q.request_id=r.request_id AND q.tel_id=%s
              AND q.status='queued' AND (r.payload->>'end')::timestamptz<=%s""",
            (self.tel, now),
        )
        # A changed detector or instrument invalidates a partial stack, never the old record.
        self.cur.execute(
            """SELECT q.qid,r.payload FROM ocs.queue_items q
                    JOIN ocs.obs_requests r USING (tel_id,request_id)
                    WHERE q.tel_id=%s AND q.status='queued'
                    AND q.remaining<(r.payload->>'nframes')::int
                    AND (SELECT ARRAY[t.snapshot#>>'{site,instrument}',t.snapshot#>>'{site,detector}']
                         FROM ocs.tasks t WHERE t.qid=q.qid ORDER BY created_at DESC, (t.snapshot#>>'{item,remaining}')::int LIMIT 1)
                       IS DISTINCT FROM ARRAY[%s,%s]""",
            (self.tel, site.instrument, site.detector),
        )
        for row in self.cur.fetchall():
            self.cur.execute(
                "UPDATE ocs.queue_items SET remaining=%s,first_start=NULL WHERE qid=%s",
                (row["payload"]["nframes"], row["qid"]),
            )
            self.event("reset_stack", {"qid": row["qid"]})
        today = night(now, site)
        self.cur.execute(
            """SELECT q.qid,coalesce(q.current_level,r.payload->>'level') AS level,
                           coalesce(q.level_since,q.ready_at) AS since,q.compensate_after
                           FROM ocs.queue_items q JOIN ocs.obs_requests r USING(tel_id,request_id)
                           WHERE q.tel_id=%s AND q.status='queued'
                           AND (coalesce(q.current_level,r.payload->>'level') IN ('L0','L1')
                                OR q.compensate_after IS NOT NULL)""",
            (self.tel,),
        )
        for row in self.cur.fetchall():
            qid = row["qid"]
            if row["compensate_after"] and night(row["compensate_after"], site) < today:
                self.cur.execute(
                    """UPDATE ocs.queue_items SET bonus=least(99,bonus+1),
                                     compensate_after=NULL WHERE qid=%s""",
                    (qid,),
                )
                self.event("compensation", {"qid": qid, "night": str(today)})
            for level, day in demotions(row["level"], night(row["since"], site), today):
                self.change_level(qid, level, now, "night", day)

    def change_level(self, qid, level, now, reason, day):
        self.cur.execute(
            """UPDATE ocs.queue_items SET current_level=%s,level_since=%s
                           WHERE qid=%s AND status='queued'""",
            (level, now, qid),
        )
        self.event("demotion", {"qid": qid, "level": level, "night": str(day), "reason": reason})

    def save_order(self, ids):
        self.cur.execute(
            """UPDATE ocs.queue_items SET planned_order=NULL,planned_latest=NULL
                         WHERE tel_id=%s AND status='queued'""",
            (self.tel,),
        )
        if ids:
            execute_values(
                self.cur,
                """UPDATE ocs.queue_items q SET planned_order=v.pos,planned_latest=v.latest
                FROM (VALUES %s) AS v(id,pos,tel,latest) WHERE q.qid=v.id AND q.tel_id=v.tel
                AND q.status='queued'""",
                [(qid, i, self.tel, ids[qid]) for i, qid in enumerate(ids, 1)],
            )

    def active(self):
        self.cur.execute(
            """SELECT snapshot FROM ocs.tasks WHERE tel_id=%s AND result IS NULL""", (self.tel,)
        )
        row = self.cur.fetchone()
        return read_task(row["snapshot"]) if row else None

    def lookup(self, dispatch_id):
        self.cur.execute(
            """SELECT dispatch_id,aaos_task_id,result,
                    extract(epoch from dispatched_at -
                    (snapshot#>>'{item,request,alert_received_at}')::timestamptz)::float8
                    AS alert_response_s FROM ocs.tasks
                          WHERE tel_id=%s AND dispatch_id=%s""",
            (self.tel, dispatch_id),
        )
        row = self.cur.fetchone()
        if row:
            row["result"] = read_result(row["result"])
        return row

    def replay(self, inquiry):
        self.cur.execute(
            "SELECT snapshot,result,aaos_task_id FROM ocs.tasks WHERE tel_id=%s AND inquiry=%s",
            (self.tel, inquiry),
        )
        row = self.cur.fetchone()
        if not row:
            return None
        if row["result"] is not None or row["aaos_task_id"] is not None:
            return False
        return read_task(row["snapshot"])

    def dispatch(self, item, inquiry, ctx, reason):
        latest = item.request.deadline - duration(item, ctx.site) if item.request.end else None
        task = Task(dispatch_id=uuid4().hex, item=item, latest_start=latest, site=ctx.site)
        self.cur.execute(
            """UPDATE ocs.queue_items SET status='running'
              WHERE tel_id=%s AND qid=%s AND status='queued' AND remaining=%s""",
            (self.tel, item.qid, item.remaining),
        )
        if self.cur.rowcount != 1:
            raise ValueError("sample changed")
        self.cur.execute(
            """INSERT INTO ocs.tasks(dispatch_id,tel_id,qid,inquiry,snapshot,created_at)
                     VALUES (%s,%s,%s,%s,%s,%s)""",
            (
                task.dispatch_id,
                self.tel,
                item.qid,
                inquiry,
                Json(task.model_dump(mode="json")),
                ctx.now,
            ),
        )
        self.event(
            "dispatch",
            {
                "dispatch_id": task.dispatch_id,
                "reason": reason,
                "context": ctx.model_dump(mode="json"),
            },
        )
        return task

    def bind(self, dispatch_id, task_id, now):
        self.cur.execute(
            """UPDATE ocs.tasks SET aaos_task_id=%s WHERE tel_id=%s
                            AND dispatch_id=%s AND aaos_task_id IS NULL AND result IS NULL""",
            (task_id, self.tel, dispatch_id),
        )
        if self.cur.rowcount:
            self.event(
                "bind", {"dispatch_id": dispatch_id, "task_id": task_id, "at": now.isoformat()}
            )
        else:
            row = self.lookup(dispatch_id)
            if not row or row["aaos_task_id"] != task_id or row["result"] is not None:
                raise ValueError("conflicting or closed dispatch")

    def dispatched(self, dispatch_id, task_id, at, now):
        self.cur.execute(
            """UPDATE ocs.tasks SET dispatched_at=%s WHERE tel_id=%s AND
            dispatch_id=%s AND aaos_task_id=%s AND created_at<=%s AND %s<=%s
            AND (dispatched_at IS NULL OR dispatched_at=%s)""",
            (at, self.tel, dispatch_id, task_id, at, at, now + timedelta(seconds=5), at),
        )
        if not self.cur.rowcount:
            raise ValueError("invalid send receipt")

    def finish(self, result: TaskResult, now, site):
        payload = result.model_dump(mode="json")
        self.cur.execute(
            "SELECT payload FROM ocs.events WHERE tel_id=%s AND event_id=%s",
            (self.tel, result.event_id),
        )
        if previous := self.cur.fetchone():
            if read_result(previous["payload"]) != payload:
                raise ValueError("event_id conflict")
            return
        self.cur.execute(
            """SELECT snapshot,created_at,aaos_task_id FROM ocs.tasks
            WHERE tel_id=%s AND dispatch_id=%s AND result IS NULL FOR UPDATE""",
            (self.tel, result.dispatch_id),
        )
        row = self.cur.fetchone()
        if not row or (row["aaos_task_id"] and row["aaos_task_id"] != result.task_id):
            raise ValueError("no matching active dispatch")
        if (
            not row["created_at"]
            <= (result.started_at or result.ended_at)
            <= result.ended_at
            <= now + timedelta(seconds=5)
        ):
            raise ValueError("invalid execution time")
        item = read_task(row["snapshot"]).item
        r = item.request
        left = frames_left(item, result)
        reason = result.reason.upper()
        failed = reason not in {"PREEMPTED", "WEATHER", "EQUIPMENT", "MANUAL", "NOT_STARTED"}
        failures = item.failures + int(result.status == "INCOMPLETE" and failed)
        status = "done" if not left else ("expired" if now >= r.deadline else "queued")
        if status == "queued" and failures > site.max_retries:
            status = "failed"
        anchor = result.started_at or row["created_at"]
        if item.first_start and r.allow_partial:
            anchor = item.first_start
        first = anchor if r.allow_partial and left < r.nframes else None
        self.cur.execute(
            """UPDATE ocs.tasks SET result=%s,aaos_task_id=%s WHERE dispatch_id=%s""",
            (Json(payload), result.task_id, result.dispatch_id),
        )
        compensate = (
            result.ended_at if reason == "PREEMPTED" and r.level == "normal" and left else None
        )
        self.cur.execute(
            """UPDATE ocs.queue_items SET remaining=%s,status=%s,failures=%s,first_start=%s,
              compensate_after=coalesce(compensate_after,%s) WHERE qid=%s""",
            (left, status, failures, first, compensate, item.qid),
        )
        if status == "failed":
            self.cur.execute(
                """UPDATE ocs.queue_items SET status='failed' WHERE tel_id=%s AND
                request_id=%s AND sample>%s AND status='queued'""",
                (self.tel, r.request_id, item.sample),
            )
            self.event("failed", {"qid": item.qid, "reason": reason, "attempts": failures})
        if (
            status == "queued"
            and r.level == "L0"
            and not result.actual_nframes
            and reason in {"WEATHER", "EQUIPMENT"}
        ):
            self.change_level(item.qid, "L1", result.ended_at, reason, night(result.ended_at, site))
        if not left:
            self.cur.execute(
                """UPDATE ocs.queue_items SET ready_at=greatest(ready_at,%s)
               WHERE tel_id=%s AND request_id=%s AND sample=%s""",
                (
                    max(result.ended_at, anchor + timedelta(seconds=r.cadence_s)),
                    self.tel,
                    r.request_id,
                    item.sample + 1,
                ),
            )
        self.event("result", payload, result.event_id)
