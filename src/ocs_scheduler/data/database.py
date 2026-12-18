"""Each interactive operation is serialized per telescope, including terminal reports."""

from contextlib import contextmanager
from datetime import timedelta
from importlib.resources import files
from uuid import uuid4

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

from ..models import Conditions, ObservationRequest, QueueItem, Task, TaskResult
from .queue import frames_left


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

    def ingest(self, r: ObservationRequest):
        data = r.model_dump(mode="json")
        self.cur.execute(
            """SELECT payload FROM ocs.obs_requests WHERE tel_id=%s AND request_id=%s""",
            (self.tel, r.request_id),
        )
        if existing := self.cur.fetchone():
            if ObservationRequest(**existing["payload"]) != r:
                raise ValueError("request_id conflict")
            return False
        self.cur.execute(
            "INSERT INTO ocs.obs_requests(tel_id,request_id,payload) VALUES (%s,%s,%s)",
            (self.tel, r.request_id, Json(data)),
        )
        self.cur.execute(
            """INSERT INTO ocs.queue_items(tel_id,request_id,sample,remaining,ready_at)
            SELECT %s,%s,i,%s,%s FROM generate_series(1,%s) i""",
            (self.tel, r.request_id, r.nframes, r.start, r.samples),
        )
        self.event("ingest", {"request_id": r.request_id})
        return True

    def candidates(self, *, all_samples=False):
        self.cur.execute(
            """SELECT q.qid,q.sample,q.remaining,q.ready_at,q.planned_order,q.planned_latest,r.payload
             FROM ocs.queue_items q JOIN ocs.obs_requests r USING(tel_id,request_id)
             WHERE q.tel_id=%s AND q.status='queued' AND (%s OR NOT EXISTS (
                SELECT 1 FROM ocs.queue_items p WHERE p.tel_id=q.tel_id AND p.request_id=q.request_id
                   AND p.sample<q.sample AND p.status!='done'))
             ORDER BY q.qid""",
            (self.tel, all_samples),
        )
        return [QueueItem(request=row.pop("payload"), **row) for row in self.cur.fetchall()]

    def expire(self, now):
        self.cur.execute(
            """UPDATE ocs.queue_items q SET status='expired' FROM ocs.obs_requests r
              WHERE q.tel_id=r.tel_id AND q.request_id=r.request_id AND q.tel_id=%s
              AND q.status='queued' AND (r.payload->>'end')::timestamptz<=%s""",
            (self.tel, now),
        )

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
        return Task(**row["snapshot"]) if row else None

    def lookup(self, dispatch_id):
        self.cur.execute(
            """SELECT dispatch_id,aaos_task_id,result FROM ocs.tasks
                          WHERE tel_id=%s AND dispatch_id=%s""",
            (self.tel, dispatch_id),
        )
        return self.cur.fetchone()

    def seen(self, inquiry):
        self.cur.execute(
            "SELECT 1 FROM ocs.tasks WHERE tel_id=%s AND inquiry=%s", (self.tel, inquiry)
        )
        return self.cur.fetchone() is not None

    def dispatch(self, item, inquiry, ctx, reason):
        task = Task(dispatch_id=uuid4().hex, item=item)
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

    def finish(self, result: TaskResult, now):
        payload = result.model_dump(mode="json")
        self.cur.execute(
            "SELECT payload FROM ocs.events WHERE tel_id=%s AND event_id=%s",
            (self.tel, result.event_id),
        )
        if previous := self.cur.fetchone():
            if previous["payload"] != payload:
                raise ValueError("event_id conflict")
            return
        self.cur.execute(
            """SELECT snapshot,created_at FROM ocs.tasks
            WHERE tel_id=%s AND dispatch_id=%s AND result IS NULL FOR UPDATE""",
            (self.tel, result.dispatch_id),
        )
        row = self.cur.fetchone()
        if not row:
            raise ValueError("no matching active dispatch")
        if not row["created_at"] <= result.ended_at <= now + timedelta(seconds=5):
            raise ValueError("invalid end time")
        item = Task(**row["snapshot"]).item
        left = frames_left(item, result)
        status = "done" if not left else ("expired" if now >= item.request.end else "queued")
        self.cur.execute(
            """UPDATE ocs.tasks SET result=%s,aaos_task_id=%s WHERE dispatch_id=%s""",
            (Json(payload), result.task_id, result.dispatch_id),
        )
        self.cur.execute(
            "UPDATE ocs.queue_items SET remaining=%s,status=%s WHERE qid=%s",
            (left, status, item.qid),
        )
        if not left:
            self.cur.execute(
                """UPDATE ocs.queue_items SET ready_at=greatest(ready_at,%s)
               WHERE tel_id=%s AND request_id=%s AND sample=%s""",
                (
                    result.ended_at + timedelta(seconds=item.request.cadence_s),
                    self.tel,
                    item.request.request_id,
                    item.sample + 1,
                ),
            )
        self.event("result", payload, result.event_id)
