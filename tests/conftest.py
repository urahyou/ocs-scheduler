import json
import os
import secrets
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from ocs_scheduler.models import Conditions, ObservationRequest, QueueItem, Site

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def now():
    return datetime.fromisoformat("2026-12-14T14:00:00Z")


@pytest.fixture
def site():
    return Site(**yaml.safe_load((ROOT / "config/scheduler.yaml").read_text()))


@pytest.fixture
def state():
    return Conditions.model_validate_json((ROOT / "examples/conditions.json").read_bytes())


@pytest.fixture
def req():
    return ObservationRequest(**json.loads((ROOT / "examples/requests.json").read_text())[0])


@pytest.fixture
def item(req):
    return QueueItem(qid=1, request=req, sample=1, remaining=req.nframes, ready_at=req.start)


@pytest.fixture
def scheduler(site, now, state):
    dsn = os.getenv("OCS_TEST_DSN")
    if not dsn:
        pytest.skip("set OCS_TEST_DSN for PostgreSQL integration tests")
    import psycopg2

    from ocs_scheduler.data.database import Database
    from ocs_scheduler.scheduler import Scheduler

    tel = secrets.randbelow(10**9) + 10**9
    site = site.model_copy(update={"tel_id": tel})
    db = Database(dsn, tel)
    db.initialize()
    s = Scheduler(site, db, lambda: now)
    s.observe_conditions(state)
    yield s
    conn = psycopg2.connect(dsn)
    try:
        with conn, conn.cursor() as cur:
            for table in ("events", "tasks", "queue_items", "obs_requests"):
                cur.execute(f"DELETE FROM ocs.{table} WHERE tel_id=%s", (tel,))
    finally:
        conn.close()
