"""Run a single fixed-time selection without starting a server or writing to a database."""

from pathlib import Path

import yaml
from pydantic import TypeAdapter

from ocs_scheduler.algorithm.selector import select_next
from ocs_scheduler.models import Conditions, ObservationContext, ObservationRequest, QueueItem, Site

here = Path(__file__).resolve().parent
site = Site(**yaml.safe_load((here.parent / "config/scheduler.yaml").read_text()))
state = Conditions.model_validate_json((here / "conditions.json").read_bytes())
ctx = ObservationContext(site=site, now=state.observed_at, conditions=state)
requests = TypeAdapter(list[ObservationRequest]).validate_json(
    (here / "requests.json").read_bytes()
)
items = [
    QueueItem(qid=i, request=r, sample=1, remaining=r.nframes, ready_at=r.start)
    for i, r in enumerate(requests, 1)
]
print(select_next(items, ctx).model_dump_json(indent=2))
