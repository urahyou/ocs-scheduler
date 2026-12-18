from datetime import UTC, datetime

from .algorithm.constraints import eligible, unavailable
from .algorithm.planner import prepare_night
from .algorithm.selector import select_next, wait
from .algorithm.too import should_preempt
from .data.database import Database
from .models import Conditions, Decision, ObservationContext, Site, Task, TaskResult


def utc_now():
    return datetime.now(UTC)


class Scheduler:
    def __init__(self, site: Site, db: Database, clock=utc_now):
        if db.tel_id != site.tel_id:
            raise ValueError("site mismatch")
        self.site = site
        self.db = db
        self.clock = clock

    def submit(self, requests):
        with self.db.transaction() as repo:
            return sum(repo.ingest(r) for r in requests)

    def observe_conditions(self, state: Conditions):
        with self.db.transaction() as repo:
            previous = repo.conditions()
            if state.observed_at > self.clock() or (
                previous and state.observed_at < previous.observed_at
            ):
                raise ValueError("out of order conditions")
            repo.event("conditions", state.model_dump(mode="json"))

    def prepare_night(self, start, end):
        with self.db.transaction() as repo:
            items = repo.candidates(all_samples=True)
        # A daytime grid calculation must never hold the telescope lock.
        order = prepare_night(items, self.site, start, end)
        with self.db.transaction() as repo:
            repo.save_order(order)
        return list(order)

    def context(self, repo):
        return ObservationContext(site=self.site, conditions=repo.conditions(), now=self.clock())

    def get_next_task(self, inquiry=None) -> Decision | Task:
        with self.db.transaction() as repo:
            ctx = self.context(repo)
            if inquiry and repo.seen(inquiry):
                return wait(ctx, "duplicate_inquiry")
            if repo.active():
                return wait(ctx, "unresolved_dispatch")
            repo.expire(ctx.now)
            items = repo.candidates()
        decision = select_next(items, ctx)
        if decision.item is None:
            return decision
        with self.db.transaction() as repo:
            current = self.context(repo)
            if repo.active() or (inquiry and repo.seen(inquiry)):
                return wait(current, "already_dispatched")
            if current.conditions != ctx.conditions or items != repo.candidates():
                return wait(current, "inputs_changed")
            if unavailable(current) or not eligible(decision.item, current):
                return wait(current, "conditions_changed")
            return repo.dispatch(decision.item, inquiry, current, decision.reason)

    def report_result(self, result: TaskResult):
        with self.db.transaction() as repo:
            repo.finish(result, self.clock())

    def lookup(self, dispatch_id):
        with self.db.transaction() as repo:
            return repo.lookup(dispatch_id)

    def query(self):
        with self.db.transaction() as repo:
            task = repo.active()
            ctx = self.context(repo)
            items = repo.candidates()
        advice = None
        if not unavailable(ctx, require_idle=False):
            for alert in items:
                if alert.request.level != "L0" or not eligible(alert, ctx):
                    continue
                if task and should_preempt(task.item, alert):
                    advice = {
                        "action": "INTERRUPT",
                        "dispatch_id": task.dispatch_id,
                        "qid": alert.qid,
                    }
                elif task is None and ctx.conditions.idle:
                    advice = {"action": "WAKEUP", "qid": alert.qid}
                break
        return {"active": task.model_dump(mode="json") if task else None, "advice": advice}
