from datetime import UTC, datetime

from .aaos.station import call
from .algorithm.constraints import eligible, unavailable
from .algorithm.planner import prepare_night
from .algorithm.selector import select_next, wait
from .algorithm.too import should_preempt
from .data.database import Database
from .models import (
    Conditions,
    Decision,
    ObservationContext,
    ObservationRequest,
    Site,
    Task,
    TaskResult,
)


def utc_now():
    return datetime.now(UTC)


class Scheduler:
    def __init__(self, site: Site, db: Database, clock=utc_now):
        if db.tel_id != site.tel_id:
            raise ValueError("site mismatch")
        self.site = site
        self.db = db
        self.clock = clock

    def resolve(self, raw):
        if not isinstance(raw, dict):
            raise TypeError("request must be an object")
        if raw.get("exptime") is None and raw.get("mag_lim") is not None:
            proposal = ObservationRequest.model_validate(
                raw | {"exptime": 1, "nframes": raw.get("nframes") or 1}
            )
            reply = call(self.site, "etc", request=raw)
            if not {"exptime", "nframes"} <= reply.keys():
                raise ValueError("missing ETC solution")
            plan = ObservationRequest.model_validate(
                raw | {k: reply[k] for k in ("exptime", "nframes")}
            )
            if plan.nframes * plan.exptime > 7200 or proposal.mode not in self.site.modes:
                raise ValueError("unsupported ETC solution")
            return plan
        return ObservationRequest.model_validate(raw)

    def withdraw(self, request_id, revision):
        with self.db.transaction() as repo:
            return repo.withdraw(request_id, revision)

    def bind(self, dispatch_id, task_id, dispatched_at=None):
        with self.db.transaction() as repo:
            if dispatched_at is None:
                repo.bind(dispatch_id, task_id, self.clock())
            else:
                repo.dispatched(dispatch_id, task_id, dispatched_at, self.clock())

    def submit(self, requests):
        with self.db.transaction() as repo:
            return sum(repo.ingest(r, self.clock()) for r in requests)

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
            repo.refresh(self.clock(), self.site)
            items = repo.candidates(all_samples=True)
        # A daytime grid calculation must never hold the telescope lock.
        order = prepare_night(items, self.site, start, end)
        with self.db.transaction() as repo:
            repo.save_order(order)
        return list(order)

    def context(self, repo):
        return ObservationContext(site=self.site, conditions=repo.conditions(), now=self.clock())

    def replay(self, repo, inquiry, ctx):
        if not inquiry:
            return None
        previous = repo.replay(inquiry)
        if previous is False:
            return wait(ctx, "duplicate_inquiry")
        if previous and (
            previous.site != ctx.site or unavailable(ctx) or not eligible(previous.item, ctx)
        ):
            return wait(ctx, "reconcile_dispatch")
        return previous

    def get_next_task(self, inquiry=None) -> Decision | Task:
        with self.db.transaction() as repo:
            ctx = self.context(repo)
            repo.refresh(ctx.now, self.site)
            if previous := self.replay(repo, inquiry, ctx):
                return previous
            if repo.active():
                return wait(ctx, "unresolved_dispatch")
            items = repo.candidates()
        decision = select_next(items, ctx)
        if decision.item is None:
            return decision
        with self.db.transaction() as repo:
            current = self.context(repo)
            repo.refresh(current.now, self.site)
            if previous := self.replay(repo, inquiry, current):
                return previous
            if repo.active():
                return wait(current, "already_dispatched")
            if current.conditions != ctx.conditions or items != repo.candidates():
                return wait(current, "inputs_changed")
            if unavailable(current) or not eligible(decision.item, current):
                return wait(current, "conditions_changed")
            return repo.dispatch(decision.item, inquiry, current, decision.reason)

    def report_result(self, result: TaskResult):
        with self.db.transaction() as repo:
            repo.finish(result, self.clock(), self.site)

    def lookup(self, dispatch_id):
        with self.db.transaction() as repo:
            return repo.lookup(dispatch_id)

    def reconcile(self, dispatch_id):
        record = self.lookup(dispatch_id)
        if not record:
            raise ValueError("unknown dispatch")
        reply = call(self.site, "query", dispatch_id=dispatch_id)
        if reply.get("dispatch_id") != dispatch_id:
            raise ValueError("station dispatch mismatch")
        if reply.get("result") is not None:
            result = TaskResult.model_validate(reply["result"])
            if result.dispatch_id != dispatch_id:
                raise ValueError("station result mismatch")
            self.report_result(result)
        return reply

    def maintain(self):
        with self.db.transaction() as repo:
            repo.refresh(self.clock(), self.site)

    def control(self):
        response = self.query()
        command = response["advice"]
        if command and self.site.station_socket:
            key = f"{command['action']}-{command.get('dispatch_id', 'idle')}-{command['qid']}"
            command["command_id"] = key
            try:
                reply = call(self.site, "control", command=command)
                if reply.get("command_id") != key or type(reply.get("accepted")) is not bool:
                    raise ValueError("unconfirmed control")
            except (ValueError, OSError):
                reply = {"command_id": key, "accepted": None}
            with self.db.transaction() as repo:
                repo.event("control", {"command": command, "response": reply})
            response["control"] = reply
        return response

    def query(self):
        with self.db.transaction() as repo:
            repo.refresh(self.clock(), self.site)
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
