"""Replay the 2 m example CSV. Each night has its own queue and synthetic telemetry."""

import argparse
import csv
from collections import Counter, defaultdict
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from ocs_scheduler.algorithm import prepare_night, select_next
from ocs_scheduler.astronomy.duration import duration
from ocs_scheduler.models import Conditions, ObservationContext, ObservationRequest, QueueItem, Site


def replay(plan, config, output, *, imaging_only=False, window_order=False):
    with plan.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows or len({r["SUN_LIM"] for r in rows}) != 1:
        raise ValueError("expected a nonempty plan with a shared sun limit")
    # Synthetic capabilities, not the deployed configuration.
    settings = yaml.safe_load(config.read_text())
    modes = ["image"] if imaging_only else ["image", "spectral"]
    site = Site(
        **(
            settings
            | {
                "modes": modes,
                "filters": sorted({r["FILTER"] for r in rows if r["MODE"] in modes}),
                "max_sun_alt": float(rows[0]["SUN_LIM"]),
                "retry_s": 600,
            }
        )
    )
    by_night = defaultdict(list)
    for qid, row in enumerate(rows, 1):
        if float(row["EPOCH"]) != 2000 or int(row["NSAMPLE"]) != 1:
            raise ValueError("this example expects J2000 and one sample per row")
        start = datetime.combine(
            datetime.fromisoformat(row["OBS_DATE"]).date(), time(18), ZoneInfo(site.timezone)
        )
        request = ObservationRequest(
            request_id=f"row-{qid}",
            target=row["TARGNAME"],
            ra=row["TARG_RA"],
            dec=row["TARG_DEC"],
            filter=row["FILTER"],
            mode=row["MODE"],
            priority=row["PRIORITY"],
            exptime=row["EXPTIME"],
            nframes=row["NFRAME"],
            level=row["LEVEL"],
            start=start,
            end=min(start + timedelta(hours=14), datetime.fromisoformat(row["EXPIRED"])),
            min_moon_sep=row["MODI_LIM"],
            max_airmass=row["AM_LIM"],
            max_moon_phase=row["MOPH_LIM"],
        )
        by_night[start].append(
            QueueItem(qid=qid, request=request, sample=1, remaining=request.nframes, ready_at=start)
        )

    counts = Counter()
    with output.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "night",
                "qid",
                "target",
                "mode",
                "filter",
                "level",
                "outcome",
                "start_utc",
                "end_utc",
                "nframes",
            ]
        )

        def record(item, status, begin=None, end=None):
            r = item.request
            counts[status, r.mode] += 1
            writer.writerow(
                [
                    start.date(),
                    original_ids[item.qid],
                    r.target,
                    r.mode,
                    r.filter,
                    r.level,
                    status,
                    begin.isoformat() if begin else "",
                    end.isoformat() if end else "",
                    item.remaining if begin else 0,
                ]
            )

        for start, items in sorted(by_night.items()):
            now = items[0].request.start
            stop = now + timedelta(hours=14)
            if window_order:
                if any(i.request.level != "L1" for i in items):
                    raise ValueError("the experimental comparison uses an all-L1 plan")
                # Derive a latest feasible start with the same geometry as the regular planner.
                planning = [
                    i.model_copy(
                        update={"request": i.request.model_copy(update={"level": "normal"})}
                    )
                    for i in items
                ]
                latest = prepare_night(planning, site, now, stop)
                items.sort(key=lambda i: (latest.get(i.qid, stop), i.qid))
                original_ids = {rank: i.qid for rank, i in enumerate(items, 1)}
                items = [i.model_copy(update={"qid": rank}) for rank, i in enumerate(items, 1)]
            else:
                original_ids = {i.qid: i.qid for i in items}
            while items and now < stop:
                c = Conditions(observed_at=now, safe=True, automatic=True, idle=True, cloud_pct=0)
                decision = select_next(items, ObservationContext(site=site, now=now, conditions=c))
                if decision.item is None:
                    assert decision.retry_at > now
                    now = decision.retry_at
                    continue
                item = decision.item
                finish = now + duration(item, site)
                assert now < finish <= item.request.deadline and item.request.mode in site.modes
                record(item, "scheduled", now, finish)
                items.remove(item)
                now = finish
            for item in items:
                record(
                    item, "unsupported" if item.request.mode not in site.modes else "not_scheduled"
                )
    assert sum(counts.values()) == len(rows)
    print(f"{len(rows)} requests / {len(by_night)} nights", dict(counts))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--imaging-only", action="store_true")
    parser.add_argument(
        "--window-order",
        action="store_true",
        help="experimental L1 admission order by latest start",
    )
    args = parser.parse_args()
    if args.plan.resolve() == args.output.resolve():
        parser.error("output must differ from the input plan")
    replay(
        args.plan,
        Path(__file__).resolve().parents[1] / "config/scheduler.yaml",
        args.output,
        imaging_only=args.imaging_only,
        window_order=args.window_order,
    )
