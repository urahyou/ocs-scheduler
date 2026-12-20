import argparse
import json
import os
from pathlib import Path

import yaml
from pydantic import AwareDatetime, TypeAdapter

from .aaos.server import Server
from .data.database import Database
from .models import Conditions, Site, TaskResult
from .scheduler import Scheduler


def main():
    parser = argparse.ArgumentParser(description="AAOS telescope scheduler")
    parser.add_argument("--config", type=Path, default=Path("config/scheduler.yaml"))
    cmd = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "query"):
        cmd.add_parser(name)
    for name in ("load", "conditions", "result"):
        cmd.add_parser(name).add_argument("file", type=Path)
    plan = cmd.add_parser("plan")
    plan.add_argument("start")
    plan.add_argument("end")
    cmd.add_parser("serve").add_argument("--socket", type=Path, required=True)
    args = parser.parse_args()
    site = Site.model_validate(yaml.safe_load(args.config.read_text()))
    if not os.getenv("OCS_DSN"):
        parser.error("set OCS_DSN to a dedicated PostgreSQL database")
    db = Database(os.environ["OCS_DSN"], site.tel_id)
    scheduler = Scheduler(site, db)
    match args.command:
        case "init":
            db.initialize()
        case "load":
            requests = [
                scheduler.resolve(r)
                for r in TypeAdapter(list[dict]).validate_json(args.file.read_bytes())
            ]
            print(scheduler.submit(requests))
            if site.station_socket:
                scheduler.control()
        case "conditions":
            scheduler.observe_conditions(Conditions.model_validate_json(args.file.read_bytes()))
        case "result":
            scheduler.report_result(TaskResult.model_validate_json(args.file.read_bytes()))
        case "plan":
            dt = TypeAdapter(AwareDatetime)
            print(
                scheduler.prepare_night(
                    dt.validate_python(args.start), dt.validate_python(args.end)
                )
            )
        case "query":
            print(json.dumps(scheduler.query(), ensure_ascii=False, indent=2))
        case "serve":
            with Server(args.socket, scheduler) as server:
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass


if __name__ == "__main__":
    main()
