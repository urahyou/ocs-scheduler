"""Send an AAOS native request or a proposed extension from a JSON file."""

import argparse
import json
import socket
from datetime import UTC, datetime
from pathlib import Path

from ocs_scheduler.aaos.protocol import receive, send

parser = argparse.ArgumentParser()
parser.add_argument("socket")
parser.add_argument("--tel-id", type=int, default=1001)
parser.add_argument("--message", type=Path)
args = parser.parse_args()
msg = {
    "GENERAL-INFO": {"operate": "request", "timestam": datetime.now(UTC).isoformat()},
    "TELESCOPE-INFO": {"tel_id": args.tel_id},
}
if args.message:
    msg = json.loads(args.message.read_text())
with socket.socket(socket.AF_UNIX) as sock:
    sock.settimeout(10)
    sock.connect(args.socket)
    send(sock, msg, response=False)
    print(json.dumps(receive(sock), ensure_ascii=False, indent=2))
