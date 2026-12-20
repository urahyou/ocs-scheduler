"""One native-endian uint32 length and a UTF-8 JSON object per connection."""

import json
import struct
from typing import Literal

from pydantic import Field

from ..models import Conditions, Identifier, Model, TaskResult, Timestamp
from .siu import encode

HEADER = struct.Struct("=I")
MAX_FRAME = 4096


def read_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ValueError("truncated packet")
        buf.extend(chunk)
    return buf


def receive(sock):
    (n,) = HEADER.unpack(read_exact(sock, HEADER.size))
    if not 1 <= n <= MAX_FRAME:
        raise ValueError("invalid packet length")
    raw = read_exact(sock, n).removesuffix(b"\0")
    obj = json.loads(raw.decode("utf-8"))
    if not isinstance(obj, dict):
        raise TypeError("object required")
    return obj


def send(sock, msg, *, response=True):
    raw = json.dumps(msg, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    if response:
        raw += b"\0"
    if len(raw) > MAX_FRAME:
        raise ValueError("payload too large")
    sock.sendall(HEADER.pack(len(raw)) + raw)


class Header(Model):
    operate: Literal[
        "request", "result", "query", "conditions", "push", "bind", "sent", "withdraw", "reconcile"
    ]
    timestam: str | None = None
    request_id: Identifier | None = None
    dispatch_id: Identifier | None = None


class Receipt(Model):
    dispatch_id: Identifier
    task_id: Identifier
    dispatched_at: Timestamp | None = None


class Withdrawal(Model):
    request_id: Identifier
    revision: int = Field(ge=1)


class Telescope(Model):
    tel_id: int = Field(strict=True)


def handle(scheduler, msg):
    header = Header.model_validate(msg.get("GENERAL-INFO"))
    tel = Telescope.model_validate(msg.get("TELESCOPE-INFO"))
    if tel.tel_id != scheduler.site.tel_id:
        raise ValueError("unknown telescope")
    op = header.operate
    if op == "request":
        return encode(
            scheduler.get_next_task(header.request_id), scheduler.site, native=not header.request_id
        )
    if op in ("bind", "sent"):
        receipt = Receipt.model_validate(msg.get("receipt"))
        if (op == "sent") != (receipt.dispatched_at is not None):
            raise ValueError("receipt time required only for sent")
        scheduler.bind(receipt.dispatch_id, receipt.task_id, receipt.dispatched_at)
        return {"ack": receipt.dispatch_id}
    if op == "withdraw":
        w = Withdrawal.model_validate(msg.get("withdraw"))
        return {"withdrawn": scheduler.withdraw(w.request_id, w.revision)}
    if op == "reconcile":
        if not header.dispatch_id:
            raise ValueError("missing dispatch")
        return scheduler.reconcile(header.dispatch_id)
    if op == "query":
        if header.dispatch_id:
            return {"record": scheduler.lookup(header.dispatch_id)}
        return scheduler.query()
    if op == "conditions":
        scheduler.observe_conditions(Conditions.model_validate(msg.get("conditions")))
    if op == "result":
        result = TaskResult.model_validate(msg.get("result"))
        scheduler.report_result(result)
        return {"ack": result.event_id}
    if op == "push":
        request = scheduler.resolve(msg.get("request"))
        scheduler.submit([request])
        return {"ack": request.request_id, **scheduler.control()}
    if op == "conditions" and scheduler.site.station_socket:
        return {"ack": op, **scheduler.control()}
    return {"ack": op}
