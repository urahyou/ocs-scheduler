import socket
import tempfile
import threading
from pathlib import Path

import pytest

from ocs_scheduler.aaos.protocol import HEADER, receive, send
from ocs_scheduler.aaos.server import Server


def test_bad_length():
    a, b = socket.socketpair()
    with a, b:
        a.sendall(HEADER.pack(4097))
        with pytest.raises(ValueError):
            receive(b)


def test_socket_exchange(scheduler, req, now):
    s = scheduler
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        path = str(Path(directory) / "aaos.sock")
        with Server(path, s) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            def exchange(op, **kwargs):
                with socket.socket(socket.AF_UNIX) as client:
                    client.settimeout(10)
                    client.connect(path)
                    send(
                        client,
                        {
                            "GENERAL-INFO": {"operate": op, "timestam": now.isoformat()},
                            "TELESCOPE-INFO": {"tel_id": s.site.tel_id},
                            **kwargs,
                        },
                        response=False,
                    )
                    return receive(client)

            try:
                assert exchange("request")["TARGET-INFO"]["targname"] == "daytime"
                assert "error" in exchange("request", **{"TELESCOPE-INFO": {"tel_id": 2}})
                assert (
                    exchange("push", request=req.model_dump(mode="json"))["ack"] == req.request_id
                )
                task = exchange("request")
                assert task["TELESCOPE-INFO"]["nframes"] == 5
                assert "task_id" not in task["GENERAL-INFO"]
                assert exchange("request")["OCS"]["action"] == "WAIT"
                result = {
                    "dispatch_id": task["GENERAL-INFO"]["dispatch_id"],
                    "task_id": "81",
                    "event_id": "E1",
                    "ended_at": now.isoformat(),
                    "actual_nframes": 5,
                    "status": "COMPLETE",
                    "released": True,
                }
                for _ in range(2):
                    assert exchange("result", result=result) == {"ack": "E1"}
                assert exchange("query")["active"] is None
            finally:
                server.shutdown()
                thread.join()
        assert not Path(path).exists()
