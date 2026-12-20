"""Optional site-side adapter. No socket call holds the database lock."""

import socket

from .protocol import receive, send


def call(site, operation, **fields):
    try:
        return _exchange(site, operation, **fields)
    except OSError as error:
        raise ValueError("station adapter unavailable") from error


def _exchange(site, operation, **fields):
    if not site.station_socket:
        raise ValueError("station adapter is not configured")
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(2)
        client.connect(site.station_socket)
        send(
            client,
            {
                "GENERAL-INFO": {"operate": operation},
                "TELESCOPE-INFO": {"tel_id": site.tel_id},
                **fields,
            },
            response=False,
        )
        reply = receive(client)
    if "error" in reply:
        raise ValueError("station rejected request")
    return reply
