"""Local trusted adapter. Place the socket inside a private station directory."""

import logging
import os
import socketserver
import time
from pathlib import Path

import psycopg2

from .protocol import handle, receive, send

logger = logging.getLogger(__name__)


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        sock = self.request
        sock.settimeout(5)
        try:
            msg = receive(sock)
            answer = handle(self.server.scheduler, msg)
        except (ValueError, TypeError, RecursionError, OverflowError):
            answer = {"error": "invalid or conflicting request"}
        except psycopg2.Error as exc:
            logger.error("database operation failed (%s)", exc.pgcode)
            answer = {"error": "database unavailable or conflicting record"}
        except OSError:
            return
        try:
            send(sock, answer)
        except OSError:
            logger.warning("reply lost, keeping any active reservation")


class Server(socketserver.ThreadingUnixStreamServer):
    def __init__(self, path, scheduler):
        self.scheduler = scheduler
        self.next_refresh = 0
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.path.parent.stat().st_mode & 0o077:
            raise ValueError("use a private socket directory (0700)")
        super().__init__(str(path), Handler)
        os.chmod(self.path, 0o600)
        self.inode = self.path.lstat().st_ino

    def service_actions(self):
        if time.monotonic() >= self.next_refresh:
            self.next_refresh = time.monotonic() + 60
            try:
                self.scheduler.maintain()
            except psycopg2.Error:
                logger.exception("could not refresh observing night")

    def server_close(self):
        super().server_close()
        if hasattr(self, "inode") and self.path.exists() and self.path.lstat().st_ino == self.inode:
            self.path.unlink()
