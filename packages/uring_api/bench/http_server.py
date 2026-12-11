#!/usr/bin/env python3
"""Callback HTTP server on a raw uring ring.

This process exists to exercise the ring under load. It is not a robust
server: a failed prepare drops the connection object and can leave the
accepted fd open, and the exception handler keeps accepting.

One multishot accept feeds a connection object. That object is a state
machine driven only by the ring callback: recv into a caller-owned buffer
until the header block ends, send one fixed response, then recv again.
Bytes already read past that header stay buffered, so a second request on
the same connection is answered without waiting. A recv of 0 closes the fd
with ``prepare_close_nowait``, which does not deliver a callback.

The body matches the tealetio light bench. ``--keep-alive`` (the default)
sends ``Connection: keep-alive`` and, after that response, recvs the next
request on the same fd. ``--no-keep-alive`` sends ``Connection: close`` and
closes the fd from the send completion, with no further recv. wrk speaks
HTTP/1.1 and reuses a connection when the response says keep-alive.

``--workers 0`` reaps on this thread with ``ring.wait()``. A positive
count starts that many ``serve_completions()`` threads. This process
submits the initial accept. Later recv and send SQEs are filled from
the callback. On the default SQPOLL ring those are published when the
callback returns. A plain ring publishes them when a sleep lands on the
floor.

::

    python packages/uring_api/bench/http_server.py --port 8080 --workers 2
    wrk -t4 -c256 -d10s --latency http://127.0.0.1:8080/
"""

from __future__ import annotations

import argparse
import socket
import sys
import threading
import traceback

import uring_api

# Same body as the tealetio light HTTP bench. wrk does not pipeline.
_BODY = b"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>tealetio bench</title>
</head>
<body>
  <h1>tealetio HTTP benchmark</h1>
  <p>Static HTML payload for wrk load tests.</p>
  <p>Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed non risus.
  Suspendisse lectus tortor, dignissim sit amet, adipiscing nec, ultricies sed,
  dolor. Cras elementum ultrices diam. Maecenas ligula massa, varius a, semper
  congue, euismod non, mi. Proin porttitor, orci nec nonummy molestie, enim est
  eleifend mi, non fermentum diam nisl sit amet erat.</p>
</body>
</html>
"""


def _response(connection: bytes) -> bytes:
    return (
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: text/html; charset=utf-8\r\n"
        b"Content-Length: " + str(len(_BODY)).encode("ascii") + b"\r\n" + connection + b"\r\n" + _BODY
    )


RESPONSE_KEEPALIVE = _response(b"Connection: keep-alive\r\n")
RESPONSE_CLOSE = _response(b"Connection: close\r\n")

_HEADER_END = b"\r\n\r\n"
_RECV_BYTES = 8192
_MAX_REQUEST = 65536
_ACCEPT_FLAGS = socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC | uring_api.ACCEPT_TCP_NODELAY


def _report_exception(context: dict[str, object]) -> None:
    exc = context.get("exception")
    if isinstance(exc, BaseException):
        traceback.print_exception(type(exc), exc, exc.__traceback__)
        return
    print(context.get("message", context), file=sys.stderr, flush=True)


class Conn:
    """One accepted fd. At most one recv or send is armed."""

    def __init__(self, ring: uring_api.Ring, fd: int, *, send_all: bool = False, keep_alive: bool = True) -> None:
        self.ring = ring
        self.fd = fd
        self.send_all = send_all
        self.keep_alive = keep_alive
        self.response = RESPONSE_KEEPALIVE if keep_alive else RESPONSE_CLOSE
        self.scratch = bytearray(_RECV_BYTES)
        self.pending = bytearray()
        self.sent = 0
        self._send_buf: bytes | None = None
        self._live = True

    def arm_recv(self) -> None:
        self.ring.prepare_recv(self.fd, self.scratch, 0, self)

    def arm_send(self) -> None:
        # the full response is the common case. a short write keeps the tail alive
        # on this object until that completion returns.
        buf = self.response if self.sent == 0 else self.response[self.sent :]
        self._send_buf = buf
        # send_all consumes short writes inside the ring and completes once
        if self.send_all:
            self.ring.prepare_send_all(self.fd, buf, 0, self)
            return
        self.ring.prepare_send(self.fd, buf, 0, self)

    def close(self) -> None:
        if not self._live:
            return
        self._live = False
        self._send_buf = None
        self.ring.prepare_close_nowait(self.fd)

    def on_recv(self, completion: uring_api.Completion) -> None:
        if not self._live:
            return
        n = completion.res
        if n <= 0:
            self.close()
            return
        self.pending.extend(self.scratch[:n])
        self._respond_if_ready()

    def _respond_if_ready(self) -> None:
        end = self.pending.find(_HEADER_END)
        if end < 0:
            if len(self.pending) > _MAX_REQUEST:
                self.close()
                return
            self.arm_recv()
            return
        # leave a pipelined tail in place. wrk sends the next request only
        # after this response, so the tail is usually empty.
        del self.pending[: end + len(_HEADER_END)]
        self.sent = 0
        self.arm_send()

    def on_send(self, completion: uring_api.Completion) -> None:
        if not self._live:
            return
        n = completion.res
        if n <= 0:
            self.close()
            return
        self.sent += n
        if self.sent < len(self.response):
            self.arm_send()
            return
        # only keep-alive reads another request. close mode ends the fd here.
        if self.keep_alive:
            self._respond_if_ready()
            return
        self.close()


class Server:
    """Multishot accept plus the per-connection callback."""

    def __init__(
        self,
        ring: uring_api.Ring,
        listener: socket.socket,
        *,
        send_all: bool = False,
        keep_alive: bool = True,
    ) -> None:
        self.ring = ring
        self.listener = listener
        self.send_all = send_all
        self.keep_alive = keep_alive
        self._stopped = False

    def arm_accept(self) -> None:
        self.ring.prepare_accept_multishot(self.listener.fileno(), _ACCEPT_FLAGS, None)

    def stop(self) -> None:
        self._stopped = True

    def on_completion(self, completion: uring_api.Completion) -> None:
        kind = completion.kind
        if kind == uring_api.COMPLETION_KIND_ACCEPT:
            self._on_accept(completion)
            return
        conn = completion.user_data
        if kind == uring_api.COMPLETION_KIND_RECV:
            conn.on_recv(completion)
            return
        if kind in (uring_api.COMPLETION_KIND_SEND, uring_api.COMPLETION_KIND_SEND_ALL):
            conn.on_send(completion)

    def _on_accept(self, completion: uring_api.Completion) -> None:
        if completion.res >= 0:
            Conn(
                self.ring,
                completion.res,
                send_all=self.send_all,
                keep_alive=self.keep_alive,
            ).arm_recv()
        # a MORE shell leaves the armed accept in place. the terminal
        # completion is the handle itself, so arm another one.
        if completion.flags & uring_api.IORING_CQE_F_MORE:
            return
        if self._stopped:
            return
        self.arm_accept()
        self.ring.submit()


def _ring_flags(*, sqpoll: bool, single_issuer: bool) -> int:
    flags = 0
    if sqpoll:
        flags |= uring_api.IORING_SETUP_SQPOLL
    if single_issuer:
        flags |= uring_api.IORING_SETUP_SINGLE_ISSUER
    return flags


def _serve(ring: uring_api.Ring, server: Server, workers: int) -> None:
    ring.callback = server.on_completion
    ring.exception_handler = _report_exception
    server.arm_accept()
    ring.submit()
    if workers:
        threads = [
            threading.Thread(target=ring.serve_completions, name=f"uring-http-{index}") for index in range(workers)
        ]
        for thread in threads:
            thread.start()
        try:
            threading.Event().wait()
        except KeyboardInterrupt:
            pass
        server.stop()
        ring.stop_serving()
        for thread in threads:
            thread.join()
        return
    try:
        while True:
            ring.wait()
    except KeyboardInterrupt:
        server.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--backlog", type=int, default=256)
    parser.add_argument("--entries", type=int, default=256, help="submission queue depth (default 256)")
    parser.add_argument(
        "--cq-entries",
        type=int,
        default=1024,
        help="completion queue depth; must be greater than --entries (default 1024)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=0,
        help="serve_completions threads (0 reaps with ring.wait on this thread)",
    )
    parser.add_argument(
        "--sqpoll",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="IORING_SETUP_SQPOLL (default on, same as Ring())",
    )
    parser.add_argument(
        "--single-issuer",
        action="store_true",
        help="IORING_SETUP_SINGLE_ISSUER (worker threads need --sqpoll)",
    )
    parser.add_argument(
        "--send-all",
        action="store_true",
        help="drain the response with prepare_send_all instead of prepare_send",
    )
    parser.add_argument(
        "--keep-alive",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="HTTP/1.1 keep-alive (default). --no-keep-alive sends Connection: close and does not recv again",
    )
    args = parser.parse_args()
    if args.workers < 0:
        parser.error("--workers must be non-negative")
    if args.single_issuer and not args.sqpoll and args.workers:
        parser.error("--single-issuer without --sqpoll cannot submit from worker threads; use --workers 0 or --sqpoll")
    if args.entries < 1:
        parser.error("--entries must be >= 1")
    if args.cq_entries <= args.entries:
        parser.error("--cq-entries must be greater than --entries")
    if not uring_api.is_available():
        sys.exit("io_uring is not available")
    if not uring_api.probe().get("IORING_ACCEPT_MULTISHOT"):
        sys.exit("IORING_ACCEPT_MULTISHOT is not available")

    flags = _ring_flags(sqpoll=args.sqpoll, single_issuer=args.single_issuer)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((args.host, args.port))
        listener.listen(args.backlog)
        listener.setblocking(False)
        bound = listener.getsockname()
        print(
            f"uring-http: {bound[0]}:{bound[1]} entries={args.entries} "
            f"cq={args.cq_entries} flags=0x{flags:x} workers={args.workers} "
            f"send={'all' if args.send_all else 'once'} "
            f"keep-alive={'on' if args.keep_alive else 'off'}",
            file=sys.stderr,
            flush=True,
        )
        with uring_api.Ring(args.entries, flags, cq_entries=args.cq_entries) as ring:
            server = Server(ring, listener, send_all=args.send_all, keep_alive=args.keep_alive)
            try:
                _serve(ring, server, args.workers)
            finally:
                stats = ring.stats()
        interesting = (
            "submit_main_events",
            "submit_main_sqes",
            "submit_worker_events",
            "submit_worker_sqes",
            "submit_sq_full_events",
            "cqe",
            "reap_events",
            "reap_cqes",
            "next_leg",
        )
        summary = " ".join(f"{key}={stats[key]}" for key in interesting if key in stats)
        print(f"uring-http: stopped {summary}", file=sys.stderr, flush=True)
    finally:
        listener.close()


if __name__ == "__main__":
    main()
