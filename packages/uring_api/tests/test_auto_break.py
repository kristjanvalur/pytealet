import os
import socket
import threading
import time

import pytest

import uring_api
from conftest import require_uring


def _socketpair() -> tuple[socket.socket, socket.socket]:
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    return left, right


def test_auto_break_defaults_off_and_is_read_only():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.auto_break is False
        with pytest.raises(AttributeError):
            ring.auto_break = True


def test_wait_stays_parked_after_callback_when_auto_break_is_off():
    require_uring()

    left, right = _socketpair()
    try:
        seen: list[int] = []
        with uring_api.Ring(flags=0) as ring:
            ring.callback = lambda completion: seen.append(completion.res)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
            right.send(b"x")
            started = time.monotonic()
            ring.wait(0.25)
            elapsed = time.monotonic() - started
            assert seen == [1]
            assert elapsed >= 0.2
    finally:
        left.close()
        right.close()


def test_auto_break_returns_wait_after_a_delivered_burst():
    require_uring()

    left, right = _socketpair()
    try:
        seen: list[int] = []
        with uring_api.Ring(flags=0, auto_break=True) as ring:
            assert ring.auto_break is True
            ring.callback = lambda completion: seen.append(completion.res)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 2)
            right.send(b"ab")
            started = time.monotonic()
            ring.wait(2.0)
            elapsed = time.monotonic() - started
            assert sorted(seen) == [1, 1]
            assert elapsed < 1.0
    finally:
        left.close()
        right.close()


def test_auto_break_ignores_a_silent_completion():
    require_uring()

    left, right = _socketpair()
    fd = left.detach()
    right.close()
    try:
        with uring_api.Ring(flags=0, auto_break=True) as ring:
            ring.prepare_close(fd, None, callback=False)
            started = time.monotonic()
            ring.wait(0.25)
            elapsed = time.monotonic() - started
            assert elapsed >= 0.2
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_auto_break_worker_delivery_wakes_host_wait():
    require_uring()

    left, right = _socketpair()
    try:
        seen: list[int] = []
        with uring_api.Ring(flags=0, auto_break=True) as ring:
            ring.callback = lambda completion: seen.append(completion.res)
            worker_errors: list[BaseException] = []

            def run_worker() -> None:
                try:
                    ring.serve_completions()
                except BaseException as exc:
                    worker_errors.append(exc)

            worker = threading.Thread(target=run_worker)
            worker.start()
            deadline = time.monotonic() + 1.0
            while ring.server_count < 1 and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.server_count >= 1

            ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
            right.send(b"x")
            started = time.monotonic()
            ring.wait(2.0)
            elapsed = time.monotonic() - started
            ring.stop_serving()
            worker.join(1.0)

            assert worker_errors == []
            assert worker.is_alive() is False
            assert seen == [1]
            assert elapsed < 1.0
    finally:
        left.close()
        right.close()
