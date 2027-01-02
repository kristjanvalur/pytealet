import os
import select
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


def _prepare_skip_success_close(ring: uring_api.Ring, fd: int) -> None:
    """A close whose success CQE is copied onto the queue and not delivered."""

    pending = ring.construct_close(fd, None)
    pending.skip_success = True
    assert ring.prepare(pending) == 1


def _cq_ready_count(ring: uring_api.Ring) -> int:
    """How many CQEs are sitting in the kernel CQ, not yet harvested."""

    head = tail = mask = None
    with open(f"/proc/self/fdinfo/{ring.fd}", encoding="ascii") as info:
        for line in info:
            key, _, value = line.partition(":")
            if key == "CqHead":
                head = int(value, 0)
            elif key == "CqTail":
                tail = int(value, 0)
            elif key == "CqMask":
                mask = int(value, 0)
    assert head is not None and tail is not None and mask is not None
    return (tail - head) & mask


def _wait_cq_ready(ring: uring_api.Ring, count: int, timeout: float = 1.0) -> None:
    deadline = time.monotonic() + timeout
    while _cq_ready_count(ring) < count:
        if time.monotonic() >= deadline:
            raise AssertionError(f"kernel CQ did not reach {count} ready CQEs")
        time.sleep(0.001)


def test_auto_break_ignores_a_silent_completion():
    require_uring()

    left, right = _socketpair()
    fd = left.detach()
    right.close()
    try:
        with uring_api.Ring(flags=0, auto_break=True) as ring:
            _prepare_skip_success_close(ring, fd)
            ring.submit()
            started = time.monotonic()
            ring.wait(0.25)
            elapsed = time.monotonic() - started
            assert elapsed >= 0.2
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_auto_break_returns_after_a_silent_copy_follows_a_callback():
    require_uring()

    left, right = _socketpair()
    close_left, close_right = _socketpair()
    fd = close_left.detach()
    close_right.close()
    try:
        seen: list[int] = []
        with uring_api.Ring(flags=0, auto_break=True) as ring:
            ring.callback = lambda completion: seen.append(completion.res)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
            ring.submit()
            right.send(b"x")
            ready = select.poll()
            ready.register(ring.fd, select.POLLIN)
            assert ready.poll(1000)
            _prepare_skip_success_close(ring, fd)
            ring.submit()
            assert ring.pending_count() == 2
            # ring.fd stays readable from the unharvested recv, so wait until
            # the close CQE is in the CQ as well. both must be ready before
            # wait() harvests, or auto_break returns after the recv alone.
            _wait_cq_ready(ring, 2)
            started = time.monotonic()
            ring.wait(0.4)
            elapsed = time.monotonic() - started
            assert seen == [1]
            assert ring.pending_count() == 0
            assert elapsed < 0.3
    finally:
        left.close()
        right.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_auto_break_wakes_host_wait_when_worker_callback_raises():
    require_uring()

    left, right = _socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    try:
        ring = uring_api.Ring(flags=0, auto_break=True)

        def boom(completion) -> None:
            raise RuntimeError("callback failed")

        ring.callback = boom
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

        # host wait() competes for the harvest. let the worker deliver
        # first, then check that the leave still ends a later wait().
        ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
        ring.submit()
        right.send(b"x")
        worker.join(1.0)
        assert worker.is_alive() is False
        assert len(worker_errors) == 1
        assert isinstance(worker_errors[0], RuntimeError)
        assert str(worker_errors[0]) == "callback failed"
        started = time.monotonic()
        ring.wait(0.4)
        elapsed = time.monotonic() - started
        assert elapsed < 0.3
    finally:
        if worker is not None and worker.is_alive() and ring is not None:
            ring.stop_serving()
            worker.join(1.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_auto_break_worker_delivery_wakes_host_wait():
    require_uring()

    left, right = _socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    try:
        seen: list[int] = []
        ring = uring_api.Ring(flags=0, auto_break=True)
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
        if worker is not None and worker.is_alive() and ring is not None:
            ring.stop_serving()
            worker.join(1.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()
