"""Sticky break_wait, a wake NOP, and a timeout that survives a silent CQE.

A user-visible completion ends the wait only when its callback calls
break_wait. A silent CQE does not. A timed wait keeps the original deadline.
"""

import socket
import threading
import time

import pytest

import uring_api

from conftest import require_uring
from helpers import break_wait_from_other_thread, wait_batch



def test_infinite_wait_returns_on_sticky_break_wait():
    require_uring()

    with uring_api.Ring() as ring:
        break_wait_from_other_thread(ring)
        started = time.monotonic()
        assert wait_batch(ring) == []
        assert time.monotonic() - started < 0.5


def test_infinite_wait_returns_on_wake_nop():
    require_uring()

    with uring_api.Ring() as ring:
        result: list[object] = []
        waiter = threading.Thread(target=lambda: result.append(wait_batch(ring)))
        waiter.start()
        time.sleep(0.05)
        break_wait_from_other_thread(ring)
        waiter.join(1.0)
        if waiter.is_alive():
            break_wait_from_other_thread(ring)
            waiter.join(1.0)

    assert waiter.is_alive() is False
    assert result == [[]]


def _prepare_silent_send(ring: uring_api.Ring, fd: int):
    """A send-all whose success CQE is reaped and not delivered."""

    pending = ring.construct_send_all(fd, b"ping")
    pending.skip_success = True
    assert ring.prepare(pending) == 1
    return pending


def test_sticky_silent_burst_does_not_retry():
    """A break_wait that peeks a silent CQE must return, not park again."""

    require_uring()

    send_reader, send_writer = socket.socketpair()
    try:
        send_writer.setblocking(False)
        with uring_api.Ring() as ring:
            _prepare_silent_send(ring, send_writer.fileno())
            ring.submit()
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                if ring.poll(0):
                    break
                time.sleep(0.001)
            else:
                pytest.fail("silent send CQE did not arrive")
            break_wait_from_other_thread(ring)
            started = time.monotonic()
            assert wait_batch(ring) == []
            assert time.monotonic() - started < 0.3
    finally:
        send_reader.close()
        send_writer.close()


def test_timed_wait_keeps_the_original_deadline():
    """A silent CQE near the deadline must not restart the full timeout."""

    require_uring()

    reader, writer = socket.socketpair()
    send_reader, send_writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        send_writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(8)
            pending = ring.prepare_recv(reader.fileno(), buf)
            send_pending: list[uring_api.Completion] = []
            # set once wait() has returned, so the late payload is not sent
            # into a socket the test has already closed
            wait_done = threading.Event()

            def silent_then_payload() -> None:
                time.sleep(0.2)
                send_pending.append(_prepare_silent_send(ring, send_writer.fileno()))
                ring.submit()
                time.sleep(0.35)
                if wait_done.is_set():
                    return
                writer.send(b"hello")

            sender = threading.Thread(target=silent_then_payload, daemon=True)
            sender.start()
            started = time.monotonic()
            batch = wait_batch(ring, 0.4)
            elapsed = time.monotonic() - started
            wait_done.set()
            sender.join(1.0)
            assert batch == []
            # returned on the original deadline, not on the silent CQE and not
            # on a timeout restarted from that CQE (that would still be parked
            # at 0.55s and would have taken the payload)
            assert 0.35 <= elapsed < 0.55
            assert not sender.is_alive()
            assert send_pending and send_pending[0].res == 4
            writer.close()
            seen = wait_batch(ring, 0.5)
            assert pending in seen
            assert pending.res == 0
    finally:
        reader.close()
        writer.close()
        send_reader.close()
        send_writer.close()


def test_peek_still_returns_on_a_silent_cqe():
    require_uring()

    send_reader, send_writer = socket.socketpair()
    try:
        send_writer.setblocking(False)
        with uring_api.Ring() as ring:
            _prepare_silent_send(ring, send_writer.fileno())
            ring.submit()
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                if ring.poll(0):
                    break
                time.sleep(0.001)
            else:
                pytest.fail("silent send CQE did not arrive")
            started = time.monotonic()
            assert wait_batch(ring, 0) == []
            assert time.monotonic() - started < 0.2
    finally:
        send_reader.close()
        send_writer.close()


