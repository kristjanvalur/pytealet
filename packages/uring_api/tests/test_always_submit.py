import socket

import pytest

import uring_api
from conftest import require_uring
from helpers import wait_batch


def _socketpair() -> tuple[socket.socket, socket.socket]:
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    return left, right


def test_always_submit_defaults_on_for_sqpoll_and_is_read_only():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.always_submit is True
        with pytest.raises(AttributeError):
            ring.always_submit = False


def test_always_submit_defaults_off_for_a_plain_ring():
    require_uring()

    with uring_api.Ring(flags=0) as ring:
        assert ring.always_submit is False
    with uring_api.Ring(flags=0, always_submit=None) as ring:
        assert ring.always_submit is False
    with uring_api.Ring(always_submit=None) as ring:
        assert ring.always_submit is True


def test_always_submit_rejects_a_non_bool():
    require_uring()

    with pytest.raises(TypeError, match="always_submit must be a bool"):
        uring_api.Ring(always_submit=1)


def test_always_submit_publishes_on_a_plain_ring():
    require_uring()

    left, right = _socketpair()
    try:
        right.settimeout(1.0)
        with uring_api.Ring(flags=0, always_submit=True) as ring:
            assert ring.always_submit is True
            buf = bytearray(b"abcd")
            pending = ring.prepare_send(left.fileno(), buf, 0, object())
            assert right.recv(4) == b"abcd"
            batch = wait_batch(ring, 1.0)
            assert pending in batch
    finally:
        left.close()
        right.close()


def test_prepare_send_stays_unpublished_when_always_submit_is_false():
    require_uring()

    left, right = _socketpair()
    try:
        right.settimeout(0.1)
        with uring_api.Ring(always_submit=False) as ring:
            assert ring.always_submit is False
            buf = bytearray(b"abcd")
            pending = ring.prepare_send(left.fileno(), buf, 0, object())
            with pytest.raises((TimeoutError, socket.timeout)):
                right.recv(4)
            assert ring.submit() >= 1
            right.settimeout(1.0)
            assert right.recv(4) == b"abcd"
            batch = wait_batch(ring, 1.0)
            assert pending in batch
    finally:
        left.close()
        right.close()


def test_always_submit_publishes_prepare_send_without_submit():
    require_uring()

    left, right = _socketpair()
    try:
        right.settimeout(1.0)
        with uring_api.Ring() as ring:
            assert ring.always_submit is True
            buf = bytearray(b"abcd")
            pending = ring.prepare_send(left.fileno(), buf, 0, object())
            assert right.recv(4) == b"abcd"
            batch = wait_batch(ring, 1.0)
            assert pending in batch
    finally:
        left.close()
        right.close()


def test_always_submit_publishes_ring_prepare():
    require_uring()

    left, right = _socketpair()
    try:
        right.settimeout(1.0)
        with uring_api.Ring() as ring:
            buf = bytearray(b"wxyz")
            pending = ring.construct_send(left.fileno(), buf, 0, object())
            assert ring.prepare(pending) == 1
            assert right.recv(4) == b"wxyz"
            batch = wait_batch(ring, 1.0)
            assert pending in batch
    finally:
        left.close()
        right.close()


def test_always_submit_publishes_nowait_cancel():
    require_uring()

    left, right = _socketpair()
    try:
        with uring_api.Ring() as ring:
            buf = bytearray(4)
            pending = ring.prepare_recv(left.fileno(), buf, 0, object())
            ring.prepare_cancel_nowait(pending)
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert pending.res < 0
    finally:
        left.close()
        right.close()
