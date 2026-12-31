"""Link timeout on prepare.

Oneshot recv is the original user. The same Completion.timeout is linked
for every kind. The timer CQE is discarded. A fired timer is -ECANCELED
or -EINTR on the operation, the same as a cancel. A positive res is
success even if the timer loses the race.
"""

import errno
import gc
import os
import select
import socket
import time

import pytest

import uring_api

from conftest import require_uring
from helpers import wait_batch



def _wait_op(ring: uring_api.Ring, timeout: float = 2.0) -> uring_api.Completion:
    deadline = time.monotonic() + timeout
    got = None
    while got is None and time.monotonic() < deadline:
        batch = wait_batch(ring, 0.2)
        if not batch:
            continue
        assert len(batch) == 1
        got = batch[0]
    assert got is not None
    # the timer is not delivered. it keeps pending_count up until consumed.
    while ring.pending_count() and time.monotonic() < deadline:
        assert not wait_batch(ring, 0.05)
    assert ring.pending_count() == 0
    return got


def _arm(ring: uring_api.Ring, fd: int, buf: bytearray, via: str, timeout: float) -> uring_api.Completion:
    if via == "prepare":
        return ring.prepare_recv(fd, buf, timeout=timeout)
    if via == "attribute":
        completion = ring.construct_recv(fd, buf)
        assert completion.timeout is None
        completion.timeout = timeout
    else:
        completion = ring.construct_recv(fd, buf, timeout=timeout)
    assert completion.timeout == timeout
    assert ring.prepare(completion) == 1
    return completion


def test_link_timeout_arms_on_construct():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        with uring_api.Ring() as ring:
            assert ring.construct_recv(reader.fileno(), bytearray(1)).timeout is None
            assert ring.construct_recv(reader.fileno(), bytearray(1), timeout=None).timeout is None
            plain = ring.construct_recv(reader.fileno(), bytearray(1))
            assert plain.timeout is None
            plain.timeout = 1.5
            assert plain.timeout == 1.5
            plain.timeout = None
            assert plain.timeout is None
            with pytest.raises(OverflowError, match="timeout"):
                plain.timeout = float(1 << 63)
            armed = ring.construct_recv(reader.fileno(), bytearray(1), timeout=0)
            assert armed.timeout == 0.0
            assert armed.prepared is False
            armed.timeout = None
            assert armed.timeout is None
            with pytest.raises(ValueError, match="timeout"):
                ring.construct_recv(reader.fileno(), bytearray(1), timeout=-1)
            send = ring.construct_send(writer.fileno(), b"x")
            send.timeout = 1
            assert send.timeout == 1.0
            send.timeout = None
            assert send.timeout is None
            prepared = ring.construct_recv(reader.fileno(), bytearray(1))
            assert ring.prepare(prepared) == 1
            with pytest.raises(ValueError, match="after prepare"):
                prepared.timeout = 1
            with pytest.raises(ValueError, match="timeout"):
                ring.construct_recv(reader.fileno(), bytearray(1), timeout=float("nan"))
            with pytest.raises(TypeError):
                ring.construct_recv(reader.fileno(), bytearray(1), 0, None, 1)
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize("via", ["prepare", "construct", "attribute"])
def test_recv_link_timeout_data_disarms_timer(via: str):
    require_uring()

    payload = b"xyz"
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.sendall(payload)
        buf = bytearray(len(payload))
        with uring_api.Ring() as ring:
            before = ring.stats()["sqe"]
            completion = _arm(ring, reader.fileno(), buf, via, 1.0)
            assert ring.stats()["sqe"] == before + 2
            assert ring.pending_count() == 2
            got = _wait_op(ring)
            assert got is completion
            assert completion.res == len(payload)
            assert bytes(buf) == payload
    finally:
        reader.close()
        writer.close()


def test_recv_link_timeout_fires():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        buf = bytearray(8)
        with uring_api.Ring() as ring:
            completion = ring.prepare_recv(reader.fileno(), buf, timeout=0.05)
            assert ring.pending_count() == 2
            got = _wait_op(ring)
            assert got is completion
            assert completion.res in (-errno.ECANCELED, -errno.EINTR)
            assert buf == bytearray(8)
    finally:
        reader.close()
        writer.close()


def test_send_link_timeout_data_disarms_timer():
    require_uring()

    payload = b"x"
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            before = ring.stats()["sqe"]
            completion = ring.construct_send(writer.fileno(), payload)
            completion.timeout = 1.0
            assert ring.prepare(completion) == 1
            assert ring.stats()["sqe"] == before + 2
            assert ring.pending_count() == 2
            got = _wait_op(ring)
            assert got is completion
            assert completion.res == len(payload)
    finally:
        reader.close()
        writer.close()


def test_poll_link_timeout_fires():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            completion = ring.construct_poll(reader.fileno(), select.POLLIN)
            completion.timeout = 0.05
            assert ring.prepare(completion) == 1
            assert ring.pending_count() == 2
            got = _wait_op(ring)
            assert got is completion
            assert completion.res in (-errno.ECANCELED, -errno.EINTR)
    finally:
        reader.close()
        writer.close()


def test_skip_all_timeout_outlives_the_completion():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        fd = os.dup(writer.fileno())
        with uring_api.Ring(always_submit=False) as ring:
            completion = ring.construct_close(fd)
            completion.skip_all = True
            completion.timeout = 1.0
            assert ring.prepare(completion) == 1
            # skip_all close is not a waitable. the timer still counts.
            assert ring.pending_count() == 1
            before = ring.stats()["cqe"]
            del completion
            gc.collect()
            # reuse the freed completion before submit. the timeout SQE must
            # not still point at its link_ts field.
            junk = [ring.construct_close(fd) for _ in range(32)]
            del junk
            gc.collect()
            assert ring.submit() == 2
            deadline = time.monotonic() + 2.0
            while ring.pending_count() and time.monotonic() < deadline:
                assert not wait_batch(ring, 0.1)
            assert ring.pending_count() == 0
            # close may skip its success CQE. the timer CQE still arrives.
            assert ring.stats()["cqe"] >= before + 1
    finally:
        reader.close()
        writer.close()


def test_recv_link_timeout_reserves_two_sq_slots():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=8, always_submit=False) as ring:
            assert ring.sq_entries >= 2
            filled = ring.sq_entries - 1
            for _ in range(filled):
                ring.prepare_recv(reader.fileno(), bytearray(1))
            assert ring.stats()["sqe"] == filled
            assert ring.pending_count() == filled
            ring.prepare_recv(reader.fileno(), bytearray(1), timeout=1.0)
            assert ring.stats()["sqe"] == filled + 2
            assert ring.stats()["submit_sq_full_sqes"] == filled
            assert ring.pending_count() == filled + 2
    finally:
        reader.close()
        writer.close()


def test_link_timeout_rejects_a_ring_smaller_than_the_pair():
    """One entry can still take a single SQE. A link timeout needs two.

    The failure is immediate, and it is
    not the stuck-poller error.
    """
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring(entries=1) as ring:
            assert ring.sq_entries == 1
            plain = ring.prepare_recv(reader.fileno(), bytearray(1))
            assert plain.prepared is True
            assert ring.stats()["sqe"] == 1
        with uring_api.Ring(entries=1) as ring:
            started = time.monotonic()
            with pytest.raises(RuntimeError, match="sq_entries is 1") as exc_info:
                ring.prepare_recv(reader.fileno(), bytearray(1), timeout=1.0)
            assert time.monotonic() - started < 1.0
            assert type(exc_info.value) is RuntimeError
            assert "poller" not in str(exc_info.value)
            assert ring.pending_count() == 0
            assert ring.stats()["sqe"] == 0
    finally:
        reader.close()
        writer.close()


def test_send_all_timeout_flushes_when_pair_does_not_fit():
    """A timed continuation submits to free two slots.

    The fillers are direct nowait closes. poll() copies the ready send
    completion and publishes. The fillers are prepared after that, and a
    blocking wait delivers the queued copy before it sleeps. The timed
    pair then finds the queue still full.
    """
    require_uring()

    reader, writer = socket.socketpair()
    closes: list[int] = []
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.construct_send_all(writer.fileno(), payload)
            pending.timeout = 30.0
            assert ring.prepare(pending) == 1
            published = ring.stats()["submit_main_sqes"]
            assert ring.submit() == 2
            poller = select.poll()
            poller.register(ring.fd, select.POLLIN)
            ready_deadline = time.monotonic() + 2.0
            while time.monotonic() < ready_deadline and not poller.poll(50):
                pass
            assert poller.poll(0)
            assert ring.poll(0) is True
            published_after_poll = ring.stats()["submit_main_sqes"]
            for _ in range(ring.sq_entries):
                fd = os.dup(reader.fileno())
                closes.append(fd)
                ring.prepare_close_nowait(fd)
            assert ring.stats()["submit_main_sqes"] == published_after_poll
            assert ring.stats()["submit_sq_full_events"] == 0
            wait_batch(ring, 0.05)
            deadline = time.monotonic() + 2.0
            while pending.result is None and time.monotonic() < deadline:
                try:
                    reader.recv(65536)
                except BlockingIOError:
                    pass
                wait_batch(ring, 0)
                if ring.stats()["submit_sq_full_sqes"] >= 1:
                    ring.submit()
                else:
                    time.sleep(0.001)
            assert pending.result == len(payload), ring.stats()
            stats = ring.stats()
            if stats["next_leg"] == 0:
                pytest.skip("send_all finished before a continuation was needed")
            assert stats["submit_sq_full_sqes"] >= 1
            deadline = time.monotonic() + 1.0
            while ring.pending_count() and time.monotonic() < deadline:
                ring.submit()
                wait_batch(ring, 0)
            assert ring.pending_count() == 0
    finally:
        reader.close()
        writer.close()
        for fd in closes:
            try:
                os.close(fd)
            except OSError:
                pass
