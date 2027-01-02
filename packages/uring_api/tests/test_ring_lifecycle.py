import errno
import os
import socket
import threading
import time

import pytest

import uring_api

from helpers import (
    wait_one,
)
from conftest import require_uring

def test_ring_lifecycle_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.fd >= 0
        assert ring.sq_entries > 0
        assert ring.cq_entries > 0
        assert not ring.closed

    assert ring.fd == -1
    assert ring.closed


def test_ring_dealloc_leaves_a_prepared_close_unsubmitted():
    """A prepared close does not hold the ring. Dropping the ring must not issue it."""

    require_uring()
    for flags in (0, uring_api.IORING_SETUP_SQPOLL):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        fd = sock.detach()
        try:
            ring = uring_api.Ring(entries=8, flags=flags, always_submit=False)
            pending = ring.prepare_close(fd)
            assert pending.prepared
            # the completion does not hold the ring, so this del is dealloc.
            # the fd staying open is what shows the close was not submitted.
            del ring
            deadline = time.monotonic() + 0.2
            while time.monotonic() < deadline:
                os.fstat(fd)
                time.sleep(0.01)
            del pending
        finally:
            try:
                os.close(fd)
            except OSError:
                pass
            sock.close()


def test_ring_cq_entries_defaults_to_about_twice_sq():
    require_uring()

    with uring_api.Ring(entries=8) as ring:
        assert ring.sq_entries == 8
        assert ring.cq_entries == 16


def test_ring_cq_entries_cqsize():
    require_uring()

    with uring_api.Ring(entries=8, cq_entries=64) as ring:
        assert ring.sq_entries == 8
        assert ring.cq_entries >= 64
        assert ring.cq_entries & (ring.cq_entries - 1) == 0


def test_ring_cq_entries_must_exceed_sq():
    require_uring()

    with pytest.raises(ValueError, match="greater than SQ"):
        uring_api.Ring(entries=8, cq_entries=8)
    with pytest.raises(ValueError, match="greater than SQ"):
        uring_api.Ring(entries=8, cq_entries=4)


def test_ring_pending_count_tracks_in_flight_waitables():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            assert ring.pending_count() == 0
            constructed = ring.construct_recv(reader.fileno(), bytearray(4), 0, object())
            assert ring.pending_count() == 0
            ring.prepare(constructed)
            assert ring.pending_count() == 1
            second = ring.prepare_recv(reader.fileno(), bytearray(4), 0, object())
            assert ring.pending_count() == 2
            writer.send(b"abcd")
            first = wait_one(ring, 1.0)
            assert first is not None
            assert ring.pending_count() == 1
            writer.send(b"efgh")
            done = wait_one(ring, 1.0)
            assert done is not None
            assert ring.pending_count() == 0
    finally:
        reader.close()
        writer.close()


def test_pending_count_survives_concurrent_prepare_and_read():
    """Prepare increments pending_count; drain decrements it.

    Those updates can overlap on a free-threaded build. A lost increment
    would leave pending_count below the number of in-flight waitables.
    """

    require_uring()

    left_reader, left_writer = socket.socketpair()
    right_reader, right_writer = socket.socketpair()
    try:
        left_reader.setblocking(False)
        right_reader.setblocking(False)
        with uring_api.Ring(entries=512) as ring:
            ring.callback = lambda completion: None
            errors: list[BaseException] = []
            start = threading.Barrier(2)
            left_held: list[object] = []
            right_held: list[object] = []

            def preparer(sock: socket.socket, held: list[object]) -> None:
                try:
                    start.wait(2.0)
                    for _ in range(200):
                        held.append(ring.prepare_recv(sock.fileno(), bytearray(4), 0, object()))
                except BaseException as exc:
                    errors.append(exc)

            left = threading.Thread(target=preparer, args=(left_reader, left_held))
            right = threading.Thread(target=preparer, args=(right_reader, right_held))
            left.start()
            right.start()
            left.join(5.0)
            right.join(5.0)
            assert left.is_alive() is False
            assert right.is_alive() is False
            assert errors == []
            assert len(left_held) + len(right_held) == 400
            assert ring.pending_count() == 400
            left_writer.close()
            right_writer.close()
            left_writer = None
            right_writer = None
            deadline = time.monotonic() + 2.0
            while ring.pending_count() and time.monotonic() < deadline:
                ring.wait(0.1)
            assert ring.pending_count() == 0
    finally:
        left_reader.close()
        right_reader.close()
        if left_writer is not None:
            left_writer.close()
        if right_writer is not None:
            right_writer.close()


def test_ring_pending_count_nowait_and_multishot():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            assert ring.pending_count() == 0
            ring.prepare_close_nowait(os.dup(reader.fileno()))
            assert ring.pending_count() == 0
            try:
                buf_group = ring.create_buf_group(8, 4)
                handle = ring.prepare_recv_multishot(reader.fileno(), buf_group, 0, object())
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise
            assert ring.pending_count() == 1
            writer.send(b"hello")
            first = wait_one(ring, 1.0)
            assert first is not None
            if first.res < 0:
                pytest.skip(f"recv multishot is not supported: errno {-first.res}")
            assert first is not handle
            assert ring.pending_count() == 1
            writer.close()
            writer = None
            terminal = wait_one(ring, 1.0)
            assert terminal is handle
            assert ring.pending_count() == 0
    finally:
        reader.close()
        if writer is not None:
            writer.close()


def test_ring_rejects_invalid_entries():
    with pytest.raises(ValueError):
        uring_api.Ring(0)

def test_ring_raises_oserror_or_initializes():
    try:
        ring = uring_api.Ring(2)
    except OSError as exc:
        assert exc.errno in {errno.ENOSYS, errno.EPERM, errno.EOPNOTSUPP, errno.ENOMEM, errno.EMFILE, errno.ENFILE}
    else:
        ring.close()

