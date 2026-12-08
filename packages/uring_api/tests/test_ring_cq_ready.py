"""Ring.poll(): CQ-ready wait that does not harvest."""

import errno
import threading
import time

import uring_api

from conftest import require_uring
from helpers import connected_tcp_pair, require_setup_flags, wait_batch, wait_one


def test_poll_peek_empty_then_ready_leaves_cqe_for_wait():
    require_uring()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4) as ring:
            assert ring.poll(0) is False
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            assert ring.submit() >= 1
            writer.send(b"x")
            assert ring.poll(1.0) is True
            assert ring.poll(0) is True
            completion = wait_one(ring, 0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
            assert ring.poll(0) is False
    finally:
        reader.close()
        writer.close()


def test_poll_timeout_on_empty_ring():
    require_uring()
    with uring_api.Ring(entries=4) as ring:
        started = time.monotonic()
        assert ring.poll(0.05) is False
        assert time.monotonic() - started >= 0.04


def test_poll_accepts_timeout_keyword():
    require_uring()
    with uring_api.Ring(entries=4) as ring:
        assert ring.poll(timeout=0) is False


def test_break_wait_unblocks_poll():
    require_uring()
    results: list[bool] = []
    with uring_api.Ring(entries=4) as ring:

        def poll_until_wake() -> None:
            results.append(ring.poll(10.0))

        thread = threading.Thread(target=poll_until_wake)
        thread.start()
        deadline = time.monotonic() + 1.0
        while thread.is_alive() and time.monotonic() < deadline:
            # owner-thread break_wait is a no-op; wake from another thread
            breaker = threading.Thread(target=ring.break_wait)
            breaker.start()
            breaker.join(1.0)
            thread.join(0.05)
        assert thread.is_alive() is False
        # latch wake with no CQE is False; a NOP posted because poll was already
        # inside io_uring_enter leaves the CQ ready, so poll returns True.
        assert results in ([True], [False])
        batch = wait_batch(ring, 0)
        assert batch == []
        # the break that woke poll leaves the flag set, so that peek
        # returns without taking the wake NOP. the next one harvests it.
        assert wait_batch(ring, 0) == []
        assert ring.poll(0) is False


def test_single_issuer_allows_cross_thread_poll():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            assert ring.submit() >= 1
            writer.send(b"x")
            results: list[object] = []

            def poll_from_other_thread() -> None:
                results.append(ring.poll(1.0))

            thread = threading.Thread(target=poll_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert results == [True]
            completion = wait_one(ring, 0)
            assert completion is not None
            assert completion.res == 1
    finally:
        reader.close()
        writer.close()


def test_defer_taskrun_allows_owner_poll_then_wait():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=flags) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            assert ring.submit() >= 1
            writer.send(b"x")
            assert ring.poll(1.0) is True
            completion = wait_one(ring, 0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
    finally:
        reader.close()
        writer.close()


def test_defer_taskrun_rejects_cross_thread_poll():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    with uring_api.Ring(entries=4, flags=flags) as ring:
        errors: list[OSError] = []

        def poll_from_other_thread() -> None:
            try:
                # a blocking poll enters. poll(0) peeks and may not.
                ring.poll(None)
            except OSError as exc:
                errors.append(exc)

        thread = threading.Thread(target=poll_from_other_thread)
        thread.start()
        thread.join(1.0)
        assert thread.is_alive() is False
        assert len(errors) == 1
        assert errors[0].errno == errno.EEXIST
