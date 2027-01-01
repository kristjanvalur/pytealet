"""Ring.poll(): wait() that leaves a queued copy for a later wait()."""

import errno
import threading
import time

import uring_api

from conftest import require_uring
from helpers import connected_tcp_pair, require_setup_flags, wait_one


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


def test_poll_publishes_a_prepared_recv_without_submit():
    require_uring()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=0) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            writer.send(b"x")
            assert ring.poll(1.0) is True
            completion = wait_one(ring, 0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
    finally:
        reader.close()
        writer.close()


def test_wait_zero_publishes_a_prepared_recv_without_submit():
    require_uring()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=0) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            writer.send(b"x")
            completion = None
            deadline = time.monotonic() + 1.0
            while completion is None and time.monotonic() < deadline:
                completion = wait_one(ring, 0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
            assert ring.driver_blocks is False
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


def test_single_issuer_cross_thread_poll_publishes_unpublished_tail():
    """A cross-thread poll publishes. SINGLE_ISSUER rejects that enter."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[OSError] = []

            def poll_from_other_thread() -> None:
                try:
                    ring.poll(0)
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=poll_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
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
                # a blocking poll enters. poll(0) publishes, and an empty
                # tail may not enter.
                ring.poll(None)
            except OSError as exc:
                errors.append(exc)

        thread = threading.Thread(target=poll_from_other_thread)
        thread.start()
        thread.join(1.0)
        assert thread.is_alive() is False
        assert len(errors) == 1
        assert errors[0].errno == errno.EEXIST
