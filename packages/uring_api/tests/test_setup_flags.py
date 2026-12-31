import errno
import gc
import os
import socket
import threading
import time

import pytest


import uring_api

from helpers import (
    connected_tcp_pair,
    require_setup_flags,
    require_uring,
    wait_batch,
    wait_one,
)

def test_single_issuer_allows_submit_and_wait_from_one_thread():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            writer.send(b"x")
            completion = wait_one(ring, 1.0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
    finally:
        reader.close()
        writer.close()

def test_single_issuer_allows_cross_thread_prepare():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            pending: list[uring_api.Completion] = []
            errors: list[BaseException] = []

            def prepare_from_other_thread():
                try:
                    pending.append(ring.prepare_recv(reader.fileno(), bytearray(8)))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert len(pending) == 1
            assert pending[0].prepared is True
            ring.submit()
            writer.send(b"x")
            completion = wait_one(ring, 1.0)
            assert completion is pending[0]
            assert completion.res == 1
    finally:
        reader.close()
        writer.close()


def test_single_issuer_rejects_cross_thread_submit():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[OSError] = []

            def submit_from_other_thread():
                try:
                    ring.submit()
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=submit_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
    finally:
        reader.close()
        writer.close()


def test_sqpoll_ignores_single_issuer_for_submit():
    """SQPOLL's issuer is the kernel thread. Another thread may publish."""

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL | uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        flags = uring_api.IORING_SETUP_SQPOLL | uring_api.IORING_SETUP_SINGLE_ISSUER
        with uring_api.Ring(entries=8, flags=flags, always_submit=False) as ring:
            pending = ring.prepare_send(writer.fileno(), b"ping")
            errors: list[BaseException] = []
            submitted: list[int] = []

            def submit_from_other_thread():
                try:
                    submitted.append(ring.submit())
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=submit_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert submitted == [1]
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert pending.res == 4
    finally:
        reader.close()
        writer.close()


def test_sqpoll_single_issuer_worker_makes_room():
    """A worker on an SQPOLL ring publishes a full SQ. SINGLE_ISSUER does not park it."""

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL | uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        flags = uring_api.IORING_SETUP_SQPOLL | uring_api.IORING_SETUP_SINGLE_ISSUER
        with uring_api.Ring(entries=2, flags=flags, always_submit=False) as ring:
            ring.prepare_send(writer.fileno(), b"a", 0, "a")
            ring.prepare_send(writer.fileno(), b"b", 0, "b")
            filled: list[uring_api.Completion] = []
            errors: list[BaseException] = []

            def prepare_from_other_thread():
                try:
                    filled.append(ring.prepare_send(writer.fileno(), b"c", 0, "c"))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert len(filled) == 1
            assert filled[0].prepared is True
            made = ring.stats()
            assert made["submit_sq_full_events"] == 1
            assert made["submit_sq_full_sqes"] == 2
            assert made["submit_main_sqes"] == 0
    finally:
        reader.close()
        writer.close()


def test_defer_taskrun_allows_wait_from_one_thread():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=flags) as ring:
            recv_buf = bytearray(8)
            ring.prepare_recv(reader.fileno(), recv_buf)
            writer.send(b"x")
            completion = wait_one(ring, 1.0)
            assert completion is not None
            assert completion.res == 1
            assert bytes(recv_buf[:1]) == b"x"
    finally:
        reader.close()
        writer.close()

def test_single_issuer_cross_thread_peek_publishes_unpublished_tail():
    """A cross-thread wait(0) publishes. SINGLE_ISSUER rejects that enter."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[OSError] = []

            def wait_from_other_thread() -> None:
                try:
                    ring.wait(0)
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=wait_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
    finally:
        reader.close()
        writer.close()


def test_single_issuer_cross_thread_peek_with_empty_tail_does_not_enter():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
        results: list[object] = []

        def wait_from_other_thread() -> None:
            results.append(ring.wait(0))

        thread = threading.Thread(target=wait_from_other_thread)
        thread.start()
        thread.join(1.0)
        assert thread.is_alive() is False
        assert results == [None]


def test_defer_taskrun_rejects_cross_thread_wait():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=flags) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            assert wait_batch(ring, 0) == []
            errors: list[OSError] = []

            def wait_from_other_thread():
                try:
                    # a blocking wait enters. a peek would not.
                    wait_batch(ring, None)
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=wait_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
    finally:
        reader.close()
        writer.close()

def test_defer_taskrun_rejects_cross_thread_submit():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=flags) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[OSError] = []

            def submit_from_other_thread():
                try:
                    ring.submit()
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=submit_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
    finally:
        reader.close()
        writer.close()

def test_single_issuer_allows_cross_thread_wait():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            # publish first. a later wait only reaps, which SINGLE_ISSUER allows.
            ring.submit()
            writer.send(b"x")
            results: list[object] = []

            def wait_from_other_thread():
                results.append(wait_batch(ring, 1.0))

            thread = threading.Thread(target=wait_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(results) == 1
            batch = results[0]
            assert len(batch) == 1
            assert batch[0].res == 1
    finally:
        reader.close()
        writer.close()

def test_single_issuer_allows_break_wait_from_owner_thread():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
        # owner may call it; from this thread it is a no-op (no NOP to submit)
        assert ring.break_wait() is None

def test_single_issuer_break_wait_from_another_thread_does_not_enter():
    """Nobody is inside io_uring_enter, so break_wait does not submit a NOP."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[BaseException] = []

            def break_from_other_thread():
                try:
                    ring.break_wait()
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=break_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
    finally:
        reader.close()
        writer.close()

def test_defer_taskrun_rejects_cross_thread_serve_completions():
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN
    require_setup_flags(flags)
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4, flags=flags) as ring:
            ring.callback = lambda _completion: None
            ring.prepare_recv(reader.fileno(), bytearray(8))
            errors: list[OSError] = []

            def serve_from_other_thread():
                try:
                    ring.serve_completions()
                except OSError as exc:
                    errors.append(exc)

            thread = threading.Thread(target=serve_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert errors[0].errno == errno.EEXIST
    finally:
        reader.close()
        writer.close()


def test_non_issuer_prepare_raises_when_sq_full():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            for _ in range(ring.sq_entries):
                ring.prepare_recv(idle_r.fileno(), bytearray(1))
            errors: list[BaseException] = []

            def prepare_from_other_thread():
                try:
                    ring.prepare_recv(reader.fileno(), bytearray(1))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert isinstance(errors[0], OSError)
            assert errors[0].errno == errno.EEXIST
            assert ring.pending_count() == ring.sq_entries
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()


def test_non_issuer_second_prepare_raises_when_sq_stays_full():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            for _ in range(ring.sq_entries):
                ring.prepare_recv(idle_r.fileno(), bytearray(1))
            errors: list[BaseException] = []

            def prepare_two_from_other_thread():
                for _ in range(2):
                    try:
                        ring.prepare_recv(reader.fileno(), bytearray(1))
                    except BaseException as exc:
                        errors.append(exc)

            thread = threading.Thread(target=prepare_two_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 2
            assert all(isinstance(exc, OSError) and exc.errno == errno.EEXIST for exc in errors)
            assert ring.pending_count() == ring.sq_entries
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()



def _submitted_sqes(stats: dict[str, int]) -> int:
    return stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]


def _fd_closed(fd: int) -> bool:
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline:
        try:
            os.fstat(fd)
        except OSError as exc:
            assert exc.errno == errno.EBADF
            return True
        time.sleep(0.01)
    return False


def test_plain_ring_peek_publishes_a_nowait_close():
    """A peek publishes the unpublished tail. The close runs without submit()."""

    require_uring()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fd = sock.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            assert ring.prepare_close_nowait(fd) is None
            assert wait_batch(ring, 0) == []
            assert ring.stats()["submit_main_sqes"] >= 1
            assert _fd_closed(fd)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
        sock.close()


def test_sqpoll_close_issues_published_nowait():
    """close() issues a tail submit() already published, and drops one it did not.

    queue_exit before the poller consumes the tail leaves the fd open.
    An unpublished close is still dropped with the userspace SQ.
    """

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)
    published = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    unpublished = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    published_fd = published.detach()
    unpublished_fd = unpublished.detach()
    try:
        with uring_api.Ring(always_submit=False) as ring:
            assert ring.prepare_close_nowait(published_fd) is None
            assert ring.submit() == 1
        assert _fd_closed(published_fd)

        with uring_api.Ring(always_submit=False) as ring:
            assert ring.prepare_close_nowait(unpublished_fd) is None
        os.fstat(unpublished_fd)
    finally:
        for fd in (published_fd, unpublished_fd):
            try:
                os.close(fd)
            except OSError:
                pass
        published.close()
        unpublished.close()


def test_sqpoll_wait_publishes():
    """wait() publishes a prepared SQE. Under SQPOLL that copies the tail."""

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=8, flags=uring_api.IORING_SETUP_SQPOLL, always_submit=False) as ring:
            pending = ring.prepare_send(writer.fileno(), b"ping")
            queued = ring.stats()
            assert queued["sqe"] == 1
            assert _submitted_sqes(queued) == 0
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert pending.res == 4
            published = ring.stats()
            assert published["submit_main_sqes"] == 1
    finally:
        reader.close()
        writer.close()




def test_sqpoll_full_sq_publishes_to_take_a_slot():
    """A full SQ publishes so prepare can take a slot. The next wait() publishes the new SQE."""

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SQPOLL, always_submit=False) as ring:
            first = ring.prepare_send(writer.fileno(), b"a", 0, "a")
            second = ring.prepare_send(writer.fileno(), b"b", 0, "b")
            queued = ring.stats()
            assert queued["sqe"] == 2
            assert _submitted_sqes(queued) == 0
            third = ring.prepare_send(writer.fileno(), b"c", 0, "c")
            made = ring.stats()
            assert made["sqe"] == 3
            # the make-room publish hands over the two SQEs that filled the
            # queue. the third stays unpublished until wait().
            assert made["submit_sq_full_events"] == 1
            assert made["submit_sq_full_sqes"] == 2
            assert made["submit_main_sqes"] == 0
            assert made["submit_worker_sqes"] == 0
            seen: list[uring_api.Completion] = []
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline and len(seen) < 3:
                seen.extend(wait_batch(ring, 0.05) or [])
            assert {item.user_data for item in seen} == {"a", "b", "c"}
            assert first in seen and second in seen and third in seen
            assert third.res == 1
            held = ring.stats()
            assert held["submit_main_sqes"] == 1
    finally:
        reader.close()
        writer.close()


def test_reinit_does_not_deadlock_a_contended_ring_lock():
    """A waiter for the ring mutex must drop the GIL.

    Re-init keeps that mutex while it drops the GIL to map the new ring.
    A waiter that blocked with the GIL held would stop re-init from
    taking the GIL back.
    """

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)
    ring = uring_api.Ring(entries=8, flags=uring_api.IORING_SETUP_SQPOLL)
    stop = threading.Event()
    errors: list[BaseException] = []

    def hammer() -> None:
        try:
            while not stop.is_set():
                ring.stats()
                _ = ring.running
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=hammer)
    thread.start()
    try:
        for _ in range(50):
            ring.__init__(entries=8, flags=uring_api.IORING_SETUP_SQPOLL)
    finally:
        stop.set()
        thread.join(2.0)
        ring.close()
    assert thread.is_alive() is False
    assert errors == []


def test_failed_reinit_does_not_deadlock_when_gc_recycles_a_view():
    """A failed re-init must raise OSError after ring_mu is dropped.

    PyErr_SetFromErrno can run cyclic GC. Recycle of a collected BufView
    takes that mutex, so raising while it is held deadlocks the same thread.
    """

    require_uring()
    gc.collect()
    previous = gc.get_threshold()
    gc.set_threshold(1)
    try:
        for _ in range(20):
            ring = uring_api.Ring(entries=8, flags=0)
            buf_group = ring.create_buf_group(16, 4)
            view = ring.create_buf_view(buf_group, 0, 1)
            cycle: list[object] = [view]
            cycle.append(cycle)
            del view
            del cycle
            with pytest.raises(OSError):
                ring.__init__(entries=8, flags=1 << 31)
            gc.collect()
            ring.close()
    finally:
        gc.set_threshold(*previous)

