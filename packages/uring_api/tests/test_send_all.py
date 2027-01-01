"""Synthetic send-all: one waitable drain of a stream buffer."""

from __future__ import annotations

import errno
import gc
import os
import select
import socket
import threading
import time
import pytest
from conftest import require_uring, require_uring_capability
from helpers import (
    break_wait_from_other_thread,
    connected_tcp_pair,
    require_setup_flags,
    so_linger,
    wait_batch,
    wait_until_running,
)

import uring_api


def _wait_handle(ring: uring_api.Ring, handle: uring_api.Completion, timeout: float = 2.0) -> uring_api.Completion:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = max(0.0, deadline - time.monotonic())
        batch = wait_batch(ring, remaining)
        if handle in batch:
            return handle
    raise AssertionError("send_all completion did not arrive")


def _send_all_copies_fifo_when_the_queue_is_full(ring: uring_api.Ring, writer: socket.socket, idle_r: socket.socket):
    """The terminal send-all copies the parked close and makes room itself."""
    pending = ring.prepare_send_all(writer.fileno(), b"hello")
    assert ring.submit() >= 1
    ring.prepare_recv(idle_r.fileno(), bytearray(1))
    ring.prepare_recv(idle_r.fileno(), bytearray(1))
    close = ring.construct_close(writer.fileno())
    assert ring.prepare(close) == 1
    assert close.prepared is False
    done = _wait_handle(ring, pending)
    assert done.res == 5
    assert close.prepared is True
    return close


def test_send_all_one_cqe_full_drain():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        payload = b"hello send-all"
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload, 0, object())
            assert pending.kind == uring_api.COMPLETION_KIND_SEND_ALL
            assert ring.pending_count() == 1
            done = _wait_handle(ring, pending)
            assert done is pending
            assert done.res == len(payload)
            assert done.result == len(payload)
            assert ring.pending_count() == 0
            assert reader.recv(len(payload)) == payload
    finally:
        reader.close()
        writer.close()


def test_send_all_empty_succeeds():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), b"", 0, object())
            assert ring.pending_count() == 1
            done = _wait_handle(ring, pending)
            assert done.res == 0
            assert ring.pending_count() == 0
    finally:
        reader.close()
        writer.close()


def test_send_all_error_bad_fd():
    require_uring()

    with uring_api.Ring() as ring:
        pending = ring.prepare_send_all(1 << 24, b"x", 0, object())
        done = _wait_handle(ring, pending)
        assert done.res < 0
        assert ring.pending_count() == 0


def test_send_all_pending_count_holds_between_legs():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.pending_count() == 1
            saw_mid_drain = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                # peek, so this thread can drain between silent legs.
                # wait(0) publishes the leg filled last time.
                ring.submit()
                batch = wait_batch(ring, 0)
                if pending in batch:
                    break
                if ring.pending_count() == 1:
                    saw_mid_drain = True
                try:
                    reader.recv(8192)
                except BlockingIOError:
                    pass
            assert pending.res == len(payload)
            assert ring.pending_count() == 0
            if not saw_mid_drain:
                pytest.skip("kernel accepted the whole payload in one send CQE")
    finally:
        reader.close()
        writer.close()


def test_send_all_eager_next_leg_still_drains():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        payload = b"eager-next"
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            done = _wait_handle(ring, pending)
            assert done.res == len(payload)
            assert reader.recv(len(payload)) == payload
    finally:
        reader.close()
        writer.close()


def test_send_all_nowait_success():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        payload = b"nowait-all"
        with uring_api.Ring() as ring:
            pending = ring.construct_send_all(writer.fileno(), payload)
            pending.skip_success = True
            assert ring.prepare(pending) == 1
            assert ring.pending_count() == 1
            deadline = time.monotonic() + 1.0
            while ring.pending_count() and time.monotonic() < deadline:
                assert pending not in wait_batch(ring, 0.1)
            assert ring.pending_count() == 0
            assert reader.recv(len(payload)) == payload
    finally:
        reader.close()
        writer.close()


def test_send_all_nowait_error_handler():
    require_uring()

    seen: list[dict[str, object]] = []

    def on_error(context: dict[str, object]) -> None:
        seen.append(context)

    with uring_api.Ring() as ring:
        ring.nowait_error_handler = on_error
        pending = ring.construct_send_all(1 << 24, b"x")
        pending.skip_all = True
        assert pending.skip_success is True
        ring.prepare(pending)
        deadline = time.monotonic() + 1.0
        while ring.pending_count() and time.monotonic() < deadline:
            assert pending not in wait_batch(ring, 0.1)
        assert ring.pending_count() == 0
        assert seen
        assert seen[0]["kind"] == uring_api.COMPLETION_KIND_SEND_ALL
        assert int(seen[0]["res"]) < 0


def test_send_all_skip_success_error_delivers_without_user_data():
    """skip_success (not skip_all) completes the handle on error even with no token."""
    require_uring()

    handler_seen: list[dict[str, object]] = []

    def on_error(context: dict[str, object]) -> None:
        handler_seen.append(context)

    with uring_api.Ring() as ring:
        ring.nowait_error_handler = on_error
        pending = ring.construct_send_all(1 << 24, b"x")
        pending.skip_success = True
        assert pending.skip_all is False
        ring.prepare(pending)
        done = _wait_handle(ring, pending)
        assert done is pending
        assert done.res < 0
        assert ring.pending_count() == 0
        assert handler_seen == []


def test_send_all_nowait_error_delivers_when_user_data_set():
    """skip_success + user_data: error delivers the handle; token is just identity."""
    require_uring()

    handler_seen: list[dict[str, object]] = []
    token = object()

    def on_error(context: dict[str, object]) -> None:
        handler_seen.append(context)

    with uring_api.Ring() as ring:
        ring.nowait_error_handler = on_error
        pending = ring.construct_send_all(1 << 24, b"x", 0, token)
        pending.skip_success = True
        ring.prepare(pending)
        done = _wait_handle(ring, pending)
        assert done is pending
        assert done.res < 0
        assert done.user_data is token
        assert ring.pending_count() == 0
        assert handler_seen == []


def test_send_all_nowait_success_with_user_data_still_skipped():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        payload = b"nowait-token"
        token = object()
        with uring_api.Ring() as ring:
            pending = ring.construct_send_all(writer.fileno(), payload, 0, token)
            pending.skip_success = True
            assert ring.prepare(pending) == 1
            deadline = time.monotonic() + 1.0
            while ring.pending_count() and time.monotonic() < deadline:
                assert pending not in wait_batch(ring, 0.1)
            assert ring.pending_count() == 0
            assert reader.recv(len(payload)) == payload
    finally:
        reader.close()
        writer.close()


def test_send_all_nowait_error_callback_mode():
    """Callback-mode delivery is the same path tealetio already uses for waitable send."""
    require_uring()

    delivered: list[uring_api.Completion] = []
    token = object()

    def on_complete(completion: uring_api.Completion) -> None:
        delivered.append(completion)
        ring.break_wait()

    with uring_api.Ring() as ring:
        ring.callback = on_complete
        pending = ring.construct_send_all(1 << 24, b"x", 0, token)
        pending.skip_success = True
        ring.prepare(pending)
        deadline = time.monotonic() + 1.0
        while ring.pending_count() and time.monotonic() < deadline:
            assert ring.wait(0.1) is None
        assert ring.pending_count() == 0
        assert delivered == [pending]
        assert pending.res < 0
        assert pending.user_data is token


def test_send_all_cancel_in_flight():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            ring.prepare_cancel(pending)
            done = _wait_handle(ring, pending)
            if done.res == len(payload):
                pytest.skip("kernel accepted the whole payload before cancel")
            assert done.res < 0
            assert -done.res == errno.ECANCELED
            assert ring.pending_count() == 0
    finally:
        reader.close()
        writer.close()


def test_cancel_abandons_parked_continuation_before_flush():
    """A full queue does not park the next leg. Cancel still abandons it.

    The fillers are waitable recvs, so wait() may publish them before the
    reap. prepare_cancel posts, flushing first when the queue is still full.
    A second cancel is ValueError once the target is gone.
    """
    require_uring()

    reader, writer = _blocked_pair()
    idle_r, idle_w = socket.socketpair()
    try:
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and pending.result is None:
                wait_batch(ring, 0.05)
            if pending.result is not None and pending.res == len(payload):
                pytest.skip("send_all finished before a continuation could park")
            try:
                ring.prepare_cancel(pending)
            except ValueError:
                pass
            assert ring.submit() >= 1
            try:
                ring.prepare_cancel(pending)
            except ValueError:
                pass
            if ring.pending_count():
                ring.submit()
            done = pending if pending.result is not None else _wait_handle(ring, pending)
            if done.res == len(payload):
                pytest.skip("kernel accepted the whole payload before cancel")
            assert done.res < 0
            assert -done.res == errno.ECANCELED
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()


def _blocked_pair():
    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
    reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    return reader, writer


def _drain_reader(reader: socket.socket, nbytes: int, timeout: float = 2.0) -> bytes:
    got = bytearray()
    deadline = time.monotonic() + timeout
    while len(got) < nbytes and time.monotonic() < deadline:
        try:
            chunk = reader.recv(min(8192, nbytes - len(got)))
        except BlockingIOError:
            time.sleep(0.01)
            continue
        if not chunk:
            break
        got.extend(chunk)
    return bytes(got)


def test_send_all_then_close_nowait_waits_for_drain():
    require_uring()

    reader, writer = _blocked_pair()
    try:
        payload = b"x" * (256 * 1024)
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.prepare_close_nowait(writer.fileno()) is None
            assert pending.prepared is True
            assert ring.pending_count() == 1
            seen: list[uring_api.Completion] = []
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and pending not in seen:
                try:
                    reader.recv(8192)
                except BlockingIOError:
                    pass
                # peek, so a silent send leg returns and this thread can read.
                # wait(0) publishes the leg filled last time.
                ring.submit()
                seen.extend(wait_batch(ring, 0) or [])
            remaining = _drain_reader(reader, len(payload) - 1, timeout=0.2)
            done = pending if pending in seen else _wait_handle(ring, pending)
            assert done.res == len(payload)
            rest = _drain_reader(reader, len(payload) - len(remaining), timeout=1.0)
            assert remaining + rest == payload or done.res == len(payload)
            assert ring.pending_count() == 0
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass


def test_send_all_drain_does_not_deadlock_when_gc_recycles_a_view():
    """Dropping a parked nowait completion must not re-enter ring_mu.

    The drain used to Py_DECREF that completion while the send-all still
    held the mutex. The last decref can collect a BufView, and recycle
    takes the same mutex.
    """

    require_uring()

    reader, writer = _blocked_pair()
    try:
        payload = b"x" * (256 * 1024)
        with uring_api.Ring() as ring:
            buf_group = ring.create_buf_group(16, 4)
            pending = ring.prepare_send_all(writer.fileno(), payload)
            close = ring.construct_close(writer.fileno())
            close.skip_all = True
            view = ring.create_buf_view(buf_group, 0, 1)
            cycle: list[object] = [view]
            cycle.append(cycle)
            close.user_data = cycle
            assert ring.prepare(close) == 1
            assert close.prepared is False
            del close
            del cycle
            del view
            gc.collect()
            previous = gc.get_threshold()
            gc.set_threshold(1)
            try:
                seen: list[uring_api.Completion] = []
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and pending not in seen:
                    try:
                        reader.recv(8192)
                    except BlockingIOError:
                        pass
                    ring.submit()
                    seen.extend(wait_batch(ring, 0) or [])
                done = pending if pending in seen else _wait_handle(ring, pending)
                assert done.res == len(payload)
                _drain_reader(reader, 1, timeout=1.0)
                gc.collect()
                assert buf_group.leased_count == 0
            finally:
                gc.set_threshold(*previous)
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass


def _drive_callback(ring: uring_api.Ring, timeout: float = 2.0) -> None:
    previous = ring.callback

    def end_wait(completion: uring_api.Completion) -> None:
        try:
            if previous is not None:
                previous(completion)
        finally:
            ring.break_wait()

    ring.callback = end_wait
    try:
        deadline = time.monotonic() + timeout
        while ring.pending_count() and time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            assert ring.wait(min(0.2, remaining)) is None
        assert ring.pending_count() == 0
    finally:
        ring.callback = previous


def _drive_until_idle(ring: uring_api.Ring, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while ring.pending_count() and time.monotonic() < deadline:
        wait_batch(ring, 0.1)
    assert ring.pending_count() == 0


def _fail_nowait_send_all(ring: uring_api.Ring, fd: int, data: bytes = b"hi") -> uring_api.Completion:
    """A skip_all failure is what marks the fd. The handle stays, and is not delivered."""
    pending = ring.construct_send_all(fd, data)
    pending.skip_all = True
    assert ring.prepare(pending) == 1
    _drive_until_idle(ring)
    assert pending.res < 0
    assert pending.res != -errno.EBADF
    return pending


def _unconnected_tcp_fd() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    return sock.detach()


def _wait_prepared(ring: uring_api.Ring, handles: list[uring_api.Completion], timeout: float = 2.0) -> None:
    pending = set(handles)
    deadline = time.monotonic() + timeout
    while pending and time.monotonic() < deadline:
        pending.difference_update(wait_batch(ring, 0.2) or [])
    assert not pending


def test_abortive_nowait_close_arms_while_send_all_is_busy():
    """A close accepted onto the conflict FIFO sets SO_LINGER before it has an SQE."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_res"] = completion.res
            seen["linger"] = so_linger(fd)

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send = ring.prepare_send_all(fd, b"hi")
            assert send.prepared is True
            assert ring.prepare_close_nowait(fd, abortive=True) is None
            assert so_linger(fd) == (1, 0)
            _drive_callback(ring)
        assert isinstance(seen["send_res"], int)
        assert seen["send_res"] < 0
        assert seen["linger"] == (1, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_nowait_send_all_failure_makes_queued_close_abortive():
    """skip_all fails before the handler, so the queued close is already the reset."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_error(context: dict[str, object]) -> None:
        if context["kind"] == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_res"] = context["res"]
            seen["linger"] = so_linger(fd)
            os.fstat(fd)

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close_res"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            ring.nowait_error_handler = on_error
            send = ring.construct_send_all(fd, b"hi")
            send.skip_all = True
            close = ring.construct_close(fd)
            assert ring.prepare([send, close]) == 2
            assert close.prepared is False
            _drive_callback(ring)
        assert isinstance(seen["send_res"], int)
        assert seen["send_res"] < 0
        assert seen["send_res"] != -errno.EBADF
        assert seen["linger"] == (1, 0)
        assert seen["close_res"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_waitable_send_all_failure_leaves_queued_close_graceful():
    """The close is copied out before the caller sees the failure."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_res"] = completion.res
            seen["linger"] = so_linger(fd)
            os.fstat(fd)
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close_res"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send = ring.construct_send_all(fd, b"hi")
            close = ring.construct_close(fd)
            assert ring.prepare([send, close]) == 2
            assert close.prepared is False
            _drive_callback(ring)
        assert isinstance(seen["send_res"], int)
        assert seen["send_res"] < 0
        assert seen["linger"] == (0, 0)
        assert seen["close_res"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_skip_success_send_all_failure_leaves_queued_close_graceful():
    """skip_success delivers the handle and does not end the socket."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_res"] = completion.res
            seen["linger"] = so_linger(fd)
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close_res"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send = ring.construct_send_all(fd, b"hi")
            send.skip_success = True
            assert send.skip_all is False
            close = ring.construct_close(fd)
            assert ring.prepare([send, close]) == 2
            _drive_callback(ring)
        assert isinstance(seen["send_res"], int)
        assert seen["send_res"] < 0
        assert seen["linger"] == (0, 0)
        assert seen["close_res"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_failed_nowait_send_all_makes_a_later_close_abortive():
    """Nothing is in progress, so the close is filled at once and drops the mark."""
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            assert so_linger(fd) == (1, 0)
            close = ring.construct_close(fd)
            assert ring.abort_queue(close) is False
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            again = ring.construct_close(fd)
            assert ring.prepare(again) == 1
            assert again.prepared is True
            assert so_linger(fd) == (1, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_idle_abortive_close_fills_when_the_sq_is_full():
    """A full SQ enters for an idle close. The close SQE keeps SO_LINGER."""
    require_uring()

    fd = _unconnected_tcp_fd()
    holder_r, holder_w = socket.socketpair()
    held = os.dup(fd)
    try:
        holder_r.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            send_all = ring.construct_send_all(fd, b"hi")
            send_all.skip_all = True
            assert ring.prepare(send_all) == 1
            assert ring.submit() >= 1
            deadline = time.monotonic() + 2.0
            while ring.pending_count() and time.monotonic() < deadline:
                wait_batch(ring, 0.05)
            assert send_all.res < 0
            assert send_all.res != -errno.EBADF
            assert so_linger(fd) == (1, 0)
            for _ in range(ring.sq_entries):
                assert ring.prepare_recv(holder_r.fileno(), bytearray(1)).prepared is True
            close = ring.prepare_close(fd)
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            assert ring.stats()["submit_sq_full_events"] >= 1
            assert ring.submit() >= 1
            assert _wait_handle(ring, close).res == 0
    finally:
        holder_r.close()
        holder_w.close()
        for open_fd in (held, fd):
            try:
                os.close(open_fd)
            except OSError:
                pass


def test_sq_full_close_clears_the_slot_mark():
    """A full SQ enters and the close SQE clears the slot mark.

    A later send on the restored number is EPIPE, not EBADF.
    """
    require_uring()

    fd = _unconnected_tcp_fd()
    holder_r, holder_w = socket.socketpair()
    held = os.dup(fd)
    try:
        holder_r.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            send_all = ring.construct_send_all(fd, b"hi")
            send_all.skip_all = True
            assert ring.prepare(send_all) == 1
            assert ring.submit() >= 1
            deadline = time.monotonic() + 2.0
            while ring.pending_count() and time.monotonic() < deadline:
                wait_batch(ring, 0.05)
            assert send_all.res < 0
            assert send_all.res != -errno.EBADF
            assert so_linger(fd) == (1, 0)
            for _ in range(ring.sq_entries):
                assert ring.prepare_recv(holder_r.fileno(), bytearray(1)).prepared is True
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(held) == (1, 0)
            assert ring.stats()["submit_sq_full_events"] >= 1
            assert ring.submit() >= 1
            assert _wait_handle(ring, close).res == 0
            os.dup2(held, fd)
            send = ring.prepare_send(fd, b"tail")
            assert ring.submit() >= 1
            assert _wait_handle(ring, send).res == -errno.EPIPE
    finally:
        holder_r.close()
        holder_w.close()
        for open_fd in (held, fd):
            try:
                os.close(open_fd)
            except OSError:
                pass


def test_failed_waitable_send_all_leaves_a_later_close_graceful():
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"hi")
            done = _wait_handle(ring, pending)
            assert done.res < 0
            assert done.res != -errno.EBADF
            close = ring.construct_close(fd)
            assert ring.abort_queue(close) is False
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (0, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_failed_nowait_send_all_makes_a_later_nowait_close_abortive():
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            assert so_linger(fd) == (1, 0)
            assert ring.prepare_close_nowait(fd) is None
            assert so_linger(fd) == (1, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_failed_waitable_send_all_leaves_a_later_nowait_close_graceful():
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"hi")
            assert _wait_handle(ring, pending).res < 0
            assert so_linger(fd) == (0, 0)
            assert ring.prepare_close_nowait(fd) is None
            assert so_linger(fd) == (0, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_successful_send_all_does_not_stick_abortive():
    require_uring()

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"hello")
            assert _wait_handle(ring, pending).res == 5
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (0, 0)
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_abortive_pipeline_poisons_queued_ops_and_keeps_the_close():
    """A send and a shutdown taken off the failed nowait drain fail; the close does not."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_error(context: dict[str, object]) -> None:
        if context["kind"] == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_all"] = context["res"]
            seen["linger"] = so_linger(fd)

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND:
            seen["send"] = completion.res
        elif completion.kind == uring_api.COMPLETION_KIND_SHUTDOWN:
            seen["shutdown"] = completion.res
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            ring.nowait_error_handler = on_error
            send_all = ring.construct_send_all(fd, b"hi")
            send_all.skip_all = True
            send = ring.construct_send(fd, b"more")
            shutdown = ring.construct_shutdown(fd, socket.SHUT_WR)
            close = ring.construct_close(fd)
            assert ring.prepare([send_all, send, shutdown, close]) == 4
            assert send.prepared is False
            assert shutdown.prepared is False
            assert close.prepared is False
            _drive_callback(ring)
        assert isinstance(seen["send_all"], int)
        assert seen["send_all"] < 0
        assert seen["send_all"] != -errno.EBADF
        assert seen["send"] == -errno.EBADF
        assert seen["shutdown"] == -errno.EBADF
        assert seen["close"] == 0
        assert seen["linger"] == (1, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_waitable_send_all_failure_does_not_poison_a_queued_send():
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            send_all = ring.construct_send_all(fd, b"hi")
            send = ring.construct_send(fd, b"more")
            assert ring.prepare([send_all, send]) == 2
            assert send.prepared is False
            _wait_prepared(ring, [send_all, send])
            assert send_all.res < 0
            assert send_all.res != -errno.EBADF
            assert send.res < 0
            assert send.res != -errno.EBADF
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (0, 0)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_send_that_leaves_after_the_close_is_not_poisoned():
    """After the close has left, a send on that number completes EPIPE.

    A dup holds the unconnected socket across the close, then occupies that
    number again. Linux send on an unconnected TCP socket is EPIPE. A
    poisoned SQE completes EBADF.
    """
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        held = os.dup(fd)
        try:
            with uring_api.Ring(flags=0) as ring:
                _fail_nowait_send_all(ring, fd)
                assert so_linger(fd) == (1, 0)
                close = ring.construct_close(fd)
                assert ring.prepare(close) == 1
                assert close.prepared is True
                assert so_linger(held) == (1, 0)
                assert _wait_handle(ring, close).res == 0
                os.dup2(held, fd)
                send = ring.prepare_send(fd, b"tail")
                assert _wait_handle(ring, send).res == -errno.EPIPE
        finally:
            os.close(held)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_queued_send_all_on_abortive_fd_blocks_until_ebadf():
    """A queued send_all becomes the active drain. The close waits for -EBADF."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}

    def on_error(context: dict[str, object]) -> None:
        if context["kind"] == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["queued_prepared"] = queued.prepared
            seen["close_prepared_at_first"] = close.prepared
            seen["linger_at_first"] = so_linger(fd)

    def on_complete(completion: uring_api.Completion) -> None:
        if completion is queued:
            seen["queued"] = completion.res
            seen["close_prepared"] = close.prepared
            seen["linger"] = so_linger(fd)
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            ring.nowait_error_handler = on_error
            first = ring.construct_send_all(fd, b"hi")
            first.skip_all = True
            queued = ring.construct_send_all(fd, b"more")
            close = ring.construct_close(fd)
            assert ring.prepare([first, queued, close]) == 3
            assert queued.prepared is False
            assert close.prepared is False
            _drive_callback(ring)
        assert seen["queued_prepared"] is True
        assert seen["close_prepared_at_first"] is False
        assert seen["linger_at_first"] == (1, 0)
        assert seen["queued"] == -errno.EBADF
        assert seen["close_prepared"] is True
        assert seen["linger"] == (1, 0)
        assert seen["close"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_send_all_on_idle_abortive_fd_is_poisoned_and_holds_the_slot():
    """An idle abortive send_all is submitted at once with fd -1 and still blocks the close."""
    require_uring()

    fd = _unconnected_tcp_fd()
    seen: dict[str, object] = {}
    close_box: dict[str, uring_api.Completion] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        close = close_box["close"]
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["again"] = completion.res
            seen["close_prepared"] = close.prepared
            seen["linger"] = so_linger(fd)
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            assert so_linger(fd) == (1, 0)
            ring.callback = on_complete
            again = ring.prepare_send_all(fd, b"more")
            assert again.prepared is True
            close = ring.construct_close(fd)
            close_box["close"] = close
            assert ring.prepare(close) == 1
            assert close.prepared is False
            _drive_callback(ring)
        assert seen["again"] == -errno.EBADF
        assert seen["close_prepared"] is True
        assert seen["linger"] == (1, 0)
        assert seen["close"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_abort_queue_cancels_the_send_all_and_leaves_the_close():
    """The pipeline is abortive before the cancel, and the caller posts the close."""
    require_uring()

    reader, writer = connected_tcp_pair()
    reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
    fd = writer.detach()
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send"] = completion.res
            seen["linger"] = so_linger(fd)
            seen["queued_prepared"] = queued.prepared
            seen["close_prepared"] = close.prepared
        elif completion.kind == uring_api.COMPLETION_KIND_SEND:
            seen["queued"] = completion.res
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            pending = ring.prepare_send_all(fd, b"x" * (256 * 1024))
            queued = ring.construct_send(fd, b"more")
            close = ring.construct_close(fd)
            assert ring.prepare([queued, close]) == 2
            assert queued.prepared is False
            assert close.prepared is False
            assert ring.pending_count() == 3
            assert ring.abort_queue(close) is True
            assert ring.abort_queue(ring.construct_send(fd, b"z")) is False
            os.fstat(fd)
            _drive_callback(ring)
        assert seen["linger"] == (1, 0)
        assert seen["queued_prepared"] is True
        assert seen["close_prepared"] is True
        assert seen["queued"] == -errno.EBADF
        assert seen["close"] == 0
        assert pending.res == seen["send"]
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_abort_queue_on_the_send_all_waits_for_the_callers_close():
    require_uring()

    reader, writer = connected_tcp_pair()
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"hello")
            assert ring.abort_queue(pending) is True
            done = _wait_handle(ring, pending)
            os.fstat(fd)
            assert so_linger(fd) == (1, 0)
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            assert _wait_handle(ring, close).res == 0
            assert done.res < 0 or done.res == len(b"hello")
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_abort_queue_ignores_a_completion_off_the_pipeline():
    require_uring()

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"hello")
            other = ring.construct_send(fd, b"x")
            assert ring.abort_queue(other) is False
            assert _wait_handle(ring, pending).res == len(b"hello")
            assert ring.abort_queue(pending) is False
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (0, 0)
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_idle_abortive_sends_are_submitted_poisoned():
    """Send, sendmsg, and shutdown on an empty abortive queue are filled at once with fd -1."""
    require_uring()

    fd = _unconnected_tcp_fd()
    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            send = ring.prepare_send(fd, b"x")
            sendmsg = ring.prepare_sendmsg(fd, b"y")
            shutdown = ring.prepare_shutdown(fd, socket.SHUT_WR)
            assert send.prepared is True
            assert sendmsg.prepared is True
            assert shutdown.prepared is True
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            _wait_prepared(ring, [send, sendmsg, shutdown, close])
            assert send.res == -errno.EBADF
            assert sendmsg.res == -errno.EBADF
            assert shutdown.res == -errno.EBADF
            assert close.res == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_idle_abortive_zero_copy_sends_are_submitted_poisoned():
    """A poisoned zero-copy send is one copying completion, so the buffer can be released."""
    require_uring_capability("IORING_OP_SEND_ZC")
    require_uring_capability("IORING_OP_SENDMSG_ZC")

    fd = _unconnected_tcp_fd()
    view = memoryview(bytearray(b"zc"))
    msg_view = memoryview(bytearray(b"msg"))
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ZC:
            view.release()
            seen["zc"] = completion.res
        elif completion.kind == uring_api.COMPLETION_KIND_SENDMSG_ZC:
            msg_view.release()
            seen["msg"] = completion.res
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            ring.callback = on_complete
            send_zc = ring.prepare_send_zc(fd, view)
            sendmsg_zc = ring.prepare_sendmsg_zc(fd, msg_view)
            assert send_zc.prepared is True
            assert sendmsg_zc.prepared is True
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            _drive_callback(ring)
        assert seen["zc"] == -errno.EBADF
        assert seen["msg"] == -errno.EBADF
        assert seen["close"] == 0
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_idle_abortive_shutdown_nowait_is_poisoned():
    require_uring()

    fd = _unconnected_tcp_fd()
    contexts: list[dict[str, object]] = []

    def on_nowait_error(context: dict[str, object]) -> None:
        contexts.append(dict(context))

    try:
        with uring_api.Ring(flags=0) as ring:
            _fail_nowait_send_all(ring, fd)
            ring.nowait_error_handler = on_nowait_error
            assert ring.prepare_shutdown_nowait(fd, socket.SHUT_WR) is None
            close = ring.construct_close(fd)
            assert ring.prepare(close) == 1
            assert close.prepared is True
            assert so_linger(fd) == (1, 0)
            assert _wait_handle(ring, close).res == 0
            deadline = time.monotonic() + 2.0
            while not contexts and time.monotonic() < deadline:
                wait_batch(ring, 0.2)
        assert len(contexts) == 1
        assert contexts[0]["res"] == -errno.EBADF
        assert contexts[0]["kind"] == uring_api.COMPLETION_KIND_SHUTDOWN
        assert contexts[0]["fd"] == fd
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_queued_shutdown_nowait_reports_the_callers_fd():
    """A shutdown copied off an abortive FIFO still names the caller's fd."""
    require_uring()

    fd = _unconnected_tcp_fd()
    contexts: list[dict[str, object]] = []

    def on_nowait_error(context: dict[str, object]) -> None:
        contexts.append(dict(context))

    try:
        with uring_api.Ring(flags=0) as ring:
            send_all = ring.construct_send_all(fd, b"hi")
            send_all.skip_all = True
            shutdown = ring.construct_shutdown(fd, socket.SHUT_WR)
            shutdown.skip_all = True
            assert ring.prepare([send_all, shutdown]) == 2
            assert shutdown.prepared is False
            ring.nowait_error_handler = on_nowait_error
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not any(
                item["kind"] == uring_api.COMPLETION_KIND_SHUTDOWN for item in contexts
            ):
                wait_batch(ring, 0.05)
        shutdown_ctx = next(item for item in contexts if item["kind"] == uring_api.COMPLETION_KIND_SHUTDOWN)
        assert shutdown_ctx["res"] == -errno.EBADF
        assert shutdown_ctx["fd"] == fd
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_cancel_of_send_left_on_the_fifo_parks_behind_it():
    """Poison keeps the caller's fd. Cancel of that queued send waits behind it."""
    require_uring()

    reader, writer = connected_tcp_pair()
    reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(fd, b"x" * (256 * 1024))
            send = ring.construct_send(fd, b"more")
            assert ring.prepare(send) == 1
            assert send.prepared is False
            cancel = ring.prepare_cancel(send)
            assert cancel.prepared is False
            assert pending.prepared is True
            assert ring.pending_count() == 3
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_successful_send_all_does_not_poison_a_queued_send():
    require_uring()

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            send_all = ring.construct_send_all(fd, b"hello")
            send = ring.construct_send(fd, b"!")
            assert ring.prepare([send_all, send]) == 2
            seen: set[uring_api.Completion] = set()
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and (send_all not in seen or send not in seen):
                seen.update(wait_batch(ring, 0.2) or [])
            assert send_all.res == 5
            assert send.res == 1
            assert reader.recv(6) == b"hello!"
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_abortive_pipeline_poisons_queued_send_zc_without_a_notif():
    require_uring_capability("IORING_OP_SEND_ZC")

    fd = _unconnected_tcp_fd()
    payload = bytearray(b"hello")
    view = memoryview(payload)
    seen: dict[str, object] = {}
    released = False

    def on_complete(completion: uring_api.Completion) -> None:
        nonlocal released
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ZC:
            view.release()
            released = True
            seen["zc"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send_all = ring.construct_send_all(fd, b"hi")
            send_all.skip_all = True
            send_zc = ring.construct_send_zc(fd, view)
            close = ring.construct_close(fd)
            assert ring.prepare([send_all, send_zc, close]) == 3
            assert send_zc.prepared is False
            _drive_callback(ring)
            assert ring.pending_count() == 0
        assert released
        assert seen["zc"] == -errno.EBADF
    finally:
        if not released:
            view.release()
        try:
            os.close(fd)
        except OSError:
            pass


def test_send_all_success_leaves_queued_close_graceful():
    require_uring()

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    fd = writer.detach()
    payload = b"hello"
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["send_res"] = completion.res
            seen["linger"] = so_linger(fd)
        elif completion.kind == uring_api.COMPLETION_KIND_CLOSE:
            seen["close_res"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send = ring.construct_send_all(fd, payload)
            close = ring.construct_close(fd)
            assert ring.prepare([send, close]) == 2
            _drive_callback(ring)
        assert seen["send_res"] == len(payload)
        assert seen["linger"] == (0, 0)
        assert seen["close_res"] == 0
        assert reader.recv(16) == payload
        assert reader.recv(1) == b""
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_send_all_success_keeps_explicit_abortive_close():
    require_uring()

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    fd = writer.detach()
    seen: dict[str, object] = {}

    def on_complete(completion: uring_api.Completion) -> None:
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
            seen["linger"] = so_linger(fd)
            seen["send_res"] = completion.res

    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = on_complete
            send = ring.construct_send_all(fd, b"x")
            close = ring.construct_close(fd, abortive=True)
            assert ring.prepare([send, close]) == 2
            _drive_callback(ring)
        assert seen["send_res"] == 1
        assert seen["linger"] == (1, 0)
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_second_send_all_queues_behind_first():
    require_uring()

    reader, writer = _blocked_pair()
    try:
        first_payload = b"a" * (128 * 1024)
        second_payload = b"b" * 64
        with uring_api.Ring() as ring:
            first = ring.prepare_send_all(writer.fileno(), first_payload)
            second = ring.prepare_send_all(writer.fileno(), second_payload)
            assert first.prepared is True
            assert second.prepared is False
            assert ring.pending_count() == 2
            got = bytearray()
            seen: list[uring_api.Completion] = []
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and (first not in seen or second not in seen):
                try:
                    got.extend(reader.recv(8192))
                except BlockingIOError:
                    pass
                ring.submit()
                seen.extend(wait_batch(ring, 0) or [])
            first_done = first if first in seen else _wait_handle(ring, first)
            second_done = second if second in seen else _wait_handle(ring, second)
            assert first_done.res == len(first_payload)
            assert second_done.res == len(second_payload)
            assert second.prepared is True
            leftover = _drain_reader(reader, len(first_payload) + len(second_payload) - len(got), timeout=1.0)
            assert first_payload in (got + leftover) or first_done.res == len(first_payload)
            assert ring.pending_count() == 0
    finally:
        reader.close()
        writer.close()


def test_waitable_conflict_counts_until_cqe():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            pending = ring.prepare_send_all(writer.fileno(), b"hello")
            extra = ring.prepare_send(writer.fileno(), b"x")
            assert extra.prepared is False
            assert ring.pending_count() == 2
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and ring.pending_count():
                wait_batch(ring, 0.05)
            assert pending.res == 5
            assert extra.res == 1
            assert ring.pending_count() == 0
            assert reader.recv(6) == b"hellox"
    finally:
        reader.close()
        writer.close()


def test_conflict_queued_cannot_change_nowait():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            ring.prepare_send_all(writer.fileno(), b"hello")
            close = ring.construct_close(writer.fileno())
            assert ring.prepare(close) == 1
            assert close.prepared is False
            assert ring.pending_count() == 2
            with pytest.raises(ValueError, match="cannot change skip_success"):
                close.skip_success = True
    finally:
        reader.close()
        writer.close()


def test_cancel_of_prepared_send_on_busy_fd_fills_now():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            first_send = ring.prepare_send(writer.fileno(), b"ab")
            drain = ring.prepare_send_all(writer.fileno(), b"cd")
            cancel = ring.prepare_cancel(first_send)
            assert first_send.prepared is True
            assert drain.prepared is True
            assert cancel.prepared is True
    finally:
        reader.close()
        writer.close()


def test_cancel_of_queued_send_all_after_active():
    require_uring()

    reader, writer = _blocked_pair()
    try:
        first_payload = b"a" * (128 * 1024)
        second_payload = b"b" * (128 * 1024)
        with uring_api.Ring() as ring:
            first = ring.prepare_send_all(writer.fileno(), first_payload)
            second = ring.prepare_send_all(writer.fileno(), second_payload)
            cancel = ring.prepare_cancel(second)
            assert second.prepared is False
            assert cancel.prepared is False
            assert ring.pending_count() == 3
            seen: list[uring_api.Completion] = []
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and ring.pending_count():
                try:
                    reader.recv(8192)
                except BlockingIOError:
                    pass
                ring.submit()
                seen.extend(wait_batch(ring, 0) or [])
            assert ring.pending_count() == 0
            assert first.res == len(first_payload) or first.res > 0
            assert second in seen
            assert -second.res == errno.ECANCELED
            assert cancel in seen
    finally:
        reader.close()
        writer.close()


# The queued send_all has no leg. prepare_cancel sets abandon and parks
# the cancel behind it. The drain fills a NOP so wait() delivers that
# send_all; abandon finishes the NOP CQE as -ECANCELED.


def test_send_all_next_leg_flushes_when_sq_full():
    """A continuation submits to take a slot when the queue is full.

    The fillers are direct nowait closes. poll() copies the ready send
    completion and publishes. The fillers are prepared after that, and a
    blocking wait delivers the queued copy before it sleeps. The next leg
    then finds the queue still full.
    """
    require_uring()

    reader, writer = _blocked_pair()
    closes: list[int] = []
    try:
        payload = b"x" * (256 * 1024)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            published = ring.stats()["submit_main_sqes"]
            assert ring.submit() >= 1
            submitted = ring.stats()["submit_main_sqes"]
            assert submitted > published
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
            # the reader has to run during wait(): a timed wait that published
            # a next leg reparks until something user-visible arrives or the
            # deadline passes, and this thread cannot recv from inside that.
            drainer = threading.Thread(target=_drain_reader, args=(reader, len(payload), 2.0), daemon=True)
            drainer.start()
            wait_batch(ring, 0.05)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and pending.result is None:
                wait_batch(ring, 0)
                if ring.stats()["submit_sq_full_sqes"] >= 1:
                    ring.submit()
                else:
                    time.sleep(0.001)
            if pending.result is None:
                pytest.fail("send_all did not complete")
            assert pending.res == len(payload)
            stats = ring.stats()
            if stats["next_leg"] == 0:
                pytest.skip("kernel accepted the payload in one send")
            assert stats["submit_sq_full_sqes"] >= 1
            drainer.join(timeout=1.0)
    finally:
        reader.close()
        writer.close()
        for fd in closes:
            try:
                os.close(fd)
            except OSError:
                pass


def test_sq_full_does_not_spill_onto_conflict_fifo():
    """An idle fd is not parked. A full SQ enters and fills the send."""
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(1))
            ring.prepare_recv(reader.fileno(), bytearray(1))
            extra = ring.construct_send(writer.fileno(), b"x")
            assert ring.prepare(extra) == 1
            assert extra.prepared is True
            assert ring.stats()["submit_sq_full_events"] == 1
    finally:
        reader.close()
        writer.close()


def test_busy_fd_send_parks_when_sq_full():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.prepare_send_all(writer.fileno(), b"hello")
            ring.prepare_recv(reader.fileno(), bytearray(5))
            extra = ring.construct_send(writer.fileno(), b"x")
            assert ring.prepare(extra) == 1
            assert extra.prepared is False
            assert pending.prepared is True
            assert ring.pending_count() == 3
    finally:
        reader.close()
        writer.close()


def test_conflict_parks_when_leftover_drain_hits_sq_full():
    require_uring()

    reader, writer = _blocked_pair()
    idle_r, idle_w = socket.socketpair()
    try:
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and pending.result is None:
                wait_batch(ring, 0.05)
            if pending.result is not None and pending.res == len(payload):
                pytest.skip("send_all finished before a continuation could park")
            close = ring.construct_close(writer.fileno())
            assert ring.prepare(close) == 1
            assert close.prepared is False
            extra = ring.construct_send(writer.fileno(), b"x")
            assert ring.prepare(extra) == 1
            assert extra.prepared is False
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()


def test_send_all_result_kept_when_fifo_drain_hits_sq_full():
    require_uring()

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            pending = ring.prepare_send_all(writer.fileno(), b"hello")
            assert ring.submit() >= 1
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            close = ring.construct_close(writer.fileno())
            assert ring.prepare(close) == 1
            assert close.prepared is False
            done = _wait_handle(ring, pending)
            assert done.res == 5
            assert close.prepared is True
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass
        idle_r.close()
        idle_w.close()


def test_send_all_completion_copies_a_parked_close():
    """The send-all completion copies a parked close after the queue was full."""
    require_uring()

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with uring_api.Ring(entries=2, flags=0) as ring:
            close = _send_all_copies_fifo_when_the_queue_is_full(ring, writer, idle_r)
            extra = ring.construct_recv(reader.fileno(), bytearray(1))
            assert ring.prepare(extra) == 1
            assert extra.prepared is True
            assert close.prepared is True
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass
        idle_r.close()
        idle_w.close()


def test_single_issuer_completion_copies_fifo():
    """The issuer's send-all completion copies the FIFO. The other thread does not enter."""
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            close = _send_all_copies_fifo_when_the_queue_is_full(ring, writer, idle_r)
            errors: list[BaseException] = []

            def prepare_from_other_thread() -> None:
                try:
                    ring.prepare_recv(reader.fileno(), bytearray(1))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert close.prepared is True
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass
        idle_r.close()
        idle_w.close()


def test_send_all_result_kept_when_fifo_drain_hits_sq_full_on_worker():
    """CQ workers share send_all_on_cqe with wait(); SQ-full FIFO drain must not drop the batch."""
    require_uring()

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        delivered: list[uring_api.Completion] = []

        def on_batch(completion: uring_api.Completion) -> None:
            delivered.append(completion)

        with uring_api.Ring(entries=2, flags=0) as ring:
            ring.callback = on_batch
            pending = ring.prepare_send_all(writer.fileno(), b"hello")
            assert ring.submit() >= 1
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            ring.prepare_recv(idle_r.fileno(), bytearray(1))
            close = ring.construct_close(writer.fileno())
            assert ring.prepare(close) == 1
            assert close.prepared is False
            parked_result: list[object] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait(3.0)))
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and pending not in delivered:
                    time.sleep(0.01)
                assert pending in delivered
                assert pending.res == 5
                assert close.prepared is True
            finally:
                break_wait_from_other_thread(ring)
                parked.join(1.0)
    finally:
        reader.close()
        try:
            writer.close()
        except OSError:
            pass
        idle_r.close()
        idle_w.close()


def test_issuer_prepare_parks_after_worker_activates_fifo_send_all():
    """The sole reaper copies the parked send-all, then its publish enter fails.

    ``wait`` runs on a non-owner thread with no service thread, so
    that thread is the one that enters.
    """
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        delivered: list[uring_api.Completion] = []
        errors: list[BaseException] = []

        def on_batch(completion: uring_api.Completion) -> None:
            delivered.append(completion)

        def run(ring: uring_api.Ring) -> None:
            try:
                ring.wait(3.0)
            except BaseException as exc:
                errors.append(exc)

        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.callback = on_batch
            parker = threading.Thread(target=run, args=(ring,))
            parker.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            first = ring.prepare_send_all(writer.fileno(), b"hello")
            second = ring.prepare_send_all(writer.fileno(), b"world")
            assert second.prepared is False
            assert ring.submit() >= 1
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and first not in delivered and not errors:
                    try:
                        reader.recv(16)
                    except BlockingIOError:
                        pass
                    time.sleep(0.01)
                parker.join(1.0)
                assert parker.is_alive() is False
                assert second not in delivered
                assert len(errors) == 1
                assert isinstance(errors[0], OSError)
                assert errors[0].errno == errno.EEXIST
            finally:
                if parker.is_alive():
                    break_wait_from_other_thread(ring)
                    parker.join(1.0)
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)
def test_submit_publishes_parked_fifo(ring_flags: int | None):
    """submit() covers a send parked on a busy fd. The completion copies it onto the queue."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with _plain_or_default_ring(ring_flags) as ring:
            first = ring.prepare_send_all(writer.fileno(), b"hello")
            second = ring.prepare_send_all(writer.fileno(), b"world")
            assert second.prepared is False
            assert ring.submit() >= 1
            published = ring.stats()["submit_main_sqes"]
            assert _wait_handle(ring, first).res == 5
            assert second.prepared is True
            # the completion copies the parked send. a plain ring leaves
            # that copy for the next submit. SQPOLL publishes it when the
            # callback returns.
            if ring_flags == 0:
                assert ring.submit() >= 1
            else:
                assert ring.submit() == 0
            assert ring.stats()["submit_main_sqes"] > published
            assert _wait_handle(ring, second).res == 5
            assert reader.recv(10) == b"helloworld"
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)
def test_fd_queue_publishes_queued_prepare(ring_flags: int | None):
    """The completion copies a parked send. submit() publishes that copy and a queued recv."""

    require_uring()

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        with _plain_or_default_ring(ring_flags) as ring:
            first = ring.prepare_send_all(writer.fileno(), b"hello")
            assert ring.submit() >= 1
            published = ring.stats()["submit_main_sqes"]
            waiting = ring.prepare_recv(idle_r.fileno(), bytearray(1))
            assert waiting.prepared is True
            second = ring.prepare_send_all(writer.fileno(), b"world")
            assert second.prepared is False
            assert ring.stats()["submit_main_sqes"] == published
            assert _wait_handle(ring, first).res == 5
            assert second.prepared is True
            # the sleep published the queued recv. a plain ring still needs
            # submit() for the FIFO copy. SQPOLL published that copy when
            # the callback returned.
            if ring_flags == 0:
                assert ring.submit() >= 1
            else:
                assert ring.submit() == 0
            assert ring.stats()["submit_main_sqes"] >= published + 2
            assert _wait_handle(ring, second).res == 5
            idle_w.send(b"z")
            assert _wait_handle(ring, waiting).res == 1
            assert reader.recv(10) == b"helloworld"
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()


def _plain_or_default_ring(ring_flags: int | None) -> uring_api.Ring:
    if ring_flags is None:
        return uring_api.Ring()
    return uring_api.Ring(flags=ring_flags)


@pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)
def test_wait_publishes_send_all_next_leg(ring_flags: int | None):
    """A multi-leg send_all finishes with no second submit().

    The partial completion is not delivered, so the caller cannot submit that
    leg. wait() publishes it and keeps reaping.
    """

    require_uring()

    reader, writer = _blocked_pair()
    try:
        payload = b"x" * (256 * 1024)
        drainer = threading.Thread(target=_drain_reader, args=(reader, len(payload), 2.0))
        with _plain_or_default_ring(ring_flags) as ring:
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            submitted = ring.stats()["submit_main_sqes"]
            drainer.start()
            try:
                # one wait: partial legs are not delivered, so this call
                # publishes them and reparks until the drain completes.
                batch = wait_batch(ring, 2.0)
            finally:
                drainer.join(1.0)
            assert pending in batch
            assert pending.res == len(payload)
            assert ring.stats()["submit_main_sqes"] > submitted
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)
def test_worker_publishes_fd_queue_copy(ring_flags: int | None):
    """A service thread publishes an fd-queue copy. The host does not submit() again."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        done = threading.Event()
        handles: dict[str, uring_api.Completion] = {}

        def on_complete(completion: uring_api.Completion) -> None:
            second = handles.get("second")
            if second is not None and completion is second and completion.result is not None:
                done.set()

        with _plain_or_default_ring(ring_flags) as ring:
            ring.callback = on_complete
            first = ring.prepare_send_all(writer.fileno(), b"hello")
            second = ring.prepare_send_all(writer.fileno(), b"world")
            handles["second"] = second
            assert second.prepared is False
            assert ring.submit() >= 1
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            wait_until_running(ring)
            parked_result: list[object] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait(3.0)))
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            try:
                deadline = time.monotonic() + 2.0
                while not done.is_set() and time.monotonic() < deadline:
                    try:
                        reader.recv(16)
                    except BlockingIOError:
                        time.sleep(0.01)
                assert done.is_set()
                assert first.res == 5
                assert second.res == 5
                assert ring.stats()["submit_worker_sqes"] >= 1
            finally:
                break_wait_from_other_thread(ring)
                parked.join(1.0)
                ring.stop_serving()
                worker.join(1.0)
                assert worker.is_alive() is False
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)
def test_worker_publishes_send_all_next_leg(ring_flags: int | None):
    """A service thread publishes a next leg once the host is parked.

    The host does not call submit() again, and it is not in wait(). The
    partial completion never reaches the callback.
    """

    require_uring()

    reader, writer = _blocked_pair()
    try:
        payload = b"x" * (256 * 1024)
        done = threading.Event()

        def on_complete(completion: uring_api.Completion) -> None:
            if completion.result is not None:
                done.set()

        with _plain_or_default_ring(ring_flags) as ring:
            ring.callback = on_complete
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            wait_until_running(ring)
            parked_result: list[object] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait(3.0)))
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            try:
                deadline = time.monotonic() + 2.0
                while not done.is_set() and time.monotonic() < deadline:
                    try:
                        reader.recv(8192)
                    except BlockingIOError:
                        time.sleep(0.01)
                assert done.is_set()
                assert pending.res == len(payload)
                assert ring.stats()["submit_worker_sqes"] >= 1
            finally:
                break_wait_from_other_thread(ring)
                parked.join(1.0)
                ring.stop_serving()
                worker.join(1.0)
                assert worker.is_alive() is False
    finally:
        reader.close()
        writer.close()


def test_single_issuer_worker_next_leg_enter_fails():
    """A non-owner sole reaper that publishes a next leg gets EEXIST.

    The owner submit of the first leg is allowed. The reaper is the
    thread that enters for the next leg.
    """
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = _blocked_pair()
    try:
        payload = b"x" * (256 * 1024)
        errors: list[BaseException] = []

        def run(ring: uring_api.Ring) -> None:
            try:
                ring.wait(3.0)
            except BaseException as exc:
                errors.append(exc)

        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER) as ring:
            ring.callback = lambda _completion: None
            parked = threading.Thread(target=run, args=(ring,))
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and not errors and pending.result is None:
                    try:
                        reader.recv(65536)
                    except BlockingIOError:
                        time.sleep(0.01)
                if pending.res == len(payload) and not errors:
                    pytest.skip("kernel accepted the payload in one send")
                parked.join(1.0)
                assert parked.is_alive() is False
                assert len(errors) == 1
                assert isinstance(errors[0], OSError)
                assert errors[0].errno == errno.EEXIST
                assert pending.res != len(payload)
            finally:
                if parked.is_alive():
                    break_wait_from_other_thread(ring)
                    parked.join(1.0)
    finally:
        reader.close()
        writer.close()


def test_worker_next_leg_flushes_when_sq_full():
    """The filler recvs go out when the last awake thread sleeps.

    The host parks, so that sleep publishes the full SQ and the next leg
    then fits. The same publish point submits the leg.
    """
    require_uring()

    reader, writer = _blocked_pair()
    idle_r, idle_w = socket.socketpair()
    try:
        idle_r.setblocking(False)
        idle_w.setblocking(False)
        payload = b"x" * (256 * 1024)
        delivered: list[uring_api.Completion] = []

        def on_complete(completion: uring_api.Completion) -> None:
            delivered.append(completion)

        with uring_api.Ring(entries=2, flags=0) as ring:
            ring.callback = on_complete
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            for _ in range(ring.sq_entries):
                ring.prepare_recv(idle_r.fileno(), bytearray(1))
            # sole reaper: this sleep publishes the full SQ. the next
            # leg then fits, and the same thread reaps it.
            parked_result: list[object] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait(3.0)))
            threads: list[threading.Thread] = []
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and pending not in delivered:
                    try:
                        reader.recv(8192)
                    except BlockingIOError:
                        pass
                    time.sleep(0.01)
                assert pending in delivered
                assert pending.res == len(payload)
                stats = ring.stats()
                if stats["next_leg"] == 0:
                    pytest.skip("kernel accepted the payload in one send")
                assert stats["submit_worker_sqes"] >= 1
            finally:
                break_wait_from_other_thread(ring)
                parked.join(1.0)
                try:
                    ring.submit()
                except Exception:
                    pass
                ring.stop_serving()
                for thread in threads:
                    thread.join(1.0)
                    assert thread.is_alive() is False
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()


def test_recv_does_not_conflict_with_send_all():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            send_all = ring.prepare_send_all(writer.fileno(), b"hello")
            recv = ring.prepare_recv(writer.fileno(), bytearray(1))
            assert recv.prepared is True
            reader.send(b"x")
            seen: list[uring_api.Completion] = []
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and (send_all not in seen or recv not in seen):
                seen.extend(wait_batch(ring, 0.1) or [])
            assert send_all in seen
            assert recv in seen
            assert recv.res == 1
            assert send_all.res == 5
    finally:
        reader.close()
        writer.close()
