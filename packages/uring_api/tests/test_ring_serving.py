import errno
import os
import signal
import socket
import threading
import time

import pytest

import uring_api

from helpers import (
    break_wait_from_other_thread,
    require_setup_flags,
    wait_one,
    wait_until_running,
)
from conftest import require_uring

# Waiter-held submit on a plain ring, and end-of-turn on the SQPOLL default.
# Both must publish a waitable SQE filled from a callback. The cases that
# must leave a nowait-only close queued stay on flags=0.
_WAITER_GATE_RINGS = pytest.mark.parametrize(
    "ring_flags",
    [
        pytest.param(0, id="plain"),
        pytest.param(None, id="sqpoll-default"),
    ],
)


def _ring(ring_flags: int | None, callback=None) -> uring_api.Ring:
    if ring_flags is None:
        return uring_api.Ring(callback=callback, workers=True)
    return uring_api.Ring(flags=ring_flags, callback=callback, workers=True)


def test_workers_mode_is_fixed_at_construction():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.workers is False
        with pytest.raises(AttributeError):
            ring.workers = True
        with pytest.raises(RuntimeError, match="serve_completions"):
            ring.serve_completions()

    with uring_api.Ring(workers=True) as ring:
        assert ring.workers is True
        with pytest.raises(AttributeError):
            ring.workers = False
        with pytest.raises(RuntimeError, match="poll"):
            ring.poll(0)


def test_worker_ring_does_not_reap_when_no_worker_is_running():
    """A worker ring leaves a ready CQE for serve_completions()."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(flags=0, workers=True) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(4))
            assert ring.submit() >= 1
            writer.send(b"ping")
            time.sleep(0.05)
            started = time.monotonic()
            assert ring.wait(0.2) == []
            assert time.monotonic() - started < 0.15
            assert ring.pending_count() == 1
    finally:
        reader.close()
        writer.close()


def test_ring_wait_batches_multiple_ready_completions_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        with uring_api.Ring() as ring:
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 150)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 151)
            right.send(b"ab")
            batch = ring.wait(1.0)

        assert len(batch) == 2
        by_user_data = {completion.user_data: completion for completion in batch}
        assert by_user_data[150].res == 1
        assert by_user_data[151].res == 1
    finally:
        left.close()
        right.close()


def test_ring_recv_multishot_wait_from_allow_threads_path():
    """Multishot CQE drain updates refcount_mutex from Py_BEGIN_ALLOW_THREADS.

    Free-threaded builds must not use PyCriticalSection on that path (see
    uring_api_refcount_mutex_lock in uring_api_common.h).
    """

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                ring.prepare_recv_multishot(reader.fileno(), buf_group, 0, 99)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise

            writer.send(b"x")
            batch = ring.wait(1.0)

        assert len(batch) == 1
        assert batch[0].multishot is True
        assert batch[0].res == 1
    finally:
        reader.close()
        writer.close()


def test_ring_break_wait_interrupts_wait_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        results: list[object] = []
        thread = threading.Thread(target=lambda: results.append(ring.wait(10.0)))
        thread.start()
        break_wait_from_other_thread(ring)
        thread.join(1.0)
        if thread.is_alive():
            break_wait_from_other_thread(ring)
            thread.join(1.0)

    assert thread.is_alive() is False
    assert results == [[]]


def _start_callback_service(ring: uring_api.Ring) -> threading.Thread:
    """Workers call the callback, so wait() parks instead of reaping."""

    thread = threading.Thread(target=ring.serve_completions)
    thread.start()
    wait_until_running(ring)
    return thread


def _stop_callback_service(ring: uring_api.Ring, thread: threading.Thread) -> None:
    ring.stop_serving()
    thread.join(1.0)
    assert not thread.is_alive()


def test_ring_wait_timeout_while_workers_call_the_callback():
    """A blocking wait() while workers call the callback parks until timeout."""

    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        assert ring.driver_waiting is False
        assert ring.driver_blocks is False
        service = _start_callback_service(ring)
        try:
            assert ring.wait(0) is None
            assert ring.driver_blocks is False
            started = time.monotonic()
            assert ring.wait(0.05) is None
            elapsed = time.monotonic() - started
            assert elapsed >= 0.04
            assert elapsed < 0.5
            assert ring.driver_waiting is False
            assert ring.driver_blocks is True
            ring.note_driver_waiting(True)
            assert ring.driver_waiting is True
            ring.note_driver_waiting(False)
            assert ring.driver_waiting is False
            assert ring.driver_blocks is True
            assert ring.wait(0) is None
            assert ring.driver_blocks is True
        finally:
            _stop_callback_service(ring, service)


def test_ring_wait_sigint_raises_keyboardinterrupt_while_workers_call_the_callback():
    """SIGINT during a blocking wait() raises KeyboardInterrupt in the caller."""

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
            service = _start_callback_service(ring)
            try:
                done = threading.Event()

                def interrupt_then_unstick() -> None:
                    time.sleep(0.15)
                    os.kill(os.getpid(), signal.SIGINT)
                    if not done.wait(2.0):
                        break_wait_from_other_thread(ring)

                thread = threading.Thread(target=interrupt_then_unstick, daemon=True)
                started = time.monotonic()
                thread.start()
                with pytest.raises(KeyboardInterrupt):
                    ring.wait(None)
                elapsed = time.monotonic() - started
                done.set()
                thread.join(1.0)

                assert elapsed < 1.0
                assert ring.driver_waiting is False
                closed = time.monotonic()
                assert ring.wait(0.05) is None
                assert time.monotonic() - closed >= 0.04
                break_wait_from_other_thread(ring)
                opened = time.monotonic()
                assert ring.wait(0.3) is None
                assert time.monotonic() - opened < 0.15
            finally:
                _stop_callback_service(ring, service)
    finally:
        signal.signal(signal.SIGINT, previous)


def test_ring_wait_sigint_raises_keyboardinterrupt_while_workers_package():
    """A packaged wait() returns the exception PyErr_CheckSignals() set.

    The default SIGINT handler sets KeyboardInterrupt. The slice is 100ms.
    """

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        with uring_api.Ring(workers=True) as ring:
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            try:
                wait_until_running(ring)
                done = threading.Event()

                def interrupt() -> None:
                    time.sleep(0.05)
                    os.kill(os.getpid(), signal.SIGINT)
                    done.wait(2.0)

                thread = threading.Thread(target=interrupt, daemon=True)
                started = time.monotonic()
                thread.start()
                with pytest.raises(KeyboardInterrupt):
                    ring.wait(None)
                elapsed = time.monotonic() - started
                done.set()
                thread.join(1.0)
                assert elapsed < 1.0
                assert ring.wait(0) == []
            finally:
                ring.stop_serving()
                worker.join(1.0)
            assert not worker.is_alive()
    finally:
        signal.signal(signal.SIGINT, previous)


def test_ring_wait_signal_without_exception_keeps_waiting_while_workers_call_the_callback():
    """A handler that returns does not end the wait. The next slice continues."""

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    marks: list[float] = []

    def note(signum: int, _frame: object) -> None:
        marks.append(time.monotonic())

    signal.signal(signal.SIGINT, note)
    try:
        with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
            service = _start_callback_service(ring)
            try:

                def poke() -> None:
                    time.sleep(0.1)
                    os.kill(os.getpid(), signal.SIGINT)

                thread = threading.Thread(target=poke, daemon=True)
                started = time.monotonic()
                thread.start()
                assert ring.wait(0.4) is None
                elapsed = time.monotonic() - started
                thread.join(1.0)

                assert marks
                assert elapsed >= 0.35
                assert ring.driver_waiting is False
                closed = time.monotonic()
                assert ring.wait(0.05) is None
                assert time.monotonic() - closed >= 0.04
            finally:
                _stop_callback_service(ring, service)
    finally:
        signal.signal(signal.SIGINT, previous)


def test_ring_break_wait_wakes_wait_while_workers_call_the_callback():
    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        service = _start_callback_service(ring)
        try:
            results: list[object] = []
            thread = threading.Thread(target=lambda: results.append(ring.wait(10.0)))
            thread.start()
            deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            break_wait_from_other_thread(ring)
            thread.join(1.0)
            if thread.is_alive():
                break_wait_from_other_thread(ring)
                thread.join(1.0)

            assert thread.is_alive() is False
            assert results == [None]
        finally:
            _stop_callback_service(ring, service)


def test_owner_break_wait_does_not_latch_by_default():
    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        assert ring.skip_owner_break_wait is True
        with pytest.raises(AttributeError):
            ring.skip_owner_break_wait = False
        service = _start_callback_service(ring)
        try:
            ring.break_wait()
            results: list[object] = []
            thread = threading.Thread(target=lambda: results.append(ring.wait(0.4)))
            thread.start()
            deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            time.sleep(0.05)
            assert thread.is_alive() is True
            thread.join(1.0)
            assert thread.is_alive() is False
            assert results == [None]
        finally:
            if thread.is_alive():
                break_wait_from_other_thread(ring)
                thread.join(1.0)
            _stop_callback_service(ring, service)


def test_owner_break_wait_latches_when_skip_disabled():
    require_uring()

    with uring_api.Ring(skip_owner_break_wait=False, callback=lambda _completion: None, workers=True) as ring:
        assert ring.skip_owner_break_wait is False
        with pytest.raises(AttributeError):
            ring.skip_owner_break_wait = True
        service = _start_callback_service(ring)
        try:
            ring.break_wait()
            started = time.monotonic()
            assert ring.wait(1.0) is None
            assert time.monotonic() - started < 0.3
            started = time.monotonic()
            assert ring.wait(0.05) is None
            assert time.monotonic() - started >= 0.04
        finally:
            _stop_callback_service(ring, service)


def test_owner_break_wait_sticks_for_a_later_waiter_when_skip_disabled():
    """A break_wait that arrives before the other thread parks must still wake it."""

    require_uring()

    with uring_api.Ring(flags=0, skip_owner_break_wait=False, callback=lambda _completion: None, workers=True) as ring:
        service = _start_callback_service(ring)
        try:
            ring.break_wait()
            results: list[object] = []
            thread = threading.Thread(target=lambda: results.append(ring.wait(1.0)))
            thread.start()
            thread.join(0.4)
            assert thread.is_alive() is False
            assert results == [None]
        finally:
            _stop_callback_service(ring, service)


def test_ring_break_wait_latches_wait_before_park_when_available():
    """break_wait opens the park inside wait() immediately (not only after a NOP CQE)."""

    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        service = _start_callback_service(ring)
        try:
            break_wait_from_other_thread(ring)
            results: list[object] = []
            thread = threading.Thread(target=lambda: results.append(ring.wait(1.0)))
            thread.start()
            thread.join(0.4)
            assert thread.is_alive() is False
            assert results == [None]
            started = time.monotonic()
            assert ring.wait(0.05) is None
            assert time.monotonic() - started >= 0.04
        finally:
            _stop_callback_service(ring, service)


def test_ring_break_wait_opens_park_while_serving_when_available():
    """While serve workers own the CQ, break_wait still opens the park inside wait()."""

    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        service = _start_callback_service(ring)
        try:
            break_wait_from_other_thread(ring)
            started = time.monotonic()
            assert ring.wait(1.0) is None
            assert time.monotonic() - started < 0.3
        finally:
            _stop_callback_service(ring, service)


def test_ring_wait_with_callback_delivers_and_returns_none_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        completions: list[uring_api.Completion] = []

        def callback(completion):
            completions.append(completion)
            ring.break_wait()

        with uring_api.Ring(callback=callback) as ring:
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 170)
            right.send(b"x")
            result = ring.wait(1.0)

        assert result is None
        assert len(completions) == 1
        assert completions[0].user_data == 170
        assert completions[0].res == 1
    finally:
        left.close()
        right.close()


def test_ring_wait_with_callback_skips_empty_batch_when_available():
    require_uring()

    calls: list[object] = []

    def callback(completion):
        calls.append(completion)

    with uring_api.Ring(callback=callback) as ring:
        result = ring.wait(0.0)

    assert result is None
    assert calls == []


def test_ring_break_wait_with_callback_returns_none_without_callback_when_available():
    require_uring()

    calls: list[object] = []
    results: list[object] = []

    def callback(completion):
        calls.append(completion)

    with uring_api.Ring(callback=callback) as ring:
        thread = threading.Thread(target=lambda: results.append(ring.wait(10.0)))
        thread.start()
        break_wait_from_other_thread(ring)
        thread.join(1.0)
        if thread.is_alive():
            break_wait_from_other_thread(ring)
            thread.join(1.0)

    assert thread.is_alive() is False
    assert results == [None]
    assert calls == []

def test_ring_rejects_concurrent_wait_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        started = threading.Event()
        results: list[object] = []
        errors: list[BaseException] = []

        def wait_in_thread():
            started.set()
            try:
                results.append(ring.wait(10.0))
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        thread = threading.Thread(target=wait_in_thread)
        thread.start()
        assert started.wait(1.0)

        for _ in range(10000):
            try:
                completion = wait_one(ring, 0)
            except RuntimeError as exc:
                assert "another wait is already active" in str(exc)
                break
            assert completion is None
        else:
            pytest.fail("concurrent wait was not rejected")

        break_wait_from_other_thread(ring)
        thread.join(1.0)
        if thread.is_alive():
            break_wait_from_other_thread(ring)
            thread.join(1.0)

    assert thread.is_alive() is False
    assert errors == []
    assert results == [[]]

def test_ring_wait_with_callback_delivers_each_ready_cqe_when_available():
    """Peek extras still drain in one wait, but the callback runs once per CQE."""

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        completions: list[uring_api.Completion] = []

        def callback(completion):
            completions.append(completion)
            ring.break_wait()

        with uring_api.Ring(callback=callback) as ring:
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 160)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 161)
            right.send(b"ab")
            result = ring.wait(1.0)

        assert result is None
        assert {c.user_data for c in completions} == {160, 161}
        assert all(c.res == 1 for c in completions)
    finally:
        left.close()
        right.close()


def test_ring_serve_completions_delivers_each_cqe_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        completions: list[uring_api.Completion] = []
        delivered = threading.Event()

        def callback(completion):
            completions.append(completion)
            if len(completions) >= 2:
                delivered.set()

        with uring_api.Ring(callback=callback, workers=True) as ring:
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 160)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 161)
            ring.submit()
            right.send(b"ab")
            assert delivered.wait(1.0)
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()

        assert {c.user_data for c in completions} == {160, 161}
        assert all(c.res == 1 for c in completions)
    finally:
        left.close()
        right.close()


def test_ring_serve_completions_invokes_callback_when_available():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        delivered = threading.Event()
        completions: list[uring_api.Completion] = []

        with uring_api.Ring(callback=lambda completion: (completions.append(completion), delivered.set()), workers=True) as ring:
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)

            assert ring.wait(0) is None

            buf = bytearray(5)
            ring.prepare_recv(reader.fileno(), buf, 0, 125)
            ring.submit()
            writer.send(b"hello")
            assert delivered.wait(1.0)

            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()
            assert not ring.running

            ring.reset_serving()
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()
            assert not ring.running

        assert completions
        assert completions[0].user_data == 125
        assert completions[0].res == 5
        assert completions[0].result == 5
        assert bytes(buf) == b"hello"
    finally:
        reader.close()
        writer.close()

def test_ring_serve_completions_delivers_socketpair_round_trip_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        delivered = threading.Event()
        completions: list[uring_api.Completion] = []

        def callback(completion):
            completions.append(completion)
            if len(completions) == 2:
                delivered.set()

        with uring_api.Ring(callback=callback, workers=True) as ring:
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)
            recv_buf = bytearray(4)
            ring.prepare_recv(left.fileno(), recv_buf, 0, 132)
            ring.prepare_send(right.fileno(), b"pong", 0, 133)
            ring.submit()

            assert delivered.wait(1.0)
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()

        by_user_data = {completion.user_data: completion for completion in completions}
        assert by_user_data[132].res == 4
        assert by_user_data[132].result == 4
        assert bytes(recv_buf) == b"pong"
        assert by_user_data[133].res == 4
        assert by_user_data[133].result == 4
    finally:
        left.close()
        right.close()


@_WAITER_GATE_RINGS
def test_callback_prepare_is_submitted_while_the_other_worker_waits_when_available(ring_flags: int | None):
    """Prepare from a delivery callback must reach a waiter already in the kernel.

    Two service threads: one can be inside ``io_uring_wait_cqe`` while the
    other runs the callback. The host is parked in ``wait()`` and does
    not submit again. The SQE filled by the callback still has to be entered.
    ``plain`` is the waiter-held rule. ``sqpoll-default`` publishes at end of turn.
    """

    require_uring()

    left, right = socket.socketpair()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        callback_entered = threading.Event()
        send_done = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data == 1:
                callback_entered.set()
                assert release_callback.wait(2.0)
                assert ring is not None
                ring.prepare_send(right.fileno(), b"pong", 0, 2)
                return
            send_done.set()
            assert ring is not None
            ring.break_wait()

        ring = _ring(ring_flags, callback=callback)
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        # let the other worker take the unique-waiter role and enter
        time.sleep(0.05)
        parked_result: list[object] = []
        parked = threading.Thread(target=lambda: parked_result.append(ring.wait(2.0)))
        parked.start()
        deadline = time.monotonic() + 1.0
        while not ring.driver_waiting and time.monotonic() < deadline:
            time.sleep(0.001)
        assert ring.driver_waiting is True
        release_callback.set()
        parked.join(2.0)
        assert parked_result == [None]
        assert send_done.wait(1.0)
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


@_WAITER_GATE_RINGS
def test_callback_nowait_close_rides_a_waitable_prepare_when_available(ring_flags: int | None):
    """A close queued beside a waitable send is published with that send.

    On a plain ring the close does not move the waitable count; the send
    does, and one publish flushes the ordered queue. The SQPOLL default
    publishes at end of turn. The host is parked in ``wait()``.
    """

    require_uring()

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        callback_entered = threading.Event()
        send_done = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data == 1:
                callback_entered.set()
                assert release_callback.wait(2.0)
                assert ring is not None
                assert ring.prepare_close_nowait(spare_fd) is None
                ring.prepare_send(right.fileno(), b"pong", 0, 2)
                return
            send_done.set()
            assert ring is not None
            ring.break_wait()

        ring = _ring(ring_flags, callback=callback)
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        time.sleep(0.05)
        parked_result: list[object] = []
        parked = threading.Thread(target=lambda: parked_result.append(ring.wait(2.0)))
        parked.start()
        deadline = time.monotonic() + 1.0
        while not ring.driver_waiting and time.monotonic() < deadline:
            time.sleep(0.001)
        assert ring.driver_waiting is True
        release_callback.set()
        parked.join(2.0)
        assert parked_result == [None]
        assert send_done.wait(1.0)
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                closed = True
                break
            time.sleep(0.01)
        assert closed
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        try:
            os.close(spare_fd)
        except OSError:
            pass
        left.close()
        right.close()


def test_callback_nowait_close_stays_queued_while_the_other_worker_waits_when_available():
    """Without SQPOLL, a callback that prepared only a non-waitable SQE does not enter.

    ``prepare_close_nowait`` does not move the waitable thread count, so the
    worker leaves it queued even while the other worker holds the reaper and
    the host is parked in ``wait()``. ``submit()`` publishes it.
    ``flags=0`` keeps this ring off the SQPOLL default.
    """

    require_uring()

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        callback_entered = threading.Event()
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            callback_entered.set()
            assert release_callback.wait(2.0)
            assert ring is not None
            assert ring.prepare_close_nowait(spare_fd) is None
            prepared.set()

        ring = uring_api.Ring(flags=0, callback=callback, workers=True)
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        # let the other worker take the unique-waiter role and enter
        time.sleep(0.05)
        parked_result: list[object] = []
        parked = threading.Thread(target=lambda: parked_result.append(ring.wait(2.0)))
        parked.start()
        deadline = time.monotonic() + 1.0
        while not ring.driver_waiting and time.monotonic() < deadline:
            time.sleep(0.001)
        assert ring.driver_waiting is True
        before = ring.stats()
        queued = before["submit_main_sqes"] + before["submit_worker_sqes"]
        release_callback.set()
        assert prepared.wait(1.0)
        # publish runs after the callback returns. a submit would land well
        # inside this window.
        time.sleep(0.2)
        stats = ring.stats()
        assert stats["submit_main_sqes"] + stats["submit_worker_sqes"] == queued
        os.fstat(spare_fd)
        assert ring.submit() == 1
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                closed = True
                break
            time.sleep(0.01)
        assert closed
        break_wait_from_other_thread(ring)
        parked.join(2.0)
        assert parked_result == [None]
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        try:
            os.close(spare_fd)
        except OSError:
            pass
        left.close()
        right.close()


def test_sqpoll_callback_publishes_nowait_close():
    """SQPOLL publishes a nowait close when the handler returns.

    The same close stays queued on a ring without SQPOLL. The worker's
    end-of-turn publish is enough here: the fd closes without another
    ``submit()``.
    """

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert release_callback.wait(2.0)
            assert ring is not None
            assert ring.prepare_close_nowait(spare_fd) is None
            prepared.set()

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SQPOLL, callback=callback, workers=True)
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() == 1
        assert right.send(b"ping") == 4
        before = ring.stats()
        queued = before["submit_main_sqes"] + before["submit_worker_sqes"]
        release_callback.set()
        assert prepared.wait(1.0)
        time.sleep(0.2)
        stats = ring.stats()
        assert stats["submit_main_sqes"] + stats["submit_worker_sqes"] == queued + 1
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                closed = True
                break
            time.sleep(0.01)
        assert closed
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        try:
            os.close(spare_fd)
        except OSError:
            pass
        left.close()
        right.close()


def test_callback_nowait_close_stays_queued_before_the_host_has_blocked_when_available():
    """Without SQPOLL, a poll-only host does not enter for a non-waitable-only batch.

    Qt ``turn()`` only calls ``wait(0)``. ``driver_blocks`` stays false, and
    ``wait(0)`` flushes only a waitable queue. The close stays queued until
    ``submit()``. ``flags=0`` keeps this ring off the SQPOLL default.
    """

    require_uring()

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        callback_entered = threading.Event()
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            callback_entered.set()
            assert release_callback.wait(2.0)
            assert ring is not None
            assert ring.prepare_close_nowait(spare_fd) is None
            prepared.set()

        ring = uring_api.Ring(flags=0, callback=callback, workers=True)
        assert ring.driver_blocks is False
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        # let the other worker take the unique-waiter role and enter
        time.sleep(0.05)
        assert ring.driver_blocks is False
        assert ring.driver_waiting is False
        before = ring.stats()
        queued = before["submit_main_sqes"] + before["submit_worker_sqes"]
        release_callback.set()
        assert prepared.wait(1.0)
        time.sleep(0.2)
        stats = ring.stats()
        assert stats["submit_main_sqes"] + stats["submit_worker_sqes"] == queued
        assert ring.driver_blocks is False
        os.fstat(spare_fd)
        assert ring.submit() == 1
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                closed = True
                break
            time.sleep(0.01)
        assert closed
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        try:
            os.close(spare_fd)
        except OSError:
            pass
        left.close()
        right.close()


def test_callback_nowait_close_waits_for_the_awake_host_after_it_has_blocked_when_available():
    """Without SQPOLL, an awake host owns the next submit after it has blocked once.

    The callback fills a nowait close while the other worker is the reaper
    and the host is not inside its park. The close stays queued, and the
    fd stays open, until the host calls ``submit()``. ``flags=0`` keeps this
    ring off the SQPOLL default.
    """

    require_uring()

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    try:
        left.setblocking(False)
        right.setblocking(False)
        callback_entered = threading.Event()
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            callback_entered.set()
            assert release_callback.wait(2.0)
            assert ring is not None
            assert ring.prepare_close_nowait(spare_fd) is None
            prepared.set()

        ring = uring_api.Ring(flags=0, callback=callback, workers=True)
        ring.note_driver_waiting(True)
        ring.note_driver_waiting(False)
        assert ring.driver_blocks is True
        assert ring.driver_waiting is False
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        # let the other worker take the unique-waiter role and enter
        time.sleep(0.05)
        assert ring.driver_waiting is False
        before = ring.stats()
        queued = before["submit_main_sqes"] + before["submit_worker_sqes"]
        release_callback.set()
        assert prepared.wait(1.0)
        # publish runs after the callback returns. a submit would land well
        # inside this window; the latch must keep the close queued.
        time.sleep(0.2)
        stats = ring.stats()
        assert stats["submit_main_sqes"] + stats["submit_worker_sqes"] == queued
        os.fstat(spare_fd)
        assert ring.submit() == 1
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                closed = True
                break
            time.sleep(0.01)
        assert closed
    finally:
        release_callback.set()
        if ring is not None:
            ring.stop_serving()
        for thread in threads:
            thread.join(2.0)
        if ring is not None:
            ring.close()
        try:
            os.close(spare_fd)
        except OSError:
            pass
        left.close()
        right.close()


def test_ring_serving_workers_can_dispatch_while_another_callback_blocks_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        first_callback_blocking = threading.Event()
        release_first_callback = threading.Semaphore(0)
        delivered_two = threading.Event()
        completions: list[uring_api.Completion] = []
        lock = threading.Lock()

        def callback(completion):
            with lock:
                prev_count = len(completions)
                completions.append(completion)
                count = len(completions)
            if prev_count == 0 and count >= 1:
                first_callback_blocking.set()
                if count == 1:
                    release_first_callback.acquire()
            if count >= 2:
                delivered_two.set()

        with uring_api.Ring(callback=callback, workers=True) as ring:
            threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
            for thread in threads:
                thread.start()
            wait_until_running(ring)
            first_buf = bytearray(1)
            second_buf = bytearray(1)
            ring.prepare_recv(left.fileno(), first_buf, 0, 140)
            ring.submit()
            right.send(b"x")
            assert first_callback_blocking.wait(1.0)

            ring.prepare_recv(left.fileno(), second_buf, 0, 141)
            ring.submit()
            right.send(b"y")
            assert delivered_two.wait(1.0)
            release_first_callback.release()
            ring.stop_serving()
            for thread in threads:
                thread.join(3.0)
                assert not thread.is_alive()

        by_user_data = {completion.user_data: completion for completion in completions}
        assert by_user_data[140].result == 1
        assert by_user_data[141].result == 1
        assert {bytes(first_buf), bytes(second_buf)} == {b"x", b"y"}
    finally:
        release_first_callback.release()
        left.close()
        right.close()


def test_ring_serving_workers_split_a_ready_burst_when_available():
    """A peeked burst is a work queue: one blocked callback must not stall the rest."""

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        first_callback_blocking = threading.Event()
        release_first_callback = threading.Semaphore(0)
        delivered_two = threading.Event()
        completions: list[uring_api.Completion] = []
        lock = threading.Lock()

        def callback(completion):
            with lock:
                prev_count = len(completions)
                completions.append(completion)
                count = len(completions)
            if prev_count == 0:
                first_callback_blocking.set()
                release_first_callback.acquire()
            if count >= 2:
                delivered_two.set()

        with uring_api.Ring(callback=callback, workers=True) as ring:
            threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
            for thread in threads:
                thread.start()
            wait_until_running(ring)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 180)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 181)
            ring.submit()
            right.send(b"xy")
            assert first_callback_blocking.wait(1.0)
            assert delivered_two.wait(1.0), "second CQE stayed queued behind a blocked callback"
            release_first_callback.release()
            ring.stop_serving()
            for thread in threads:
                thread.join(3.0)
                assert not thread.is_alive()

        assert {c.user_data for c in completions} == {180, 181}
    finally:
        release_first_callback.release()
        left.close()
        right.close()

def _run_serve_completions(ring: uring_api.Ring) -> BaseException | None:
    try:
        ring.serve_completions()
    except BaseException as exc:
        return exc
    return None

def test_ring_serve_completions_propagates_callback_error_to_worker():
    require_uring()

    reader, writer = socket.socketpair()
    errors: list[BaseException] = []

    def fail_callback(completion):
        raise RuntimeError("callback failed")

    ring = uring_api.Ring(callback=fail_callback, workers=True)
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        thread = threading.Thread(target=lambda: errors.append(_run_serve_completions(ring)))
        thread.start()
        wait_until_running(ring)
        ring.prepare_recv(reader.fileno(), bytearray(1), 0, 126)
        ring.submit()
        writer.send(b"x")

        thread.join(1.0)
        assert not thread.is_alive()
        assert len(errors) == 1
        assert str(errors[0]) == "callback failed"
        assert not ring.running
    finally:
        if thread is not None and thread.is_alive():
            ring.stop_serving()
            thread.join(1.0)
        ring.close()
        reader.close()
        writer.close()


def test_ring_callback_error_exits_only_failing_worker():
    require_uring()

    reader, writer = socket.socketpair()
    errors: list[BaseException] = []
    fail_once = {"done": False}

    def fail_once_callback(completion):
        if not fail_once["done"]:
            fail_once["done"] = True
            raise RuntimeError("callback failed")

    ring = uring_api.Ring(callback=fail_once_callback, workers=True)
    threads: list[threading.Thread] = []
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        # either worker may reap. SQPOLL does not pin that to thread 0.
        threads = [
            threading.Thread(target=lambda: errors.append(_run_serve_completions(ring))),
            threading.Thread(target=lambda: errors.append(_run_serve_completions(ring))),
        ]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(reader.fileno(), bytearray(1), 0, 126)
        ring.submit()
        writer.send(b"x")

        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            failed = [exc for exc in errors if exc is not None]
            if len(failed) == 1 and sum(thread.is_alive() for thread in threads) == 1:
                break
            time.sleep(0.01)

        failed = [exc for exc in errors if exc is not None]
        assert len(failed) == 1
        assert str(failed[0]) == "callback failed"
        assert ring.running
        assert sum(thread.is_alive() for thread in threads) == 1

        ring.stop_serving()
        for thread in threads:
            thread.join(1.0)
            assert not thread.is_alive()
    finally:
        if threads:
            ring.stop_serving()
            for thread in threads:
                if thread.is_alive():
                    thread.join(1.0)
        ring.close()
        reader.close()
        writer.close()

def test_ring_exception_handler_absorbs_callback_error_and_keeps_serving():
    require_uring()

    reader, writer = socket.socketpair()
    handled: list[dict[str, object]] = []
    invocations = 0
    delivered = 0

    def callback(completion):
        nonlocal invocations, delivered
        invocations += 1
        if invocations == 1:
            raise RuntimeError("callback failed")
        delivered += 1

    def exception_handler(context):
        handled.append(context)

    ring = uring_api.Ring(callback=callback, workers=True)
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.exception_handler = exception_handler
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        wait_until_running(ring)
        ring.prepare_recv(reader.fileno(), bytearray(1), 0, 126)
        ring.submit()
        writer.send(b"x")

        deadline = time.monotonic() + 1.0
        while len(handled) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)

        ring.prepare_recv(reader.fileno(), bytearray(1), 0, 127)
        ring.submit()
        writer.send(b"y")

        while delivered < 1 and time.monotonic() < deadline:
            time.sleep(0.01)

        assert invocations == 2
        assert delivered == 1
        assert len(handled) == 1
        assert handled[0]["message"] == "Exception in delivery callback"
        assert str(handled[0]["exception"]) == "callback failed"
        assert handled[0]["ring"] is ring
        assert handled[0]["completion"].user_data == 126
        assert ring.running

        ring.stop_serving()
        thread.join(1.0)
        assert not thread.is_alive()
    finally:
        if thread is not None and thread.is_alive():
            ring.stop_serving()
            thread.join(1.0)
        ring.close()
        reader.close()
        writer.close()

def test_ring_exception_handler_failure_propagates_to_worker():
    require_uring()

    reader, writer = socket.socketpair()
    errors: list[BaseException] = []

    def fail_callback(completion):
        raise RuntimeError("callback failed")

    def failing_handler(context):
        raise ValueError("handler failed")

    ring = uring_api.Ring(callback=fail_callback, workers=True)
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.exception_handler = failing_handler
        thread = threading.Thread(target=lambda: errors.append(_run_serve_completions(ring)))
        thread.start()
        wait_until_running(ring)
        ring.prepare_recv(reader.fileno(), bytearray(1), 0, 126)
        ring.submit()
        writer.send(b"x")

        thread.join(1.0)
        assert not thread.is_alive()
        assert len(errors) == 1
        assert str(errors[0]) == "handler failed"
        assert not ring.running
    finally:
        if thread is not None and thread.is_alive():
            ring.stop_serving()
            thread.join(1.0)
        ring.close()
        reader.close()
        writer.close()

def test_ring_exception_handler_property_validation_when_available():
    require_uring()

    def handler(context):
        return None

    with uring_api.Ring() as ring:
        assert ring.exception_handler is None
        ring.exception_handler = handler
        assert ring.exception_handler is handler
        ring.exception_handler = None
        assert ring.exception_handler is None

        with pytest.raises(TypeError, match="exception_handler must be callable or None"):
            ring.exception_handler = object()
        with pytest.raises(TypeError, match="cannot delete exception_handler"):
            del ring.exception_handler

def test_ring_allows_exception_handler_change_while_completion_service_runs_when_available():
    require_uring()

    seen: list[str] = []

    def replacement_handler(context):
        seen.append(str(context["exception"]))

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        try:
            wait_until_running(ring)
            ring.exception_handler = replacement_handler
            assert ring.exception_handler is replacement_handler
        finally:
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()
            assert seen == []

def test_ring_callback_property_validation_when_available():
    require_uring()

    def callback(completion):
        return None

    with uring_api.Ring(callback=callback) as ring:
        assert ring.callback is callback

    with uring_api.Ring() as ring:
        assert ring.callback is None
        with pytest.raises(AttributeError):
            ring.callback = callback
        with pytest.raises(AttributeError):
            ring.callback = None
        with pytest.raises(AttributeError):
            ring.callback = object()
        with pytest.raises(AttributeError):
            del ring.callback

    with pytest.raises(TypeError, match="callback must be callable or None"):
        uring_api.Ring(callback=object())

def test_ring_serve_without_callback_packages_for_wait_when_available():
    """No callback: the worker packages, and wait() on this thread returns the list."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(workers=True) as ring:
            assert ring.deliver_on_worker is True
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            try:
                wait_until_running(ring)
                ring.prepare_recv(reader.fileno(), bytearray(4), 0, 404)
                ring.submit()
                writer.send(b"ping")
                batch = ring.wait(1.0)
                assert len(batch) == 1
                assert batch[0].user_data == 404
                assert batch[0].res == 4
                stats = ring.stats()
                assert stats["wait_calls"] == 0
                # the reaper stores wait_back_cqes after it wakes this wait.
                # a free-threaded stats() can see cqe one completion ahead.
                assert stats["cqe"] >= 1
                assert stats["wait_front_cqes"] == 0
                assert 0 <= stats["cqe"] - stats["wait_back_cqes"] <= 1
            finally:
                ring.stop_serving()
                worker.join(1.0)
            assert not worker.is_alive()
    finally:
        reader.close()
        writer.close()

def test_ring_reset_serving_clears_stop_flag_when_available():
    require_uring()

    calls = 0

    def callback(completion):
        nonlocal calls
        calls += 1

    with uring_api.Ring(callback=callback, workers=True) as ring:
        ring.stop_serving()
        ring.serve_completions()
        assert calls == 0
        ring.reset_serving()
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        wait_until_running(ring)
        ring.stop_serving()
        thread.join(1.0)
        assert not thread.is_alive()

def test_ring_rejects_callback_change_while_completion_service_runs_when_available():
    require_uring()

    with uring_api.Ring(callback=lambda _completion: None, workers=True) as ring:
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        try:
            wait_until_running(ring)
            with pytest.raises(AttributeError):
                ring.callback = lambda _completion: None
        finally:
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()


def _wait_driver(ring: uring_api.Ring, timeout: float = 1.0) -> None:
    deadline = time.monotonic() + timeout
    while not ring.driver_waiting and time.monotonic() < deadline:
        time.sleep(0.001)
    assert ring.driver_waiting is True


def _unpublished(ring: uring_api.Ring) -> int:
    stats = ring.stats()
    submitted = stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]
    return stats["sqe"] - submitted


def test_single_issuer_worker_enter_fails_and_the_host_wait_returns():
    """The callback fills a free slot. EEXIST stops that worker, and the host wait returns.

    Nothing was queued for the host. The last worker leaving ends the same
    wait that delivers a packaged batch.
    """

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    parked: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()
        errors: list[BaseException] = []

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert ring is not None
            ring.prepare_recv(left.fileno(), bytearray(4), 0, 2)
            prepared.set()

        def run_worker() -> None:
            assert ring is not None
            try:
                ring.serve_completions()
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, callback=callback, workers=True)
        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() >= 1

        results: list[object] = []
        parked = threading.Thread(target=lambda: results.append(ring.wait(2.0)))
        parked.start()
        _wait_driver(ring)
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0)
        worker.join(2.0)
        assert worker.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        assert ring.stats()["submit_worker_sqes"] == 0
        assert _unpublished(ring) >= 1
        parked.join(1.0)
        assert parked.is_alive() is False
        assert results == [None]
    finally:
        if ring is not None and parked is not None and parked.is_alive():
            ring.close()
            parked.join(1.0)
        if ring is not None and worker is not None and worker.is_alive():
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_single_issuer_full_queue_prepare_stops_the_worker_when_available():
    """A full SQ makes the worker enter. The kernel returns EEXIST.

    Nowait closes fill free slots. The following recv has no slot, so
    make_room enters from the callback and that worker stops. The host
    wait returns once that worker is gone and nothing was queued.
    """

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    spare_fds: list[int] = []
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    parked: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()
        errors: list[BaseException] = []

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert ring is not None
            for _ in range(ring.sq_entries):
                spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                spare_fds.append(spare.detach())
                ring.prepare_close_nowait(spare_fds[-1])
            ring.prepare_recv(left.fileno(), bytearray(4), 0, 2)
            prepared.set()

        def run_worker() -> None:
            assert ring is not None
            try:
                ring.serve_completions()
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER, callback=callback, workers=True)
        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() >= 1

        results: list[object] = []
        parked = threading.Thread(target=lambda: results.append(ring.wait(2.0)))
        parked.start()
        _wait_driver(ring)
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0) is False
        worker.join(2.0)
        assert worker.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        assert ring.stats()["submit_worker_sqes"] == 0
        parked.join(1.0)
        assert parked.is_alive() is False
        assert results == [None]
    finally:
        if ring is not None and parked is not None and parked.is_alive():
            ring.close()
            parked.join(1.0)
        if ring is not None and worker is not None and worker.is_alive():
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()
        for fd in spare_fds:
            try:
                os.close(fd)
            except OSError:
                pass


def test_single_issuer_worker_runs_callback_when_the_host_is_awake():
    """The delivery callback runs. The publish enter fails and leaves the park closed."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()
        errors: list[BaseException] = []

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert ring is not None
            ring.prepare_recv(left.fileno(), bytearray(4), 0, 2)
            prepared.set()

        def run_worker() -> None:
            assert ring is not None
            try:
                ring.serve_completions()
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, callback=callback, workers=True)
        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() >= 1
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0)
        worker.join(2.0)
        assert worker.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        assert _unpublished(ring) >= 1
        # the failed publish did not open the park. the owner publishes the
        # leftover first: a new worker would die on that enter, and wait()
        # would reap instead of parking.
        assert ring.submit() >= 1
        again = threading.Thread(target=ring.serve_completions)
        again.start()
        wait_until_running(ring)
        try:
            started = time.monotonic()
            assert ring.wait(0.2) is None
            assert time.monotonic() - started >= 0.15
        finally:
            ring.stop_serving()
            again.join(1.0)
            assert not again.is_alive()
    finally:
        if ring is not None and worker is not None and worker.is_alive():
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_single_issuer_auto_submit_off_does_not_wake_a_parked_host():
    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    parked: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert ring is not None
            ring.prepare_recv(left.fileno(), bytearray(4), 0, 2)
            prepared.set()

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, auto_submit=False, callback=callback, workers=True)
        worker = threading.Thread(target=ring.serve_completions)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() >= 1

        results: list[object] = []
        parked = threading.Thread(target=lambda: results.append(ring.wait(2.0)))
        parked.start()
        _wait_driver(ring)
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0)
        time.sleep(0.05)
        assert parked.is_alive() is True
        assert _unpublished(ring) >= 1
        break_wait_from_other_thread(ring)
        parked.join(1.0)
        assert parked.is_alive() is False
        assert results == [None]
    finally:
        if ring is not None and parked is not None and parked.is_alive():
            break_wait_from_other_thread(ring)
            parked.join(1.0)
        if ring is not None and worker is not None:
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_plain_ring_worker_does_not_wake_a_parked_host_when_available():
    """A worker that may submit publishes the SQE itself and leaves the parked wait() alone."""

    require_uring()

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    parked: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        second = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data == 1:
                assert ring is not None
                ring.prepare_send(right.fileno(), b"pong", 0, 2)
                return
            if completion.user_data == 2:
                second.set()

        ring = uring_api.Ring(flags=0, callback=callback, workers=True)
        worker = threading.Thread(target=ring.serve_completions)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() >= 1

        results: list[object] = []
        parked = threading.Thread(target=lambda: results.append(ring.wait(2.0)))
        parked.start()
        _wait_driver(ring)
        assert right.send(b"ping") == 4
        assert second.wait(1.0)
        time.sleep(0.05)
        assert parked.is_alive() is True
        assert ring.stats()["submit_worker_sqes"] >= 1
        break_wait_from_other_thread(ring)
        parked.join(1.0)
        assert parked.is_alive() is False
        assert results == [None]
    finally:
        if ring is not None and parked is not None and parked.is_alive():
            break_wait_from_other_thread(ring)
            parked.join(1.0)
        if ring is not None and worker is not None:
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()

