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
    wait_batch,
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


def _ring(ring_flags: int | None) -> uring_api.Ring:
    if ring_flags is None:
        return uring_api.Ring()
    return uring_api.Ring(flags=ring_flags)


def test_ring_wait_batches_multiple_ready_completions_when_available():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        # default SQPOLL publishes each recv at prepare, so the two CQEs
        # can land in separate bursts. lazy publish submits both after the
        # bytes are queued, and one wait harvests them together.
        with uring_api.Ring(always_submit=False) as ring:
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 150)
            ring.prepare_recv(left.fileno(), bytearray(1), 0, 151)
            right.send(b"ab")
            batch = wait_batch(ring, 1.0)

        assert len(batch) == 2
        by_user_data = {completion.user_data: completion for completion in batch}
        assert by_user_data[150].res == 1
        assert by_user_data[151].res == 1
    finally:
        left.close()
        right.close()


def test_ring_recv_multishot_wait_from_allow_threads_path():
    """Multishot wait and copy-queue claim run detached.

    Harvest and the completion_mu updates run with the GIL held. The lock
    is still a pthread mutex, so a detached caller could take it (see
    uring_api_common.h).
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
            batch = wait_batch(ring, 1.0)

        assert len(batch) == 1
        assert batch[0].multishot is True
        assert batch[0].res == 1
    finally:
        reader.close()
        writer.close()


def test_ring_wait_timeout_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
        assert ring.driver_waiting is False
        assert ring.driver_blocks is False
        ring.wait(0)
        assert ring.driver_blocks is False
        ring.wait(0.05)
        assert ring.driver_waiting is False
        assert ring.driver_blocks is True
        ring.note_driver_waiting(True)
        assert ring.driver_waiting is True
        ring.note_driver_waiting(False)
        assert ring.driver_waiting is False
        assert ring.driver_blocks is True
        ring.wait(0)


def test_ring_wait_sigint_raises_keyboardinterrupt():
    """SIGINT during a blocking wait raises KeyboardInterrupt in the caller."""

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        with uring_api.Ring() as ring:
            ring.callback = lambda _completion: None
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
            # the interrupt did not leave the flag set
            started = time.monotonic()
            ring.wait(0.25)
            assert time.monotonic() - started >= 0.2
            break_wait_from_other_thread(ring)
            started = time.monotonic()
            ring.wait(1.0)
            assert time.monotonic() - started < 0.2
    finally:
        signal.signal(signal.SIGINT, previous)


def test_ring_wait_signal_without_exception_keeps_waiting():
    """A handler that returns does not end wait. break_wait does."""

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    marks: list[float] = []

    def note(signum: int, _frame: object) -> None:
        marks.append(time.monotonic())

    signal.signal(signal.SIGINT, note)
    try:
        with uring_api.Ring() as ring:
            ring.callback = lambda _completion: None
            done = threading.Event()

            def poke() -> None:
                time.sleep(0.1)
                os.kill(os.getpid(), signal.SIGINT)
                time.sleep(0.25)
                break_wait_from_other_thread(ring)
                if not done.wait(2.0):
                    break_wait_from_other_thread(ring)

            thread = threading.Thread(target=poke, daemon=True)
            started = time.monotonic()
            thread.start()
            ring.wait(None)
            elapsed = time.monotonic() - started
            done.set()
            thread.join(1.0)

            assert marks
            assert elapsed > 0.25
            assert elapsed < 1.5
            assert ring.driver_waiting is False
            # break_wait consumed the leave flag
            started = time.monotonic()
            ring.wait(0.25)
            assert time.monotonic() - started >= 0.2
    finally:
        signal.signal(signal.SIGINT, previous)


def test_wait_joins_workers_delivers_and_leaves_on_break_wait():
    """The host competes with the workers, and another thread's break_wait ends it.

    The callback's follow-up SQE is published when the last awake thread
    sleeps. wait_calls moves. That publish is the sleep, not a separate park.
    """

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        delivered: list[uring_api.Completion] = []

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data == 1:
                assert ring.prepare_send(right.fileno(), b"pong", 0, 2) is not None
                return
            delivered.append(completion)

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            worker_errors: list[BaseException] = []

            def run_worker() -> None:
                try:
                    ring.serve_completions()
                except BaseException as exc:
                    worker_errors.append(exc)

            worker = threading.Thread(target=run_worker)
            worker.start()
            wait_until_running(ring)
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, 1)
            ring.submit()

            def send_then_wake() -> None:
                deadline = time.monotonic() + 1.0
                while not ring.driver_waiting and time.monotonic() < deadline:
                    time.sleep(0.001)
                assert right.send(b"ping") == 4
                while not delivered and time.monotonic() < deadline:
                    time.sleep(0.001)
                break_wait_from_other_thread(ring)

            sender = threading.Thread(target=send_then_wake)
            sender.start()
            try:
                ring.wait(2.0)
            finally:
                sender.join(1.0)
                ring.stop_serving()
                worker.join(1.0)
            assert sender.is_alive() is False
            assert worker.is_alive() is False
            assert worker_errors == []
            assert len(delivered) == 1
            assert delivered[0].user_data == 2
            assert bytes(buf) == b"ping"
            stats = ring.stats()
            assert stats["wait_calls"] == 1
            assert stats["cqe"] >= 1
            published = stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]
            assert published == stats["sqe"]
            assert stats["reap_cqes"] >= 1
    finally:
        left.close()
        right.close()


def test_wait_timeout_while_workers_run():
    """A joined wait keeps the caller's deadline across 100ms slices."""

    require_uring()

    with uring_api.Ring(flags=0) as ring:
        ring.callback = lambda _completion: None
        worker_errors: list[BaseException] = []

        def run_worker() -> None:
            try:
                ring.serve_completions()
            except BaseException as exc:
                worker_errors.append(exc)

        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        try:
            started = time.monotonic()
            ring.wait(0.3)
            elapsed = time.monotonic() - started
            assert 0.2 < elapsed < 1.0
            assert ring.stats()["wait_calls"] == 1
            assert worker.is_alive() is True
        finally:
            ring.stop_serving()
            worker.join(1.0)
        assert worker.is_alive() is False
        assert worker_errors == []


def test_wait_sigint_while_workers_run():
    """SIGINT during a joined wait raises inside one signal slice."""

    require_uring()

    previous = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        with uring_api.Ring(flags=0) as ring:
            ring.callback = lambda _completion: None
            worker_errors: list[BaseException] = []

            def run_worker() -> None:
                try:
                    ring.serve_completions()
                except BaseException as exc:
                    worker_errors.append(exc)

            worker = threading.Thread(target=run_worker)
            worker.start()
            wait_until_running(ring)
            done = threading.Event()

            def interrupt() -> None:
                time.sleep(0.05)
                os.kill(os.getpid(), signal.SIGINT)
                if not done.wait(2.0):
                    break_wait_from_other_thread(ring)

            thread = threading.Thread(target=interrupt, daemon=True)
            thread.start()
            started = time.monotonic()
            try:
                with pytest.raises(KeyboardInterrupt):
                    ring.wait(5.0)
                elapsed = time.monotonic() - started
            finally:
                done.set()
                thread.join(1.0)
                ring.stop_serving()
                worker.join(1.0)
            assert elapsed < 1.0
            assert ring.driver_waiting is False
            assert worker.is_alive() is False
            assert worker_errors == []
    finally:
        signal.signal(signal.SIGINT, previous)


def test_wait_without_workers_is_the_sole_reaper():
    """No service thread: wait publishes, reaps, and runs the callback."""

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        delivered: list[uring_api.Completion] = []

        def callback(completion: uring_api.Completion) -> None:
            delivered.append(completion)
            ring.break_wait()

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            buf = bytearray(4)
            pending = ring.prepare_recv(left.fileno(), buf, 0, 1)
            assert right.send(b"ping") == 4
            ring.wait(1.0)
            assert delivered == [pending]
            assert bytes(buf) == b"ping"
            stats = ring.stats()
            assert stats["wait_calls"] == 1
            assert stats["reap_events"] >= 1
            assert stats["reap_cqes"] >= 1
            published = stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]
            assert published == stats["sqe"]
            assert ring.running is False
    finally:
        left.close()
        right.close()


def test_stop_serving_does_not_end_a_sole_wait():
    """stop_serving asks workers to quit. A sole wait leaves on break_wait."""

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        delivered: list[uring_api.Completion] = []

        def callback(completion: uring_api.Completion) -> None:
            delivered.append(completion)
            ring.stop_serving()

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, 1)
            assert right.send(b"ping") == 4
            started = time.monotonic()
            ring.wait(0.25)
            assert time.monotonic() - started >= 0.2
            assert delivered
            assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_serve_completions_joins_an_active_wait():
    """Another thread may serve during wait(). stop_serving does not end it."""

    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        delivered = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            delivered.set()

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            holder: list[object] = []
            parked = threading.Thread(target=lambda: holder.append(ring.wait(5.0)))
            parked.start()
            _wait_driver(ring)
            assert ring.running is True

            errors: list[BaseException] = []

            def run_worker() -> None:
                try:
                    ring.serve_completions()
                except BaseException as exc:
                    errors.append(exc)

            worker = threading.Thread(target=run_worker)
            worker.start()
            assert parked.is_alive()
            deadline = time.monotonic() + 1.0
            while ring.server_count < 1 and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.server_count >= 1

            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, 1)
            ring.submit()
            assert right.send(b"ping") == 4
            assert delivered.wait(1.0)
            assert bytes(buf) == b"ping"

            try:
                ring.stop_serving()
                worker.join(1.0)
                assert errors == []
                assert worker.is_alive() is False
                assert parked.is_alive() is True
            finally:
                if parked.is_alive():
                    break_wait_from_other_thread(ring)
                parked.join(1.0)
            assert parked.is_alive() is False
            assert holder == [None]
            assert ring.running is False
    finally:
        left.close()
        right.close()


def test_serve_completions_on_the_waiting_thread_is_rejected():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        errors: list[BaseException] = []

        def callback(completion: uring_api.Completion) -> None:
            try:
                ring.serve_completions()
            except BaseException as exc:
                errors.append(exc)
            ring.break_wait()

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, 1)
            assert right.send(b"ping") == 4
            assert ring.wait(1.0) is None

        assert len(errors) == 1
        assert isinstance(errors[0], RuntimeError)
        assert "cannot re-enter the ring from a callback" in str(errors[0])
        assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_wait_from_a_serve_callback_is_rejected():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        errors: list[BaseException] = []

        def callback(completion: uring_api.Completion) -> None:
            try:
                ring.wait(0)
            except BaseException as exc:
                errors.append(exc)

        with uring_api.Ring(flags=0) as ring:
            ring.callback = callback
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            wait_until_running(ring)
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, 1)
            ring.submit()
            assert right.send(b"ping") == 4
            deadline = time.monotonic() + 1.0
            while not errors and time.monotonic() < deadline:
                time.sleep(0.001)
            ring.stop_serving()
            worker.join(1.0)
            assert worker.is_alive() is False

        assert len(errors) == 1
        assert isinstance(errors[0], RuntimeError)
        assert "cannot re-enter the ring from a callback" in str(errors[0])
        assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_ring_break_wait_wakes_wait_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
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


def test_owner_break_wait_does_not_wake_another_threads_wait():
    """The creating thread's break_wait still ignores a waiter on another thread."""

    require_uring()

    with uring_api.Ring(flags=0) as ring:
        ring.callback = lambda _completion: None
        elapsed: list[float] = []

        def run() -> None:
            started = time.monotonic()
            ring.wait(0.3)
            elapsed.append(time.monotonic() - started)

        thread = threading.Thread(target=run)
        thread.start()
        _wait_driver(ring)
        ring.break_wait()
        thread.join(1.0)
        assert thread.is_alive() is False
        assert elapsed
        assert elapsed[0] >= 0.2


def test_owner_break_wait_does_not_latch_by_default():
    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
        assert ring.skip_owner_break_wait is True
        with pytest.raises(AttributeError):
            ring.skip_owner_break_wait = False
        ring.break_wait()
        started = time.monotonic()
        ring.wait(0.25)
        assert time.monotonic() - started >= 0.2


def test_owner_break_wait_latches_when_skip_disabled():
    require_uring()

    with uring_api.Ring(skip_owner_break_wait=False) as ring:
        ring.callback = lambda _completion: None
        assert ring.skip_owner_break_wait is False
        with pytest.raises(AttributeError):
            ring.skip_owner_break_wait = True
        ring.break_wait()
        started = time.monotonic()
        ring.wait(0.5)
        assert time.monotonic() - started < 0.2
        started = time.monotonic()
        ring.wait(0.25)
        assert time.monotonic() - started >= 0.2


def test_owner_break_wait_sticks_for_a_later_waiter_when_skip_disabled():
    """A break_wait that arrives before the other thread parks must still wake it."""

    require_uring()

    with uring_api.Ring(flags=0, skip_owner_break_wait=False) as ring:
        ring.callback = lambda _completion: None
        ring.break_wait()
        elapsed: list[float] = []

        def run() -> None:
            started = time.monotonic()
            ring.wait(0.3)
            elapsed.append(time.monotonic() - started)

        thread = threading.Thread(target=run)
        thread.start()
        thread.join(1.0)
        assert thread.is_alive() is False
        assert elapsed
        assert elapsed[0] < 0.2


def test_ring_break_wait_latches_wait_before_park_when_available():
    """break_wait opens wait immediately (not only after a NOP CQE)."""

    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
        break_wait_from_other_thread(ring)
        # the leave flag is set without reaping the internal NOP from the CQ.
        # the first call consumes it. the second takes its timeout.
        started = time.monotonic()
        ring.wait(0.5)
        assert time.monotonic() - started < 0.2
        started = time.monotonic()
        ring.wait(0.25)
        assert time.monotonic() - started >= 0.2


def test_ring_break_wait_opens_idle_while_serving_when_available():
    """While serve workers own the CQ, break_wait still opens a joined wait()."""

    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        wait_until_running(ring)
        try:
            break_wait_from_other_thread(ring)
            started = time.monotonic()
            ring.wait(1.0)
            assert time.monotonic() - started < 0.3
        finally:
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()


def test_ring_wait_with_callback_skips_empty_batch_when_available():
    require_uring()

    calls: list[object] = []

    def callback(completion):
        calls.append(completion)

    with uring_api.Ring() as ring:
        ring.callback = callback
        result = ring.wait(0.0)

    assert result is None
    assert calls == []


def test_ring_rejects_concurrent_wait_when_available():
    require_uring()

    with uring_api.Ring() as ring:
        results: list[object] = []
        errors: list[BaseException] = []

        def wait_in_thread():
            try:
                results.append(wait_batch(ring, 10.0))
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        thread = threading.Thread(target=wait_in_thread)
        thread.start()
        # started before wait() enters is too early: a free-threaded
        # caller can finish a spin of wait(0) before wait_in_loop is set.
        wait_until_running(ring)
        with pytest.raises(RuntimeError, match="another wait is already active"):
            wait_one(ring, 0)

        break_wait_from_other_thread(ring)
        thread.join(1.0)
        if thread.is_alive():
            break_wait_from_other_thread(ring)
            thread.join(1.0)

    assert thread.is_alive() is False
    assert errors == []
    assert results == [[]]


def test_ring_close_and_reinit_refuse_while_inside():
    """The idle check shares the ring mutex that unmaps."""

    require_uring()

    with uring_api.Ring(flags=0) as ring:
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        wait_until_running(ring)
        with pytest.raises(RuntimeError, match="completion service is active"):
            ring.close()
        with pytest.raises(RuntimeError, match="completion service is active"):
            ring.__init__(8, 0)
        assert ring.running
        ring.stop_serving()
        thread.join(1.0)
        assert not thread.is_alive()

    with uring_api.Ring(flags=0) as ring:
        thread = threading.Thread(target=lambda: ring.wait(10.0))
        thread.start()
        wait_until_running(ring)
        with pytest.raises(RuntimeError, match="cannot close while a wait is active"):
            ring.close()
        with pytest.raises(RuntimeError, match="cannot reinitialise while a wait is active"):
            ring.__init__(8, 0)
        assert ring.running
        break_wait_from_other_thread(ring)
        thread.join(1.0)
        assert not thread.is_alive()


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

        # same burst assumption as the batch wait above: both recvs must
        # stay unpublished until the bytes are queued.
        with uring_api.Ring(always_submit=False) as ring:
            ring.callback = callback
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

        with uring_api.Ring() as ring:
            ring.callback = callback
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

        with uring_api.Ring() as ring:
            ring.callback = lambda completion: (completions.append(completion), delivered.set())
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)

            # wait() joins the worker's reap loop. a peek returns without
            # taking a completion that is not ready yet.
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


def test_ring_wait_joins_service_until_break_wait():
    """One worker plus wait() share the copy queue.

    The first callback blocks. The second still runs and calls break_wait
    from that non-owner thread. wait() returns None. The worker stays up.
    """
    require_uring()

    reader, writer = socket.socketpair()
    release = threading.Event()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[uring_api.Completion] = []
        state_lock = threading.Lock()
        block_next = True
        entered = threading.Event()
        second = threading.Event()
        wait_done = threading.Event()
        wait_result: list[object] = []

        with uring_api.Ring(flags=0) as ring:

            def callback(completion: uring_api.Completion) -> None:
                nonlocal block_next
                with state_lock:
                    seen.append(completion)
                    block = block_next
                    block_next = False
                if block:
                    entered.set()
                    release.wait(2.0)
                    return
                ring.break_wait()
                second.set()

            ring.callback = callback
            worker = threading.Thread(target=ring.serve_completions)
            worker.start()
            wait_until_running(ring)

            def do_wait() -> None:
                wait_result.append(ring.wait(5.0))
                wait_done.set()

            before = ring.stats()["wait_calls"]
            waiter = threading.Thread(target=do_wait)
            waiter.start()
            deadline = time.monotonic() + 1.0
            while ring.stats()["wait_calls"] == before and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.stats()["wait_calls"] == before + 1

            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 1)
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 2)
            ring.submit()
            writer.send(b"ab")

            assert entered.wait(1.0)
            assert second.wait(1.0)
            with state_lock:
                assert len(seen) >= 2

            release.set()
            assert wait_done.wait(1.0)
            assert wait_result == [None]
            assert ring.running

            ring.stop_serving()
            worker.join(1.0)
            waiter.join(1.0)
            assert not worker.is_alive()
            assert not waiter.is_alive()
            assert not ring.running
    finally:
        release.set()
        reader.close()
        writer.close()


def test_ring_rejects_second_wait_while_one_has_joined():
    require_uring()

    with uring_api.Ring(flags=0) as ring:
        ring.callback = lambda completion: None
        worker = threading.Thread(target=ring.serve_completions)
        worker.start()
        wait_until_running(ring)

        def do_wait() -> None:
            ring.wait(5.0)

        before = ring.stats()["wait_calls"]
        waiter = threading.Thread(target=do_wait)
        waiter.start()
        deadline = time.monotonic() + 1.0
        while ring.stats()["wait_calls"] == before and time.monotonic() < deadline:
            time.sleep(0.001)
        assert ring.stats()["wait_calls"] == before + 1

        with pytest.raises(RuntimeError, match="another wait is already active"):
            ring.wait(0)

        breaker = threading.Thread(target=ring.break_wait)
        breaker.start()
        breaker.join(1.0)
        waiter.join(1.0)
        ring.stop_serving()
        worker.join(1.0)
        assert not waiter.is_alive()
        assert not worker.is_alive()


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

        with uring_api.Ring() as ring:
            ring.callback = callback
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
    other runs the callback. The host is parked in ``wait`` and does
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

        ring = _ring(ring_flags)
        ring.callback = callback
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
    publishes at end of turn. The host is parked in ``wait``.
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

        ring = _ring(ring_flags)
        ring.callback = callback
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


def test_callback_nowait_close_publishes_when_the_last_worker_sleeps():
    """A plain ring publishes a nowait-only close when the last worker goes idle.

    The callback blocks until the other worker holds the reaper and the host
    is parked in ``wait``. The close does not move the waitable count.
    The last-awake publish submits it anyway, and that enter does not open the
    host park. ``flags=0`` keeps this ring off the SQPOLL default.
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

        ring = uring_api.Ring(flags=0)
        ring.callback = callback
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
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            stats = ring.stats()
            published = stats["submit_main_sqes"] + stats["submit_worker_sqes"]
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                assert published == queued + 1
                closed = True
                break
            time.sleep(0.01)
        assert closed
        assert parked.is_alive() is True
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
    """A service thread publishes a nowait close when the callback returns.

    The fd closes without another ``submit()``. Under SQPOLL that publish
    is the callback return, not the host park. The copied SQE is counted
    on the worker.
    """

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    threads: list[threading.Thread] = []
    ring: uring_api.Ring | None = None
    release_callback = threading.Event()
    parked: threading.Thread | None = None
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

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SQPOLL, always_submit=False)
        ring.callback = callback
        threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
        for thread in threads:
            thread.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        assert ring.submit() == 1
        assert right.send(b"ping") == 4
        assert callback_entered.wait(1.0)
        parked_result: list[object] = []
        parked = threading.Thread(target=lambda: parked_result.append(ring.wait(2.0)))
        parked.start()
        _wait_driver(ring)
        before = ring.stats()
        queued = before["submit_main_sqes"] + before["submit_worker_sqes"]
        release_callback.set()
        assert prepared.wait(1.0)
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            stats = ring.stats()
            published = stats["submit_main_sqes"] + stats["submit_worker_sqes"]
            try:
                os.fstat(spare_fd)
            except OSError as exc:
                assert exc.errno == errno.EBADF
                assert published == queued + 1
                closed = True
                break
            time.sleep(0.01)
        assert closed
        assert parked.is_alive() is True
        break_wait_from_other_thread(ring)
        parked.join(2.0)
        assert parked_result == [None]
    finally:
        release_callback.set()
        if ring is not None and parked is not None and parked.is_alive():
            break_wait_from_other_thread(ring)
            parked.join(2.0)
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


def test_sqpoll_callback_publishes_while_the_host_is_awake():
    """SQPOLL publishes the callback's SQE while the host stays awake.

    The first blocking wait drops the floor to 0. After it returns, a
    plain ring would leave the close queued until the host sleeps again.
    The kernel thread issues it from the callback return.
    """

    require_setup_flags(uring_api.IORING_SETUP_SQPOLL)

    left, right = socket.socketpair()
    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    spare_fd = spare.detach()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()

        def callback(completion: uring_api.Completion) -> None:
            if completion.user_data != 1:
                return
            assert ring is not None
            assert ring.prepare_close_nowait(spare_fd) is None
            prepared.set()

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SQPOLL, always_submit=False)
        ring.callback = callback
        worker = threading.Thread(target=ring.serve_completions)
        worker.start()
        wait_until_running(ring)
        ring.wait(0.05)
        assert ring.driver_blocks is True
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0)
        deadline = time.monotonic() + 1.0
        closed = False
        while time.monotonic() < deadline:
            if _unpublished(ring) == 0:
                try:
                    os.fstat(spare_fd)
                except OSError as exc:
                    assert exc.errno == errno.EBADF
                    closed = True
                    break
            time.sleep(0.01)
        assert closed
        assert _unpublished(ring) == 0
    finally:
        if ring is not None:
            ring.stop_serving()
        if worker is not None:
            worker.join(2.0)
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

        with uring_api.Ring() as ring:
            ring.callback = callback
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

        with uring_api.Ring() as ring:
            ring.callback = callback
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

    ring = uring_api.Ring()
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.callback = fail_callback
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

    ring = uring_api.Ring()
    threads: list[threading.Thread] = []
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.callback = fail_once_callback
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

    ring = uring_api.Ring()
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.callback = callback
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

    ring = uring_api.Ring()
    thread: threading.Thread | None = None
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        ring.callback = fail_callback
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

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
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

    with uring_api.Ring() as ring:
        assert ring.callback is None
        ring.callback = callback
        assert ring.callback is callback
        ring.callback = None
        assert ring.callback is None

        with pytest.raises(TypeError, match="callback must be callable or None"):
            ring.callback = object()
        with pytest.raises(TypeError, match="cannot delete callback"):
            del ring.callback

def test_ring_serve_completions_starts_without_ring_callback():
    require_uring()

    with uring_api.Ring() as ring:
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        try:
            wait_until_running(ring)
        finally:
            ring.stop_serving()
            thread.join(1.0)
            assert not thread.is_alive()


def test_ring_wait_without_ring_callback_peeks():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.wait(0) is None

def test_ring_reset_serving_clears_stop_flag_when_available():
    """The stop flag stays set until reset_serving(), including after a serve sees it."""
    require_uring()

    with uring_api.Ring() as ring:
        calls = 0

        def callback(completion):
            nonlocal calls
            calls += 1

        ring.callback = callback
        ring.stop_serving()
        ring.serve_completions()
        assert calls == 0
        ring.serve_completions()
        assert calls == 0
        ring.reset_serving()
        thread = threading.Thread(target=ring.serve_completions)
        thread.start()
        wait_until_running(ring)
        with pytest.raises(RuntimeError, match="completion service is active"):
            ring.reset_serving()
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


def test_single_issuer_non_owner_wait_publish_is_eexist():
    """A non-owner sole reaper publishes on sleep. SINGLE_ISSUER rejects that enter.

    The prepared SQE stays unpublished.
    """

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        errors: list[BaseException] = []

        def run() -> None:
            assert ring is not None
            try:
                ring.wait(1.0)
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER)
        ring.callback = lambda _completion: None
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        waiter = threading.Thread(target=run)
        waiter.start()
        waiter.join(2.0)
        assert waiter.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        assert _unpublished(ring) >= 1
    finally:
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_single_issuer_full_queue_prepare_stops_the_reaper_when_available():
    """A full SQ makes the sole reaper enter. The kernel returns EEXIST.

    Nowait closes fill free slots. The following recv has no slot, so
    the callback enters from the non-owner thread.
    """

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    spare_fds: list[int] = []
    ring: uring_api.Ring | None = None
    parked: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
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

        def run() -> None:
            assert ring is not None
            try:
                ring.wait(2.0)
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(entries=4, flags=uring_api.IORING_SETUP_SINGLE_ISSUER)
        ring.callback = callback
        parked = threading.Thread(target=run)
        parked.start()
        _wait_driver(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        parked.join(2.0)
        assert parked.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
    finally:
        if ring is not None and parked is not None and parked.is_alive():
            break_wait_from_other_thread(ring)
            parked.join(1.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()
        for fd in spare_fds:
            try:
                os.close(fd)
            except OSError:
                pass


def test_single_issuer_worker_publishes_until_the_host_blocks():
    """Before a blocking wait, the last worker publishes.

    ``SINGLE_ISSUER`` rejects that enter. A zero timeout does not drop the
    floor. It does publish. After one blocking ``wait`` the floor
    stays at 0, so a later worker leaves the tail while the host is awake.
    """

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = socket.socketpair()
    ring: uring_api.Ring | None = None
    worker: threading.Thread | None = None
    try:
        left.setblocking(False)
        right.setblocking(False)
        prepared = threading.Event()
        errors: list[BaseException] = []

        def callback(_completion: uring_api.Completion) -> None:
            if prepared.is_set():
                return
            assert ring is not None
            ring.prepare_recv(left.fileno(), bytearray(4), 0, "follow")
            prepared.set()

        def run_worker() -> None:
            assert ring is not None
            try:
                ring.serve_completions()
            except BaseException as exc:
                errors.append(exc)

        ring = uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER)
        ring.callback = callback
        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        ring.wait(0)
        assert ring.driver_blocks is False
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()
        assert right.send(b"ping") == 4
        assert prepared.wait(1.0)
        worker.join(2.0)
        assert worker.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        held = _unpublished(ring)
        assert held >= 1
        ring.wait(0)
        assert ring.driver_blocks is False
        assert _unpublished(ring) == 0

        ring.wait(0.05)
        assert ring.driver_blocks is True
        assert _unpublished(ring) == 0

        errors.clear()
        prepared.clear()
        worker = threading.Thread(target=run_worker)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 3)
        ring.submit()
        assert right.send(b"pong") == 4
        assert prepared.wait(1.0)
        time.sleep(0.05)
        assert worker.is_alive() is True
        assert errors == []
        queued = _unpublished(ring)
        assert queued >= 1
        ring.wait(0)
        assert _unpublished(ring) == 0
        ring.stop_serving()
        worker.join(2.0)
        assert worker.is_alive() is False
        assert errors == []
    finally:
        if ring is not None and worker is not None and worker.is_alive():
            ring.stop_serving()
            worker.join(2.0)
        if ring is not None:
            ring.close()
        left.close()
        right.close()


def test_plain_ring_worker_does_not_wake_a_parked_host_when_available():
    """Publishing the callback SQE does not return from a joined wait.

    The host competes with the worker. Either thread may submit. break_wait
    is what ends the wait.
    """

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

        ring = uring_api.Ring(flags=0)
        ring.callback = callback
        worker = threading.Thread(target=ring.serve_completions)
        worker.start()
        wait_until_running(ring)
        ring.prepare_recv(left.fileno(), bytearray(4), 0, 1)
        ring.submit()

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

