import errno
import os
import socket
import threading
import time

import pytest

import uring_api
from conftest import require_uring
from helpers import break_wait_from_other_thread, require_setup_flags, wait_batch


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


def test_always_submit_batch_prepare_keeps_make_room_error():
    """A later batch item that cannot enter must not publish the filled prefix again."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = _socketpair()
    try:
        with uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True) as ring:
            items = [ring.construct_recv(left.fileno(), bytearray(1)) for _ in range(ring.sq_entries + 1)]
            errors: list[BaseException] = []

            def prepare_from_other_thread() -> None:
                try:
                    ring.prepare(items)
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert isinstance(errors[0], OSError)
            assert errors[0].errno == errno.EEXIST
            assert [item.prepared for item in items] == [True] * ring.sq_entries + [False]
    finally:
        left.close()
        right.close()


def test_always_submit_fifo_drain_keeps_make_room_error():
    """A FIFO copy that cannot enter must not publish the earlier copies again."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    # fill the socket so send_all stays on one leg until the later ops
    # are parked. a short send_all on an empty buffer can finish, and
    # the waiter can drain an empty FIFO, before those prepares run.
    # a payload that needs a second leg would make that waiter publish
    # the continuation, and a non-issuer enter fails before the FIFO copy.
    writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
    reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    filler = b"f" * 1024
    while True:
        try:
            writer.send(filler)
        except BlockingIOError:
            break
    errors: list[BaseException] = []
    waiter: threading.Thread | None = None
    ring: uring_api.Ring | None = None
    try:
        ring = uring_api.Ring(entries=2, flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True)
        ring.callback = lambda _completion: None

        def wait_from_other_thread() -> None:
            try:
                ring.wait(3.0)
            except BaseException as exc:
                errors.append(exc)

        waiter = threading.Thread(target=wait_from_other_thread)
        waiter.start()
        park_deadline = time.monotonic() + 1.0
        while not ring.driver_waiting and time.monotonic() < park_deadline:
            time.sleep(0.001)
        assert ring.driver_waiting is True
        pending = ring.prepare_send_all(writer.fileno(), b"hello")
        send = ring.prepare_send(writer.fileno(), b"x")
        shutdown = ring.prepare_shutdown(writer.fileno(), socket.SHUT_WR)
        close = ring.prepare_close(writer.fileno())
        assert send.prepared is False
        assert shutdown.prepared is False
        assert close.prepared is False
        drain_deadline = time.monotonic() + 2.0
        while waiter.is_alive() and time.monotonic() < drain_deadline:
            try:
                reader.recv(65536)
            except BlockingIOError:
                time.sleep(0.001)
        waiter.join(1.0)
        if waiter.is_alive():
            break_wait_from_other_thread(ring)
            waiter.join(1.0)
        assert waiter.is_alive() is False
        assert len(errors) == 1
        assert isinstance(errors[0], OSError)
        assert errors[0].errno == errno.EEXIST
        assert pending.res == 5
        assert send.prepared is True
        assert shutdown.prepared is True
        assert close.prepared is False
    finally:
        if waiter is not None and waiter.is_alive() and ring is not None:
            break_wait_from_other_thread(ring)
            waiter.join(1.0)
        if ring is not None:
            ring.close()
        reader.close()
        try:
            writer.close()
        except OSError:
            pass


def test_always_submit_ring_prepare_keeps_fill_when_publish_fails():
    """Ring.prepare keeps the filled SQE if the always_submit publish fails."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = _socketpair()
    try:
        right.settimeout(0.1)
        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True) as ring:
            pending = ring.construct_send(left.fileno(), bytearray(b"abcd"), 0, object())
            prepared: list[int] = []
            errors: list[BaseException] = []

            def prepare_from_other_thread() -> None:
                try:
                    prepared.append(ring.prepare(pending))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert prepared == [1]
            assert pending.prepared is True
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


def test_always_submit_batch_prepare_keeps_later_value_error():
    """A later already-prepared item still raises ValueError if the prefix publish fails."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = _socketpair()
    try:
        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True) as ring:
            already = ring.prepare_recv(left.fileno(), bytearray(1))
            fresh = ring.construct_recv(left.fileno(), bytearray(1))
            errors: list[BaseException] = []

            def prepare_from_other_thread() -> None:
                try:
                    ring.prepare([fresh, already])
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert len(errors) == 1
            assert isinstance(errors[0], ValueError)
            assert fresh.prepared is True
    finally:
        left.close()
        right.close()


def test_always_submit_prepare_send_keeps_handle_when_publish_fails():
    """A sugar prepare that filled the SQE still returns that handle if publish fails."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    left, right = _socketpair()
    try:
        right.settimeout(0.1)
        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True) as ring:
            buf = bytearray(b"abcd")
            held: list[uring_api.Completion] = []
            errors: list[BaseException] = []

            def prepare_from_other_thread() -> None:
                try:
                    held.append(ring.prepare_send(left.fileno(), buf, 0, object()))
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=prepare_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            assert len(held) == 1
            pending = held[0]
            assert pending.prepared is True
            assert ring.pending_count() == 1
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


def test_always_submit_close_nowait_stays_posted_when_publish_fails():
    """A nowait close that filled the SQE stays posted if the always_submit publish fails."""

    require_setup_flags(uring_api.IORING_SETUP_SINGLE_ISSUER)

    spare = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fd = spare.detach()
    try:
        with uring_api.Ring(flags=uring_api.IORING_SETUP_SINGLE_ISSUER, always_submit=True) as ring:
            errors: list[BaseException] = []

            def close_from_other_thread() -> None:
                try:
                    assert ring.prepare_close_nowait(fd) is None
                except BaseException as exc:
                    errors.append(exc)

            thread = threading.Thread(target=close_from_other_thread)
            thread.start()
            thread.join(1.0)
            assert thread.is_alive() is False
            assert errors == []
            os.fstat(fd)
            assert ring.submit() >= 1
            deadline = time.monotonic() + 1.0
            while True:
                try:
                    os.fstat(fd)
                except OSError as exc:
                    assert exc.errno == errno.EBADF
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("nowait close stayed unpublished")
                time.sleep(0.001)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
