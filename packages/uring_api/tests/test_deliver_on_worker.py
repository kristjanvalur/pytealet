"""Workers package completions; wait() on another thread delivers them."""

import socket
import threading
import time

import pytest

import uring_api

from conftest import require_uring
from helpers import break_wait_from_other_thread, wait_until_running


def _serve(ring: uring_api.Ring, count: int = 1) -> list[threading.Thread]:
    threads = [threading.Thread(target=ring.serve_completions) for _ in range(count)]
    for thread in threads:
        thread.start()
    wait_until_running(ring)
    return threads


def _stop(ring: uring_api.Ring, threads: list[threading.Thread]) -> None:
    ring.stop_serving()
    for thread in threads:
        thread.join(1.0)
        assert not thread.is_alive()


def test_deliver_on_worker_is_fixed_at_construction():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.deliver_on_worker is True
        with pytest.raises(AttributeError):
            ring.deliver_on_worker = False
        with pytest.raises(AttributeError):
            del ring.deliver_on_worker

    with uring_api.Ring(deliver_on_worker=False) as ring:
        assert ring.deliver_on_worker is False
        with pytest.raises(AttributeError):
            ring.deliver_on_worker = True


def test_inline_wait_still_delivers_on_the_caller_when_flag_is_false():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[int] = []

        def callback(_completion: uring_api.Completion) -> None:
            seen.append(threading.get_ident())
            ring.break_wait()

        with uring_api.Ring(deliver_on_worker=False, callback=callback) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 7)
            writer.send(b"z")
            assert ring.wait(1.0) is None
        assert seen == [threading.get_ident()]
    finally:
        reader.close()
        writer.close()


def test_worker_packages_and_wait_invokes_the_callback_on_the_waiter():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        waiter = threading.get_ident()
        seen: list[tuple[int, object, int]] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append((threading.get_ident(), completion.user_data, completion.res))
            ring.break_wait()

        with uring_api.Ring(flags=0, deliver_on_worker=False, callback=callback, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring)
                ring.prepare_recv(reader.fileno(), bytearray(3), 0, 11)
                ring.submit()
                writer.send(b"abc")
                assert ring.wait(1.0) is None
                stats = ring.stats()
                assert stats["wait_calls"] == 0
                # same sample window as a packaged wait with no callback:
                # wait_back_cqes lands after the wake.
                assert stats["cqe"] >= 1
                assert stats["wait_front_cqes"] == 0
                assert 0 <= stats["cqe"] - stats["wait_back_cqes"] <= 1
            finally:
                if threads:
                    _stop(ring, threads)
        assert seen == [(waiter, 11, 3)]
    finally:
        reader.close()
        writer.close()


def test_two_workers_marshal_a_batch_to_one_wait():
    require_uring()

    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        got: list[uring_api.Completion] = []
        with uring_api.Ring(deliver_on_worker=False, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring, 2)
                ring.prepare_recv(left.fileno(), bytearray(1), 0, 1)
                ring.prepare_recv(left.fileno(), bytearray(1), 0, 2)
                ring.submit()
                right.send(b"xy")
                for _ in range(20):
                    if len(got) >= 2:
                        break
                    got.extend(ring.wait(0.1))
            finally:
                if threads:
                    _stop(ring, threads)
        assert {item.user_data for item in got} == {1, 2}
        assert all(item.res == 1 for item in got)
    finally:
        left.close()
        right.close()


def test_break_wait_unblocks_a_marshal_wait():
    require_uring()

    results: list[object] = []
    with uring_api.Ring(workers=True) as ring:
        threads = _serve(ring)
        try:
            host = threading.Thread(target=lambda: results.append(ring.wait(10.0)))
            host.start()
            break_wait_from_other_thread(ring)
            host.join(1.0)
            assert not host.is_alive()
        finally:
            _stop(ring, threads)
    assert results == [[]]


def test_cannot_change_deliver_on_worker_while_service_runs():
    require_uring()

    with uring_api.Ring(deliver_on_worker=False, callback=lambda _completion: None, workers=True) as ring:
        threads = _serve(ring)
        try:
            with pytest.raises(AttributeError):
                ring.deliver_on_worker = True
        finally:
            _stop(ring, threads)


def test_wait_parks_until_break_wait_when_workers_invoke_the_callback():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        delivered = threading.Event()
        seen: list[int] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append(threading.get_ident())
            assert completion.res == 1
            delivered.set()

        with uring_api.Ring(flags=0, callback=callback, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring)
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, 4)
                ring.submit()
                writer.send(b"z")
                assert delivered.wait(1.0)
                results: list[object] = []
                host = threading.Thread(target=lambda: results.append(ring.wait(2.0)))
                host.start()
                break_wait_from_other_thread(ring)
                host.join(1.0)
                assert not host.is_alive()
                assert results == [None]
                stats = ring.stats()
                assert stats["wait_calls"] == 0
                # the callback runs before the reaper stores wait_back_cqes.
                assert stats["cqe"] >= 1
                assert stats["wait_front_cqes"] == 0
                assert 0 <= stats["cqe"] - stats["wait_back_cqes"] <= 1
                assert seen == [threads[0].ident]
            finally:
                if threads:
                    _stop(ring, threads)
    finally:
        reader.close()
        writer.close()


def test_callback_error_on_the_waiter_leaves_the_worker_running():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)

        def callback(_completion: uring_api.Completion) -> None:
            raise RuntimeError("boom")

        with uring_api.Ring(deliver_on_worker=False, callback=callback, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring)
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, 1)
                ring.submit()
                writer.send(b"q")
                with pytest.raises(RuntimeError, match="boom"):
                    ring.wait(1.0)
                assert threads[0].is_alive()
            finally:
                if threads:
                    _stop(ring, threads)
    finally:
        reader.close()
        writer.close()


def test_inline_callback_does_not_end_wait():
    """A callback leaves the original deadline in force."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[int] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append(completion.res)

        with uring_api.Ring(callback=callback) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 1)
            writer.send(b"z")
            started = time.monotonic()
            assert ring.wait(0.2) is None
            elapsed = time.monotonic() - started
        assert seen == [1]
        assert elapsed >= 0.15
    finally:
        reader.close()
        writer.close()


def test_inline_owner_break_wait_finishes_the_ready_batch():
    """break_wait on the creating thread during a callback returns after that batch."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[object] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append(completion.user_data)
            ring.break_wait()

        with uring_api.Ring(callback=callback) as ring:
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 1)
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, 2)
            writer.send(b"xy")
            time.sleep(0.05)
            started = time.monotonic()
            assert ring.wait(2.0) is None
            assert time.monotonic() - started < 0.5
        assert sorted(seen) == [1, 2]
    finally:
        reader.close()
        writer.close()


def test_marshalled_callback_does_not_end_wait():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[int] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append(completion.res)

        with uring_api.Ring(flags=0, deliver_on_worker=False, callback=callback, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring)
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, 3)
                ring.submit()

                def send_later() -> None:
                    time.sleep(0.05)
                    writer.send(b"q")

                threading.Thread(target=send_later, daemon=True).start()
                started = time.monotonic()
                assert ring.wait(0.25) is None
                assert time.monotonic() - started >= 0.2
            finally:
                if threads:
                    _stop(ring, threads)
        assert seen == [1]
    finally:
        reader.close()
        writer.close()


def test_marshalled_owner_break_wait_returns_after_the_batch():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        seen: list[int] = []

        def callback(completion: uring_api.Completion) -> None:
            seen.append(completion.res)
            ring.break_wait()

        with uring_api.Ring(flags=0, deliver_on_worker=False, callback=callback, workers=True) as ring:
            threads: list[threading.Thread] = []
            try:
                threads = _serve(ring)
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, 4)
                ring.submit()
                writer.send(b"q")
                started = time.monotonic()
                assert ring.wait(2.0) is None
                assert time.monotonic() - started < 0.5
                assert ring.stats()["wait_calls"] == 0
            finally:
                if threads:
                    _stop(ring, threads)
        assert seen == [1]
    finally:
        reader.close()
        writer.close()
