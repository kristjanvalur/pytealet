"""Cumulative Ring.stats() counters. No reset; tests subtract snapshots."""

from __future__ import annotations

import socket
import threading
import time

import pytest
from conftest import require_uring
from helpers import break_wait_from_other_thread, wait_batch, wait_until_running

import uring_api

_STAT_KEYS = (
    "sqe",
    "cqe",
    "sq_full",
    "next_leg",
    "submit_main_events",
    "submit_main_sqes",
    "submit_worker_events",
    "submit_worker_sqes",
    "submit_sq_full_events",
    "submit_sq_full_sqes",
    "wait_calls",
    "wait_front_events",
    "wait_front_cqes",
    "wait_back_events",
    "wait_back_cqes",
    "cq_overflow",
)


def _stats(ring: uring_api.Ring) -> dict[str, int]:
    stats = ring.stats()
    assert set(stats) == set(_STAT_KEYS)
    for key in _STAT_KEYS:
        assert isinstance(stats[key], int)
        assert stats[key] >= 0
    return stats


def _zero() -> dict[str, int]:
    return {key: 0 for key in _STAT_KEYS}


def _assert_harvest(stats: dict[str, int]) -> None:
    """cqe is the two harvest totals; each event took at least one CQE."""
    assert stats["cqe"] == stats["wait_front_cqes"] + stats["wait_back_cqes"]
    assert stats["wait_calls"] >= stats["wait_front_events"]
    if stats["wait_front_events"]:
        assert stats["wait_front_cqes"] >= stats["wait_front_events"]
    if stats["wait_back_events"]:
        assert stats["wait_back_cqes"] >= stats["wait_back_events"]


def test_stats_poll_does_not_submit():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            ring.prepare_recv(reader.fileno(), bytearray(4), 0, object())
            assert ring.poll(0) is False
            parked = _stats(ring)
            assert parked["sqe"] == 1
            assert parked["submit_main_events"] == 0
            assert parked["submit_worker_events"] == 0
            assert parked["submit_sq_full_events"] == 0
            assert ring.submit() == 1
            assert _stats(ring)["submit_main_events"] == 1
    finally:
        reader.close()
        writer.close()


def test_stats_start_at_zero_and_empty_submit_is_not_an_event():
    require_uring()

    with uring_api.Ring() as ring:
        assert _stats(ring) == _zero()
        assert ring.submit() == 0
        assert wait_batch(ring, 0) == []
        assert wait_batch(ring, 0) == []
        empty = _stats(ring)
        assert empty["wait_calls"] == 2
        assert empty["wait_front_events"] == 0
        assert empty["cqe"] == 0
    # closed: kernel overflow mapping is gone, so the gauge reads 0.
    assert ring.stats()["cq_overflow"] == 0


def test_stats_submit_is_front_and_wait_of_empty_sq_is_not_waiter():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(4)
            ring.prepare_recv(reader.fileno(), buf, 0, object())
            prepared = _stats(ring)
            assert prepared["sqe"] == 1
            assert prepared["submit_main_events"] == 0
            assert prepared["submit_worker_events"] == 0
            assert ring.submit() == 1
            submitted = _stats(ring)
            assert submitted["submit_main_events"] == 1
            assert submitted["submit_main_sqes"] == 1
            assert submitted["submit_worker_events"] == 0
            writer.send(b"abcd")
            got = wait_batch(ring, 1.0)
            assert got and got[0].res == 4
            done = _stats(ring)
            assert done["cqe"] == 1
            assert done["sqe"] == 1
            assert done["submit_worker_events"] == 0
            assert done["sq_full"] == 0
            assert done["next_leg"] == 0
            assert done["wait_calls"] == 1
            assert done["wait_front_events"] == 1
            assert done["wait_front_cqes"] == 1
            assert done["wait_back_events"] == 0
            _assert_harvest(done)
    finally:
        reader.close()
        writer.close()


def test_stats_inline_wait_flush_is_waiter():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(2)
            ring.prepare_recv(reader.fileno(), buf, 0, object())
            writer.send(b"ok")
            got = wait_batch(ring, 1.0)
            assert got and bytes(buf) == b"ok"
            stats = _stats(ring)
            assert stats["sqe"] == 1
            assert stats["cqe"] == 1
            assert stats["submit_main_events"] == 1
            assert stats["submit_main_sqes"] == 1
            assert stats["submit_worker_events"] == 0
            assert stats["submit_sq_full_events"] == 0
            assert stats["wait_calls"] == 1
            assert stats["wait_front_events"] == 1
            assert stats["wait_front_cqes"] == 1
            assert stats["wait_back_events"] == 0
            _assert_harvest(stats)
    finally:
        reader.close()
        writer.close()


def test_stats_sq_full_counts_one_failed_peek():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0, auto_submit=False, make_room=False) as ring:
            for _ in range(ring.sq_entries):
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            filled = _stats(ring)
            assert filled["sqe"] == ring.sq_entries
            assert filled["sq_full"] == 0
            assert filled["submit_main_events"] == 0
            with pytest.raises(uring_api.SubmissionQueueFull):
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            blocked = _stats(ring)
            assert blocked["sqe"] == ring.sq_entries
            assert blocked["sq_full"] == 1
            assert ring.submit() == ring.sq_entries
            flushed = _stats(ring)
            assert flushed["sq_full"] == 1
            assert flushed["submit_main_events"] == 1
            assert flushed["submit_main_sqes"] == ring.sq_entries
            assert flushed["submit_worker_events"] == 0
    finally:
        reader.close()
        writer.close()


def test_stats_prepare_flush_of_a_full_sq_is_front():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2) as ring:
            for _ in range(ring.sq_entries):
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            flushed = _stats(ring)
            assert flushed["sq_full"] == 1
            assert flushed["sqe"] == ring.sq_entries + 1
            assert flushed["submit_sq_full_events"] == 1
            assert flushed["submit_sq_full_sqes"] == ring.sq_entries
            assert flushed["submit_main_events"] == 0
            assert ring.submit() == 1
            submitted = _stats(ring)
            assert submitted["submit_sq_full_events"] == 1
            assert submitted["submit_main_events"] == 1
            assert submitted["submit_main_sqes"] == 1
            assert submitted["submit_worker_events"] == 0
    finally:
        reader.close()
        writer.close()


def test_stats_inline_send_all_next_leg_is_not_a_next_submit():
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
            deadline = time.monotonic() + 2.0
            while pending.result is None and time.monotonic() < deadline:
                # peek, so this thread can drain between silent send legs.
                # a timed wait would hold the deadline and not return.
                wait_batch(ring, 0)
                try:
                    reader.recv(65536)
                except BlockingIOError:
                    pass
            assert pending.res == len(payload)
            stats = _stats(ring)
            # inline wait() does not hold the service waiter. the burst
            # flush submits a continuation this thread filled.
            assert stats["sqe"] == 1 + stats["next_leg"]
            assert stats["cqe"] == stats["sqe"]
            published = (
                stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]
            )
            assert published == stats["sqe"]
            assert stats["wait_back_events"] == 0
            assert stats["wait_front_events"] >= 1
            _assert_harvest(stats)
    finally:
        reader.close()
        writer.close()


def test_stats_parked_waiter_submits_send_all_next_leg():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        finished = threading.Event()

        def on_complete(completion: object) -> None:
            if completion is pending:
                finished.set()
                ring.break_wait()
                ring.stop_serving()

        with uring_api.Ring() as ring:
            ring.callback = on_complete
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)
            # the host joins the reap loop. either thread publishes a next
            # leg when its sleep would leave nobody awake.
            ring.note_driver_waiting(True)
            try:
                pending = ring.prepare_send_all(writer.fileno(), payload)
                assert ring.submit() >= 1

                def drain() -> None:
                    while not finished.is_set():
                        try:
                            reader.recv(65536)
                        except BlockingIOError:
                            time.sleep(0.001)

                drainer = threading.Thread(target=drain)
                drainer.start()
                assert ring.wait_idle(2.0) is True
                drainer.join(1.0)
            finally:
                ring.note_driver_waiting(False)
            thread.join(1.0)
            assert not thread.is_alive()
            assert finished.is_set()
            assert pending.res == len(payload)
            stats = _stats(ring)
            if stats["next_leg"] == 0:
                pytest.skip("kernel accepted the payload in one send")
            published = (
                stats["submit_main_sqes"] + stats["submit_worker_sqes"] + stats["submit_sq_full_sqes"]
            )
            assert published == stats["sqe"]
            assert stats["wait_calls"] == 1
            # one joined call stays in the loop, so it can reap more than once.
            assert stats["wait_front_events"] + stats["wait_back_events"] >= 1
            assert stats["cqe"] == stats["wait_front_cqes"] + stats["wait_back_cqes"]
            if stats["wait_front_events"]:
                assert stats["wait_front_cqes"] >= stats["wait_front_events"]
            if stats["wait_back_events"]:
                assert stats["wait_back_cqes"] >= stats["wait_back_events"]
    finally:
        reader.close()
        writer.close()


def test_stats_next_leg_flushes_when_the_sq_is_full():
    require_uring()

    reader, writer = socket.socketpair()
    idle_r, idle_w = socket.socketpair()
    try:
        for sock in (reader, writer, idle_r, idle_w):
            sock.setblocking(False)
        writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        delivered: list[object] = []

        def on_complete(completion: object) -> None:
            delivered.append(completion)

        with uring_api.Ring(entries=2, flags=0, auto_submit=False, make_room=False) as ring:
            ring.callback = on_complete
            pending = ring.prepare_send_all(writer.fileno(), payload)
            assert ring.submit() >= 1
            for _ in range(ring.sq_entries):
                ring.prepare_recv(idle_r.fileno(), bytearray(1))
            # park before the worker reaps, so this sleep publishes the
            # full SQ. the next leg then fits.
            parked_result: list[bool] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait_idle(3.0)))
            parked.start()
            park_deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < park_deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            wait_until_running(ring)
            try:
                deadline = time.monotonic() + 2.0
                while pending not in delivered and time.monotonic() < deadline:
                    try:
                        reader.recv(65536)
                    except BlockingIOError:
                        pass
                    time.sleep(0.01)
                assert pending in delivered
                assert pending.res == len(payload)
                stats = _stats(ring)
                if stats["next_leg"] == 0:
                    pytest.skip("kernel accepted the payload in one send")
                # the host park, or the worker once that park holds the
                # driving slot, publishes the filler recvs. the next leg
                # then fits. that enter is not the full-SQ make-room flush.
                assert stats["submit_worker_sqes"] >= 1
                assert stats["wait_calls"] == 0
                assert stats["wait_front_events"] == 0
                _assert_harvest(stats)
            finally:
                break_wait_from_other_thread(ring)
                parked.join(1.0)
                try:
                    ring.submit()
                except Exception:
                    pass
                ring.stop_serving()
                thread.join(1.0)
                assert thread.is_alive() is False
    finally:
        reader.close()
        writer.close()
        idle_r.close()
        idle_w.close()
