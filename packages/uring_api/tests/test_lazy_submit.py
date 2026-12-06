"""Lazy submit: prepare without flush; submit()/wait() push SQEs to the kernel."""

from __future__ import annotations

import os
import socket
import threading
import time

import pytest

import uring_api
from helpers import require_uring, wait_batch


def test_ring_submit_flushes_prepared_ops():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(4)
            pending = ring.prepare_recv(reader.fileno(), buf, 0, object())
            # not kernel-visible yet; explicit flush
            n = ring.submit()
            assert n >= 1
            writer.send(b"abcd")
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert bytes(buf) == b"abcd"
    finally:
        reader.close()
        writer.close()


def test_wait_does_not_flush_when_auto_submit_off():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(auto_submit=False) as ring:
            buf = bytearray(3)
            pending = ring.prepare_recv(reader.fileno(), buf, 0, object())
            writer.send(b"xyz")
            assert wait_batch(ring, 0.05) == []
            assert pending.prepared is True
            assert ring.submit() >= 1
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert bytes(buf) == b"xyz"
    finally:
        reader.close()
        writer.close()


def test_wait_submits_a_lone_cancel_of_an_ordinary_recv():
    """A nowait cancel of an ordinary recv is waitable. The next wait submits it."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            pending = ring.prepare_recv(reader.fileno(), bytearray(4))
            assert ring.submit() >= 1
            before = ring.stats()
            assert ring.prepare_cancel_nowait(pending) is None
            wait_batch(ring, 0)
            after = ring.stats()
            assert after["submit_main_events"] == before["submit_main_events"] + 1
            assert after["submit_main_sqes"] == before["submit_main_sqes"] + 1
    finally:
        reader.close()
        writer.close()


def test_wait_submits_nowait_queued_ahead_of_a_waitable():
    """The SQ is ordered: a non-waitable SQE already ahead of a waitable one is submitted with it."""

    require_uring()

    reader, writer = socket.socketpair()
    fd = os.dup(reader.fileno())
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            before = ring.stats()
            assert ring.prepare_close_nowait(fd) is None
            fd = -1
            ring.prepare_recv(reader.fileno(), bytearray(4))
            wait_batch(ring, 0)
            after = ring.stats()
            assert after["submit_main_events"] == before["submit_main_events"] + 1
            assert after["submit_main_sqes"] == before["submit_main_sqes"] + 2
    finally:
        if fd >= 0:
            os.close(fd)
        reader.close()
        writer.close()


def test_wait_flushes_without_explicit_submit():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(3)
            pending = ring.prepare_recv(reader.fileno(), buf, 0, object())
            writer.send(b"xyz")
            # CQ empty → wait flushes prepared SQEs then reaps
            batch = wait_batch(ring, 1.0)
            assert pending in batch
            assert bytes(buf) == b"xyz"
    finally:
        reader.close()
        writer.close()


def test_wait_flushes_pending_even_when_cq_already_has_completions():
    """wait() publishes prepared SQEs at entry, not only when the CQ is empty."""

    import time

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=32) as ring:
            buf = bytearray(1)
            done = ring.prepare_recv(reader.fileno(), buf, 0, "done")
            assert ring.submit() >= 1
            writer.send(b"z")
            time.sleep(0.05)
            # second prepare only — wait must flush it even though `done` is on CQ
            pending = ring.prepare_recv(reader.fileno(), bytearray(1), 0, "pending")
            writer.send(b"y")
            seen: list[object] = []
            for _ in range(20):
                batch = wait_batch(ring, 0.2)
                if batch:
                    seen.extend(batch)
                if done in seen and pending in seen:
                    break
            assert done in seen and pending in seen
            assert bytes(buf) == b"z"
    finally:
        reader.close()
        writer.close()


def test_batch_prepare_then_one_submit():
    require_uring()

    r1, w1 = socket.socketpair()
    r2, w2 = socket.socketpair()
    try:
        for s in (r1, w1, r2, w2):
            s.setblocking(False)
        with uring_api.Ring(entries=32) as ring:
            b1 = bytearray(1)
            b2 = bytearray(1)
            c1 = ring.prepare_recv(r1.fileno(), b1, 0, 1)
            c2 = ring.prepare_recv(r2.fileno(), b2, 0, 2)
            n = ring.submit()
            assert n >= 2
            w1.send(b"a")
            w2.send(b"b")
            seen = []
            while len(seen) < 2:
                batch = wait_batch(ring, 1.0)
                assert batch is not None
                seen.extend(batch)
            assert c1 in seen and c2 in seen
            assert bytes(b1) == b"a" and bytes(b2) == b"b"
    finally:
        r1.close()
        w1.close()
        r2.close()
        w2.close()


def test_submit_returns_zero_when_empty():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.submit() == 0


def test_cancel_is_lazy_like_other_submits():
    """cancel only prepares; target+cancel publish together on the next flush."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            buf = bytearray(4)
            target = ring.prepare_recv(reader.fileno(), buf, 0, "target")
            cancel = ring.prepare_cancel(target)
            # neither should be kernel-visible yet — non-blocking wait peeks only
            # (wait still flushes at entry, so use sq_ready style: one submit)
            n = ring.submit()
            assert n >= 2
            seen: list[object] = []
            for _ in range(20):
                batch = wait_batch(ring, 0.2)
                if batch:
                    seen.extend(batch)
                if target in seen and cancel in seen:
                    break
            assert target in seen and cancel in seen
            # target cancelled before data, or cancel found it; either is fine
            assert target.res < 0 or cancel.res == 0 or cancel.res < 0
    finally:
        reader.close()
        writer.close()


def test_auto_submit_is_fixed_at_construction():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.auto_submit is True
        assert ring.make_room is True
        with pytest.raises(AttributeError):
            ring.auto_submit = False
        with pytest.raises(AttributeError):
            ring.make_room = False
    with uring_api.Ring(auto_submit=False) as ring:
        assert ring.auto_submit is False
        assert ring.make_room is True
        with pytest.raises(AttributeError):
            ring.auto_submit = True
    with uring_api.Ring(make_room=False) as ring:
        assert ring.auto_submit is True
        assert ring.make_room is False
        with pytest.raises(AttributeError):
            ring.make_room = True


def _fill_sq_with_recv(ring: uring_api.Ring, reader: socket.socket) -> list[object]:
    pending = []
    for _ in range(ring.sq_entries):
        pending.append(ring.prepare_recv(reader.fileno(), bytearray(1), 0, object()))
    return pending


def test_make_room_off_raises_submission_queue_full():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0, auto_submit=False, make_room=False) as ring:
            pending = _fill_sq_with_recv(ring, reader)
            assert len(pending) == ring.sq_entries
            with pytest.raises(uring_api.SubmissionQueueFull, match="no submission queue entries available"):
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            extra = ring.construct_recv(reader.fileno(), bytearray(1), 0, object())
            with pytest.raises(uring_api.SubmissionQueueFull):
                ring.prepare(extra)
            assert extra.prepared is False
            assert ring.submit() == ring.sq_entries
            assert ring.prepare(extra) == 1
            assert extra.prepared is True
    finally:
        reader.close()
        writer.close()


def test_prepare_batch_stops_at_sq_full_when_make_room_off():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0, auto_submit=False, make_room=False) as ring:
            ops = [ring.construct_recv(reader.fileno(), bytearray(1), 0, i) for i in range(ring.sq_entries + 2)]
            with pytest.raises(uring_api.SubmissionQueueFull):
                ring.prepare(ops)
            prepared = [op for op in ops if op.prepared]
            assert len(prepared) == ring.sq_entries
            assert not ops[-1].prepared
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
def test_make_room_submits_a_full_sq_when_auto_submit_is_off(ring_flags: int | None):
    """A full SQ submits to free a slot. The new SQE stays until submit().

    auto_submit is off, so wait() does not publish that leftover. Plain and
    SQPOLL both block inside prepare until a slot exists.
    """

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        kwargs: dict[str, object] = {"entries": 2, "auto_submit": False}
        if ring_flags is not None:
            kwargs["flags"] = ring_flags
        with uring_api.Ring(**kwargs) as ring:
            assert ring.make_room is True
            _fill_sq_with_recv(ring, reader)
            extra = ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            assert extra.prepared is True
            made = ring.stats()
            assert made["submit_sq_full_events"] == 1
            assert made["submit_sq_full_sqes"] == ring.sq_entries
            assert made["submit_main_sqes"] == 0
            assert wait_batch(ring, 0) == []
            assert ring.stats()["submit_main_sqes"] == 0
            assert ring.submit() == 1
    finally:
        reader.close()
        writer.close()


def test_auto_submit_on_still_raises_when_make_room_is_off():
    """Strategic publish stays on. A full SQ still raises until the caller submits."""

    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2, flags=0, make_room=False) as ring:
            assert ring.auto_submit is True
            pending = _fill_sq_with_recv(ring, reader)
            with pytest.raises(uring_api.SubmissionQueueFull, match="no submission queue entries available"):
                ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            assert ring.stats()["submit_sq_full_events"] == 0
            assert ring.stats()["submit_main_sqes"] == 0
            assert wait_batch(ring, 0) == []
            assert ring.stats()["submit_main_sqes"] == ring.sq_entries
            assert all(op.prepared for op in pending)
    finally:
        reader.close()
        writer.close()


def test_auto_submit_on_flushes_when_sq_full():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring(entries=2) as ring:
            assert ring.auto_submit is True
            _fill_sq_with_recv(ring, reader)
            extra = ring.prepare_recv(reader.fileno(), bytearray(1), 0, object())
            assert extra.prepared is True
            # the overflow prepare flushed the full SQ; only extra is still pending
            assert ring.submit() == 1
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
def test_unique_waiter_flushes_prepared_ops(ring_flags: int | None):
    """A prepared recv is delivered without a host submit().

    The driving thread parks first. That park is the last awake thread,
    so it publishes the recv. The worker then delivers it.
    """

    require_uring()

    delivered: list[object] = []

    def on_complete(completion: object) -> None:
        delivered.append(completion)
        ring.stop_serving()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        if ring_flags is None:
            ring_cm = uring_api.Ring()
        else:
            ring_cm = uring_api.Ring(flags=ring_flags)
        with ring_cm as ring:
            ring.callback = on_complete
            buf = bytearray(2)
            pending = ring.prepare_recv(reader.fileno(), buf, 0, object())
            writer.send(b"ok")
            parked_result: list[bool] = []
            parked = threading.Thread(target=lambda: parked_result.append(ring.wait_idle(2.0)))
            parked.start()
            deadline = time.monotonic() + 1.0
            while not ring.driver_waiting and time.monotonic() < deadline:
                time.sleep(0.001)
            assert ring.driver_waiting is True
            thread = threading.Thread(target=ring.serve_completions)
            thread.start()
            thread.join(1.0)
            assert not thread.is_alive()
            parked.join(1.0)
            assert pending in delivered
            assert bytes(buf) == b"ok"
    finally:
        reader.close()
        writer.close()
