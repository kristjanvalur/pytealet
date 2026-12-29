import errno
import gc
import socket
import threading
import time
import pytest

import uring_api

from helpers import (
    collect_until_stable,
    wait_batch,
    wait_one,
    wait_one_data,
)
from conftest import require_uring


def test_ring_recv_buf_completion_when_available():
    require_uring()

    token = object()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                pending = ring.prepare_recv_buf(reader.fileno(), buf_group, 0, token)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"provided-buffer recv is not supported: errno {exc.errno}")
                raise

            writer.send(b"hello")
            completion = wait_one(ring, 1.0)

            assert completion is not None
            if completion.res < 0:
                errno_value = -completion.res
                if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                    pytest.skip(f"provided-buffer recv is not supported: errno {errno_value}")
            assert completion is pending
            assert completion.user_data is token
            assert completion.kind == uring_api.COMPLETION_KIND_RECV_BUF
            assert completion.res == 5
            assert isinstance(completion.result, uring_api.BufView)
            assert completion.result.length == 5
            assert completion.result.buf_group is buf_group
            view = memoryview(completion.result)
            try:
                assert bytes(view) == b"hello"
            finally:
                del view
            assert completion.result.recycled
    finally:
        reader.close()
        writer.close()

def test_ring_recv_buf_eof_returns_empty_bytes_when_available():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                pending = ring.prepare_recv_buf(reader.fileno(), buf_group)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"provided-buffer recv is not supported: errno {exc.errno}")
                raise

            writer.close()
            completion = wait_one(ring, 1.0)

        assert completion is not None
        if completion.res < 0:
            errno_value = -completion.res
            if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                pytest.skip(f"provided-buffer recv is not supported: errno {errno_value}")
        assert completion is pending
        assert completion.kind == uring_api.COMPLETION_KIND_RECV_BUF
        assert completion.res == 0
        assert isinstance(completion.result, uring_api.BufView)
        assert completion.result.length == 0
        assert not completion.result
        view = memoryview(completion.result)
        try:
            assert bytes(view) == b""
        finally:
            del view
    finally:
        reader.close()
        writer.close()

def test_buf_group_exposes_creating_ring():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        assert buf_group.ring is ring

def test_buf_group_tracks_leased_wrapper_count():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        assert buf_group.buffer_count == 4
        assert buf_group.leased_count == 0
        assert buf_group.in_use() is False

        buf_view = ring.create_buf_view(buf_group, 1, 5)
        assert buf_group.leased_count == 1
        assert buf_group.in_use() is True

        mv = memoryview(buf_view)
        del mv
        assert buf_view.recycled
        assert buf_group.leased_count == 0
        assert buf_group.in_use() is False


def test_leased_count_survives_concurrent_create_and_recycle():
    """Create increments leased_count outside ring_mu; recycle decrements it.

    Those updates can overlap on a free-threaded build, including recycle
    paths that do not take the ring mutex. A lost increment would leave
    leased_count below the number of live views.
    """

    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 8)
        held: list[object] = []
        errors: list[BaseException] = []
        start = threading.Barrier(2)

        def creator() -> None:
            try:
                start.wait(2.0)
                for _ in range(400):
                    held.append(ring.create_buf_view(buf_group, 0, 4))
            except BaseException as exc:
                errors.append(exc)

        def recycler() -> None:
            try:
                start.wait(2.0)
                for _ in range(400):
                    view = ring.create_buf_view(buf_group, 1, 4)
                    view.close()
            except BaseException as exc:
                errors.append(exc)

        creator_thread = threading.Thread(target=creator)
        recycler_thread = threading.Thread(target=recycler)
        creator_thread.start()
        recycler_thread.start()
        creator_thread.join(5.0)
        recycler_thread.join(5.0)
        assert creator_thread.is_alive() is False
        assert recycler_thread.is_alive() is False
        assert errors == []
        assert buf_group.leased_count == len(held)
        assert buf_group.in_use() is True
        for view in held:
            view.close()
        assert buf_group.leased_count == 0
        assert buf_group.in_use() is False


def test_buf_group_id_recycles_after_release():
    require_uring()

    with uring_api.Ring() as ring:
        first = ring.create_buf_group(16, 4)
        first_id = first.group_id
        del first
        collect_until_stable()

        second = ring.create_buf_group(16, 4)
        assert second.group_id == first_id


def test_buf_group_close_unregisters_idle_group():
    require_uring()

    with uring_api.Ring() as ring:
        group = ring.create_buf_group(16, 4)
        assert group.group_id != 0
        group.close()
        assert group.group_id == 0
        group.close()
        assert group.group_id == 0


def test_buf_view_release_after_hard_close_does_not_crash():
    """Hard free nulls ring_buffer; last memoryview release must not re-add."""
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        buf_view = ring.create_buf_view(buf_group, 1, 5)
        mv = memoryview(buf_view)
        assert len(mv) == 5
        assert buf_group.leased_count == 1

        buf_group.close()
        assert buf_group.group_id == 0

        del mv
        assert buf_view.recycled
        assert buf_group.leased_count == 0

        # explicit close after free is also safe (already recycled)
        buf_view.close()
        assert buf_view.recycled


def test_buf_view_close_after_hard_close_does_not_crash():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        buf_view = ring.create_buf_view(buf_group, 0, 3)
        assert buf_group.leased_count == 1

        buf_group.close()
        buf_view.close()
        assert buf_view.recycled
        assert buf_group.leased_count == 0

def test_buf_group_ids_stay_unique_while_live():
    require_uring()

    with uring_api.Ring() as ring:
        first = ring.create_buf_group(16, 4)
        second = ring.create_buf_group(16, 4)
        third = ring.create_buf_group(16, 4)
        assert len({first.group_id, second.group_id, third.group_id}) == 3

def test_buf_group_id_reuses_freed_slot_before_allocating_new():
    require_uring()

    with uring_api.Ring() as ring:
        first = ring.create_buf_group(16, 4)
        second = ring.create_buf_group(16, 4)
        second_id = second.group_id
        del second
        collect_until_stable()

        third = ring.create_buf_group(16, 4)
        assert third.group_id == second_id
        assert first.group_id != third.group_id

def test_buf_group_id_survives_many_create_release_cycles():
    require_uring()

    with uring_api.Ring() as ring:
        seen_ids: set[int] = set()
        for _ in range(512):
            buf_group = ring.create_buf_group(16, 4)
            seen_ids.add(buf_group.group_id)
            del buf_group
        collect_until_stable()

        reused = ring.create_buf_group(16, 4)
        assert reused.group_id in seen_ids

def test_buf_group_id_tail_shrink_reuses_highest_slot_without_new_id():
    require_uring()

    with uring_api.Ring() as ring:
        groups = [ring.create_buf_group(16, 4) for _ in range(4)]
        ids = [group.group_id for group in groups]
        assert ids == [1, 2, 3, 4]

        del groups[3]
        collect_until_stable()
        tail_reused = ring.create_buf_group(16, 4)
        assert tail_reused.group_id == 4

        del groups[2]
        collect_until_stable()
        middle_reused = ring.create_buf_group(16, 4)
        assert middle_reused.group_id == 3

def test_buf_group_id_resets_in_new_ring_session_after_close_without_gc():
    require_uring()

    ring = uring_api.Ring()
    held: list[uring_api.BufGroup] = []
    try:
        held.append(ring.create_buf_group(16, 4))
        held.append(ring.create_buf_group(16, 4))
        assert [group.group_id for group in held] == [1, 2]
        ring.close()
        with pytest.raises(RuntimeError, match="ring is closed"):
            ring.create_buf_group(16, 4)
    finally:
        if not ring.closed:
            ring.close()

    fresh = uring_api.Ring()
    try:
        assert fresh.create_buf_group(16, 4).group_id == 1
    finally:
        fresh.close()


def _drop_unreachable_buf_view_cycle(ring: uring_api.Ring, buf_group: uring_api.BufGroup) -> None:
    view = ring.create_buf_view(buf_group, 0, 1)
    cycle: list[object] = [view]
    cycle.append(cycle)
    del view
    del cycle


def test_create_buf_objects_does_not_deadlock_when_gc_recycles_a_view():
    """GC during BufView or BufGroup allocation must not re-enter ring_mu.

    Recycle of a collected BufView takes that mutex. Holding it across
    PyObject_GC_New deadlocks the same thread.
    """

    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        gc.collect()
        previous = gc.get_threshold()
        gc.set_threshold(1)
        try:
            for _ in range(20):
                _drop_unreachable_buf_view_cycle(ring, buf_group)
                created = ring.create_buf_group(16, 4)
                created.close()
                view = ring.create_buf_view(buf_group, 1, 2)
                view.close()
                gc.collect()
                assert buf_group.leased_count == 0
        finally:
            gc.set_threshold(*previous)

def test_buf_group_rejects_use_on_different_ring():
    require_uring()

    with uring_api.Ring() as ring_a, uring_api.Ring() as ring_b:
        buf_group = ring_a.create_buf_group(16, 4)
        with pytest.raises(ValueError, match="buf_group was not created by this ring"):
            ring_b.prepare_recv_multishot(0, buf_group)

def test_buf_view_buf_result_exposes_buf_group():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                ring.prepare_recv_multishot(reader.fileno(), buf_group)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise

            writer.send(b"x")
            completion = wait_one_data(ring, 1.0)

        assert completion is not None
        if completion.res < 0:
            errno_value = -completion.res
            if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                pytest.skip(f"recv multishot is not supported: errno {errno_value}")
        assert isinstance(completion.result, uring_api.BufView)
        assert completion.result.buf_group is buf_group
        assert completion.result.buf_group.ring is ring
        assert buf_group.leased_count == 1
        del completion
        assert buf_group.leased_count == 0
    finally:
        reader.close()
        writer.close()

def test_buf_group_rejects_direct_instantiation():
    require_uring()

    with pytest.raises(TypeError, match="cannot be instantiated directly"):
        uring_api.BufGroup()

def test_buf_view_rejects_direct_instantiation():
    require_uring()

    with pytest.raises(TypeError, match="cannot be instantiated directly"):
        uring_api.BufView()

def test_buf_view_zero_length_is_falsy():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        buf_view = ring.create_buf_view(buf_group, 0, 0)
        assert buf_view.length == 0
        assert not buf_view
        view = memoryview(buf_view)
        try:
            assert bytes(view) == b""
        finally:
            del view

def test_buf_view_memoryview_recycles_on_last_release():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        buf_view = ring.create_buf_view(buf_group, 2, 5)
        assert buf_view.length == 5
        assert buf_view.buffer_id == 2
        assert buf_view.buf_group is buf_group
        assert not buf_view.recycled
        assert buf_group.leased_count == 1

        mv1 = memoryview(buf_view)
        mv2 = memoryview(buf_view)
        assert len(mv1) == 5
        assert len(mv2) == 5
        assert not buf_view.recycled
        assert buf_group.leased_count == 1

        del mv1
        assert not buf_view.recycled
        del mv2
        assert buf_view.recycled
        assert buf_group.leased_count == 0

        with pytest.raises(BufferError, match="already been released"):
            memoryview(buf_view)

def test_buf_view_close_requires_no_active_exports():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        buf_view = ring.create_buf_view(buf_group, 0, 4)
        mv = memoryview(buf_view)
        with pytest.raises(BufferError, match="buffer exports are active"):
            buf_view.close()
        del mv
        buf_view.close()
        assert buf_view.recycled


def test_buf_view_close_rechecks_export_after_contended_ring_lock():
    """A contended ring_mu wait drops the GIL, so close must recheck exports.

    On a GIL build the BufView critical section is a no-op. Another thread
    can export the view while close waits for the ring mutex. Recycle must
    not run under that live export, and close must still raise BufferError.
    """

    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(16, 4)
        stop = threading.Event()
        errors: list[BaseException] = []

        def hammer() -> None:
            try:
                while not stop.is_set():
                    ring.stats()
            except BaseException as exc:
                errors.append(exc)

        holder = threading.Thread(target=hammer)
        holder.start()
        try:
            for _ in range(100):
                buf_view = ring.create_buf_view(buf_group, 0, 4)
                exported = threading.Event()
                released = threading.Event()
                held: list[memoryview] = []

                def exporter() -> None:
                    try:
                        mv = memoryview(buf_view)
                        held.append(mv)
                        exported.set()
                        time.sleep(0)
                        mv.release()
                    except BufferError:
                        exported.set()
                    finally:
                        released.set()

                worker = threading.Thread(target=exporter)
                worker.start()
                assert exported.wait(1.0)
                try:
                    buf_view.close()
                    closed = True
                except BufferError:
                    closed = False
                worker.join(1.0)
                assert worker.is_alive() is False
                if closed:
                    assert not held or released.is_set()
                    assert buf_view.recycled
                    with pytest.raises(BufferError, match="already been released"):
                        memoryview(buf_view)
                else:
                    assert released.is_set()
                    if not buf_view.recycled:
                        buf_view.close()
                    assert buf_view.recycled
                del held
        finally:
            stop.set()
            holder.join(2.0)
        assert holder.is_alive() is False
        assert errors == []
        assert buf_group.leased_count == 0


def test_buf_teardown_rechecks_mapping_after_contended_ring_lock():
    """A contended ring_mu wait drops the GIL, so teardown must recheck the mapping.

    Close can unmap the ring while BufView recycle or BufGroup teardown
    waits for the mutex. Recycle must not republish a slot, and group
    teardown must not unregister, against that unmapped ring.
    """

    require_uring()

    for _ in range(40):
        ring = uring_api.Ring()
        held: list[object] = [ring.create_buf_group(16, 4)]
        held.append(ring.create_buf_view(held[0], 0, 4))
        stop = threading.Event()
        started = threading.Event()
        errors: list[BaseException] = []

        def hammer() -> None:
            try:
                while not stop.is_set():
                    ring.stats()
            except BaseException as exc:
                errors.append(exc)

        def teardown() -> None:
            try:
                started.set()
                view = held.pop()
                del view
                gc.collect()
                group = held.pop()
                group.close()
                del group
                gc.collect()
            except BaseException as exc:
                errors.append(exc)

        holder = threading.Thread(target=hammer)
        worker = threading.Thread(target=teardown)
        holder.start()
        worker.start()
        assert started.wait(1.0)
        try:
            ring.close()
        finally:
            worker.join(2.0)
            stop.set()
            holder.join(2.0)
        assert worker.is_alive() is False
        assert holder.is_alive() is False
        assert errors == []


def test_buf_teardown_rechecks_mapping_after_reinit():
    """Re-init can finish while teardown waits, so initialized alone is not enough."""

    require_uring()

    ring = uring_api.Ring(entries=8)
    try:
        for _ in range(40):
            held: list[object] = [ring.create_buf_group(16, 4)]
            held.append(ring.create_buf_view(held[0], 1, 3))
            stop = threading.Event()
            started = threading.Event()
            errors: list[BaseException] = []

            def hammer() -> None:
                try:
                    while not stop.is_set():
                        ring.stats()
                except BaseException as exc:
                    errors.append(exc)

            def teardown() -> None:
                try:
                    started.set()
                    view = held.pop()
                    del view
                    gc.collect()
                    group = held.pop()
                    group.close()
                    del group
                    gc.collect()
                except BaseException as exc:
                    errors.append(exc)

            holder = threading.Thread(target=hammer)
            worker = threading.Thread(target=teardown)
            holder.start()
            worker.start()
            assert started.wait(1.0)
            try:
                ring.__init__(entries=8)
            finally:
                worker.join(2.0)
                stop.set()
                holder.join(2.0)
            assert worker.is_alive() is False
            assert holder.is_alive() is False
            assert errors == []
            fresh = ring.create_buf_group(16, 4)
            fresh.close()
    finally:
        ring.close()


def test_buf_view_memoryview_is_readonly():
    require_uring()

    with uring_api.Ring() as ring:
        buf_group = ring.create_buf_group(8, 4)
        buf_view = ring.create_buf_view(buf_group, 0, 4)
        mv = memoryview(buf_view)
        assert mv.readonly
        with pytest.raises(TypeError):
            mv[0] = 1
        del mv

def test_ring_recv_multishot_completion_when_available():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        token = {"operation": "recv-multishot"}
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                handle = ring.prepare_recv_multishot(reader.fileno(), buf_group, 0, token)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise

            writer.send(b"hello")
            first = wait_one_data(ring, 1.0)
            writer.send(b"world")
            second = wait_one_data(ring, 1.0)

            assert first is not None
            assert second is not None
            assert handle.result is None
            for sequence, completion, expected in ((0, first, b"hello"), (1, second, b"world")):
                if completion.res < 0:
                    errno_value = -completion.res
                    if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                        pytest.skip(f"recv multishot is not supported: errno {errno_value}")
                assert completion is not handle
                assert completion.kind == uring_api.COMPLETION_KIND_RECV_MULTISHOT
                assert completion.multishot is True
                assert completion.user_data is token
                assert completion.sequence == sequence
                assert isinstance(completion.result, uring_api.BufView)
                assert completion.result.length == len(expected)
                view = memoryview(completion.result)
                try:
                    assert bytes(view) == expected
                finally:
                    del view
                assert completion.res == len(expected)
                assert completion.flags & uring_api.IORING_CQE_F_MORE

            ring.prepare_cancel(handle)
            assert ring.submit() >= 1
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                for completion in wait_batch(ring, 0.0):
                    if completion is handle:
                        break
                else:
                    continue
                break
    finally:
        reader.close()
        writer.close()

def test_ring_recv_multishot_eof_returns_empty_bufview_when_available():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        token = {"operation": "recv-multishot-eof"}
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                handle = ring.prepare_recv_multishot(reader.fileno(), buf_group, 0, token)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise

            writer.send(b"hello")
            first = wait_one_data(ring, 1.0)
            writer.close()
            final = wait_one(ring, 1.0)

        assert first is not None
        if first.res < 0:
            errno_value = -first.res
            if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                pytest.skip(f"recv multishot is not supported: errno {errno_value}")
        assert first is not handle
        assert first.multishot is True
        assert first.sequence == 0
        assert isinstance(first.result, uring_api.BufView)
        view = memoryview(first.result)
        try:
            assert bytes(view) == b"hello"
        finally:
            del view
        assert first.res == 5
        assert first.flags & uring_api.IORING_CQE_F_MORE

        assert final is handle
        assert final.kind == uring_api.COMPLETION_KIND_RECV_MULTISHOT
        assert final.multishot is True
        assert final.user_data is token
        assert final.sequence == 1
        assert final.res == 0
        assert isinstance(final.result, uring_api.BufView)
        assert final.result.length == 0
        assert not final.result
        assert not (final.flags & uring_api.IORING_CQE_F_MORE)
        assert buf_group.leased_count == 1
        del first
        assert buf_group.leased_count == 0
    finally:
        reader.close()
        writer.close()

