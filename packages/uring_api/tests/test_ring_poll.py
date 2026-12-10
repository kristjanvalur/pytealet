import select
import socket
import time

import pytest

import uring_api

from helpers import (
    wait_batch,
    wait_one,
)
from conftest import require_uring, require_uring_capability

def test_ring_poll_completion_when_available():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        token = {"operation": "poll"}
        with uring_api.Ring() as ring:
            handle = ring.prepare_poll(reader.fileno(), select.POLLIN, token)
            writer.send(b"x")
            completion = wait_one(ring, 1.0)
            assert completion is not None
            assert completion is handle
            assert completion.kind == uring_api.COMPLETION_KIND_POLL
            assert completion.user_data is token
            assert completion.res & select.POLLIN
            assert completion.result == completion.res
    finally:
        reader.close()
        writer.close()

def test_ring_poll_multishot_completion_when_available():
    require_uring_capability("IORING_POLL_MULTISHOT")

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        token = {"operation": "poll-multishot"}
        with uring_api.Ring() as ring:
            handle = ring.prepare_poll_multishot(reader.fileno(), select.POLLIN, token)
            writer.send(b"a")
            first = wait_one(ring, 1.0)
            writer.send(b"b")
            second = wait_one(ring, 1.0)

            assert first is not None
            assert second is not None
            assert handle.result is None
            for sequence, completion in ((0, first), (1, second)):
                assert completion is not handle
                assert completion.kind == uring_api.COMPLETION_KIND_POLL_MULTISHOT
                assert completion.user_data is token
                assert completion.sequence == sequence
                assert completion.res & select.POLLIN
                assert completion.result == completion.res
                if sequence == 0:
                    assert completion.flags & uring_api.IORING_CQE_F_MORE
    finally:
        reader.close()
        writer.close()

def test_ring_poll_remove_rejects_wrong_completion_kind():
    require_uring()

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring() as ring:
            recv_handle = ring.prepare_recv(reader.fileno(), bytearray(1))
            with pytest.raises(ValueError, match="poll or poll_multishot"):
                ring.prepare_poll_remove(recv_handle)
    finally:
        reader.close()
        writer.close()

def test_ring_poll_remove_rejects_delivered_poll_copy_when_available():
    require_uring_capability("IORING_POLL_MULTISHOT")

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring() as ring:
            handle = ring.prepare_poll_multishot(reader.fileno(), select.POLLIN, {"operation": "poll-remove-invalid"})
            writer.send(b"a")
            delivered = wait_one(ring, 1.0)
            assert delivered is not None
            assert delivered is not handle
            assert delivered.kind == uring_api.COMPLETION_KIND_POLL_MULTISHOT
            with pytest.raises(ValueError, match="original submit handle"):
                ring.prepare_poll_remove(delivered)
    finally:
        reader.close()
        writer.close()

def test_ring_poll_remove_stops_multishot_poll_when_available():
    require_uring_capability("IORING_POLL_MULTISHOT")

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        token = {"operation": "poll-remove"}
        with uring_api.Ring() as ring:
            handle = ring.prepare_poll_multishot(reader.fileno(), select.POLLIN, token)
            writer.send(b"a")
            first = wait_one(ring, 1.0)
            assert first is not None
            assert first is not handle
            assert first.kind == uring_api.COMPLETION_KIND_POLL_MULTISHOT

            remove_handle = ring.prepare_poll_remove(handle)
            assert remove_handle.kind == uring_api.COMPLETION_KIND_POLL_REMOVE
            assert ring.submit() >= 1
            removed = False
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                for completion in wait_batch(ring, 0.0):
                    if completion is remove_handle:
                        removed = True
                        break
                if removed:
                    break
            assert removed
    finally:
        reader.close()
        writer.close()


def test_ring_poll_remove_nowait_no_completion():
    require_uring()

    delivered: list[object] = []

    def on_complete(completion: object) -> None:
        delivered.append(completion)

    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            ring.callback = on_complete
            handle = ring.prepare_poll_multishot(reader.fileno(), select.POLLIN, object())
            assert ring.prepare_poll_remove_nowait(handle) is None
            writer.send(b"z")
            wait_batch(ring, 0.5)
            wait_batch(ring, 0.1)
        assert all(getattr(c, "kind", None) != uring_api.COMPLETION_KIND_POLL_REMOVE for c in delivered)
    finally:
        reader.close()
        writer.close()

