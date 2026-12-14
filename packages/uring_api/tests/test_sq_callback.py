"""Per-SQ callback delivery. The slot wins; user_data stays a token."""

import socket

import pytest

import uring_api
from conftest import require_uring


def _pair():
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    return left, right


def test_per_sq_callback_wins_over_the_ring_callback():
    require_uring()
    left, right = _pair()
    try:
        seen = []

        def ring_cb(completion):
            seen.append("ring")

        def sq_cb(completion):
            seen.append(completion.user_data)
            assert completion.callback is sq_cb

        with uring_api.Ring(flags=0) as ring:
            ring.callback = ring_cb
            buf = bytearray(4)
            pending = ring.prepare_recv(left.fileno(), buf, 0, "token", callback=sq_cb)
            assert pending.callback is sq_cb
            assert pending.user_data == "token"
            assert ring.submit() >= 1
            assert right.send(b"abcd") == 4
            ring.wait(2.0)
        assert seen == ["token"]
        assert bytes(buf) == b"abcd"
    finally:
        left.close()
        right.close()


def test_callable_user_data_stays_a_token():
    require_uring()
    left, right = _pair()
    try:
        seen = []

        def ring_cb(completion):
            seen.append(("ring", completion.user_data))

        def user_cb(completion):
            seen.append("user")

        with uring_api.Ring(flags=0) as ring:
            ring.callback = ring_cb
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, user_cb)
            assert ring.submit() >= 1
            assert right.send(b"ping") == 4
            ring.wait(2.0)
        assert seen == [("ring", user_cb)]
        assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_send_positional_callback():
    require_uring()
    left, right = _pair()
    try:
        seen = []

        def sq_cb(completion):
            seen.append((completion.user_data, completion.res))

        with uring_api.Ring(flags=0) as ring:
            ring.prepare_send(left.fileno(), b"xyz", 0, "sent", sq_cb)
            assert ring.submit() >= 1
            ring.wait(2.0)
            assert right.recv(8) == b"xyz"
        assert seen == [("sent", 3)]
    finally:
        left.close()
        right.close()


def test_empty_slot_uses_the_ring_callback():
    require_uring()
    left, right = _pair()
    try:
        seen = []

        def ring_cb(completion):
            seen.append(completion.user_data)

        with uring_api.Ring(flags=0) as ring:
            ring.callback = ring_cb
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, "plain")
            assert ring.submit() >= 1
            assert right.send(b"zzzz") == 4
            ring.wait(2.0)
        assert seen == ["plain"]
    finally:
        left.close()
        right.close()


def test_neither_callback_raises_at_delivery():
    require_uring()
    left, right = _pair()
    try:
        with uring_api.Ring(flags=0) as ring:
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, "plain")
            assert ring.submit() >= 1
            assert right.send(b"zzzz") == 4
            with pytest.raises(RuntimeError, match="no callback for completion"):
                ring.wait(2.0)
    finally:
        left.close()
        right.close()


def test_callback_must_be_callable():
    require_uring()
    left, right = _pair()
    try:
        with uring_api.Ring(flags=0) as ring:
            buf = bytearray(4)
            with pytest.raises(TypeError, match="callable"):
                ring.prepare_recv(left.fileno(), buf, 0, None, callback=123)
    finally:
        left.close()
        right.close()


def test_per_sq_callback_without_a_ring_callback():
    require_uring()
    left, right = _pair()
    try:
        seen = []

        def sq_cb(completion):
            seen.append(completion.res)

        with uring_api.Ring(flags=0) as ring:
            buf = bytearray(4)
            ring.prepare_recv(left.fileno(), buf, 0, None, sq_cb)
            assert ring.submit() >= 1
            assert right.send(b"pong") == 4
            ring.wait(2.0)
        assert seen == [4]
        assert bytes(buf) == b"pong"
    finally:
        left.close()
        right.close()


def test_accept_multishot_shell_copies_callback():
    require_uring()
    if not uring_api.probe().get("IORING_ACCEPT_MULTISHOT"):
        pytest.skip("IORING_ACCEPT_MULTISHOT is not available")

    listener = socket.socket()
    client = socket.socket()
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.setblocking(False)
        seen = []

        def on_accept(completion):
            seen.append(completion.callback)

        with uring_api.Ring(flags=0) as ring:
            armed = ring.prepare_accept_multishot(listener.fileno(), socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC, None)
            armed.callback = on_accept
            assert ring.submit() >= 1
            client.connect(listener.getsockname())
            ring.wait(2.0)
        assert seen
        assert seen[0] is on_accept
    finally:
        client.close()
        listener.close()
