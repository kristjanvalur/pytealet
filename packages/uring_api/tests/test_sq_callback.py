"""Per-SQ callback delivery. The slot wins; user_data stays a token."""

import errno
import os
import socket
import time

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
            armed = ring.prepare_accept_multishot(
                listener.fileno(), socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC, None, 0, on_accept
            )
            assert armed.callback is on_accept
            assert ring.submit() >= 1
            client.connect(listener.getsockname())
            ring.wait(2.0)
        assert seen
        assert seen[0] is on_accept
    finally:
        client.close()
        listener.close()


def test_prepare_accept_takes_callback():
    require_uring()
    listener = socket.socket()
    client = socket.socket()
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.setblocking(False)
        seen = []

        def on_accept(completion):
            seen.append(completion.res)
            os.close(completion.res)

        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_accept(
                listener.fileno(), socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC, None, on_accept
            )
            assert pending.callback is on_accept
            assert ring.submit() >= 1
            client.connect(listener.getsockname())
            ring.wait(2.0)
        assert seen
        assert seen[0] >= 0
    finally:
        client.close()
        listener.close()


def test_callback_false_sets_skip_all_and_keeps_the_handle():
    require_uring()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fd = sock.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            close = ring.prepare_close(fd, callback=False)
            assert close.skip_all is True
            assert close.skip_success is True
            assert close.callback is None
            assert ring.submit() >= 1
            ring.wait(0.2)
            assert close.prepared is True
        with pytest.raises(OSError) as excinfo:
            os.fstat(fd)
        assert excinfo.value.errno == errno.EBADF
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def test_construct_does_not_take_callback():
    require_uring()
    left, right = _pair()
    try:
        with uring_api.Ring(flags=0) as ring:
            buf = bytearray(4)

            def sq_cb(_completion):
                return None

            with pytest.raises(TypeError):
                ring.construct_recv(left.fileno(), buf, 0, None, sq_cb)
            with pytest.raises(TypeError):
                ring.construct_send(left.fileno(), b"x", 0, None, sq_cb)
            with pytest.raises(TypeError):
                ring.construct_close(left.fileno(), callback=False)
    finally:
        left.close()
        right.close()


def test_prepare_read_takes_callback():
    require_uring()
    import os
    import tempfile

    seen = []

    def on_read(completion):
        seen.append(completion.res)

    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        path = tmp.name
        tmp.write(b"hello")
        tmp.flush()
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            with uring_api.Ring(flags=0) as ring:
                buf = bytearray(5)
                pending = ring.prepare_read(fd, buf, 0, None, on_read)
                assert pending.callback is on_read
                assert ring.submit() >= 1
                ring.wait(2.0)
            assert seen == [5]
            assert bytes(buf) == b"hello"
        finally:
            os.close(fd)
    finally:
        os.unlink(path)


def test_callback_false_rejected_on_recv_and_send():
    require_uring()
    left, right = _pair()
    try:
        with uring_api.Ring(flags=0) as ring:
            buf = bytearray(4)
            with pytest.raises(ValueError, match="skip_all"):
                ring.prepare_recv(left.fileno(), buf, 0, None, False)
            with pytest.raises(ValueError, match="skip_all"):
                ring.prepare_send(left.fileno(), b"x", 0, None, False)
    finally:
        left.close()
        right.close()


def test_send_all_callback_false_is_silent():
    require_uring()
    left, right = _pair()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(left.fileno(), b"hello", 0, None, False)
            assert pending.skip_all is True
            assert pending.callback is None
            assert ring.submit() >= 1
            ring.wait(0.2)
            assert pending.res == 5
            assert right.recv(8) == b"hello"
    finally:
        left.close()
        right.close()


def test_send_all_callback_false_keeps_a_cancellable_handle():
    require_uring()
    left, right = _pair()
    try:
        left.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
        right.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        payload = b"x" * (256 * 1024)
        with uring_api.Ring(flags=0) as ring:
            pending = ring.prepare_send_all(left.fileno(), payload, 0, None, False)
            cancel = ring.prepare_cancel(pending, callback=False)
            assert pending.skip_all is True
            assert cancel.skip_all is True
            assert ring.submit() >= 1
            deadline = time.monotonic() + 2.0
            while ring.pending_count() and time.monotonic() < deadline:
                ring.wait(0.05)
            if pending.res == len(payload):
                pytest.skip("kernel accepted the whole payload before cancel")
            assert pending.res < 0
            assert -pending.res == errno.ECANCELED
    finally:
        left.close()
        right.close()
