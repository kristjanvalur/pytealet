import errno
import os
import select
import socket
import tempfile
import threading
import time

import pytest

import uring_api

from helpers import (
    assert_fd_nonblocking_cloexec,
    build_c_api_client,
    collect_completions,
    connect_to_listener,
    connected_tcp_pair,
    wait_batch,
    wait_one,
)
from conftest import require_uring, require_uring_capability

def test_c_api_client_can_import_capsule_and_probe():
    client = build_c_api_client()

    abi_version, struct_size, feature_flags, major, minor = client.metadata()
    probe = client.probe()

    assert abi_version == uring_api.C_API_ABI_VERSION
    assert struct_size == uring_api.C_API_STRUCT_SIZE
    assert struct_size > 0
    assert feature_flags & uring_api.C_API_FEATURE_CORE
    assert (major, minor) == uring_api.__compiled_liburing_version_info__
    assert probe == uring_api.probe()


def test_c_api_ring_poll_leaves_the_copy_for_wait():
    require_uring()

    client = build_c_api_client()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4) as ring:
            assert client.ring_poll(ring, 0.0) is False
            recv_buf = bytearray(4)
            pending = ring.prepare_recv(reader.fileno(), recv_buf)
            assert ring.submit() >= 1
            writer.send(b"abcd")
            assert client.ring_poll(ring, 1.0) is True
            assert client.ring_poll(ring, 0.0) is True
            done = wait_one(ring, 0)
            assert done is pending
            assert done.res == 4
            assert client.ring_poll(ring, 0.0) is False
    finally:
        reader.close()
        writer.close()


def test_c_api_take_user_data():
    require_uring()

    client = build_c_api_client()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring(entries=4) as ring:
            token = object()
            pending = ring.prepare_recv(reader.fileno(), bytearray(4), user_data=token)
            taken = client.completion_take_user_data(pending)
            assert taken is token
            assert pending.user_data is None
            writer.send(b"abcd")
            done = wait_one(ring, 1.0)
            assert done is pending
            assert done.user_data is None
            assert client.completion_take_user_data(done) is None
    finally:
        reader.close()
        writer.close()


def test_c_api_ring_new_accepts_setup_flags_when_probe_accepts_them():
    require_uring()
    flags = uring_api.IORING_SETUP_SINGLE_ISSUER
    probe = uring_api.probe(flags=flags)
    if not probe:
        pytest.skip("setup flags are not accepted")

    client = build_c_api_client()
    ring_check, fd, _features, sq_entries, cq_entries, closed, running = client.ring_summary(flags)

    assert ring_check == 1
    assert fd >= 0
    assert sq_entries > 0
    assert cq_entries > 0
    assert closed == 0
    assert running == 0

def test_c_api_client_can_create_ring_when_available():
    require_uring()

    client = build_c_api_client()
    is_ring, fd, features, sq_entries, cq_entries, closed, running = client.ring_summary()

    assert is_ring == 1
    assert fd >= 0
    assert features >= 0
    assert sq_entries > 0
    assert cq_entries > 0
    assert closed == 0
    assert running == 0

def test_c_api_callback_is_preferred_over_python_callback_when_available():
    require_uring()

    client = build_c_api_client()
    c_deliveries = []
    python_deliveries = []
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            client.set_c_callback(ring, c_deliveries)
            ring.callback = python_deliveries.append
            thread = threading.Thread(target=client.serve_completions, args=(ring,))
            thread.start()
            try:
                buf = bytearray(4)
                ring.prepare_recv(reader.fileno(), buf, 0, 220)
                ring.prepare_send(writer.fileno(), b"pong", 0, 221)
                ring.submit()
                deadline = time.monotonic() + 2.0
                while len(c_deliveries) < 2 and time.monotonic() < deadline:
                    time.sleep(0.01)
            finally:
                client.stop_serving(ring)
                thread.join(1.0)
                assert not thread.is_alive()
                client.clear_c_callback(ring)

        by_user_data = {completion.user_data: completion for completion in c_deliveries}
        assert client.completion_summary(by_user_data[220]) == (
            220,
            uring_api.COMPLETION_KIND_RECV,
            4,
            0,
            4,
        )
        assert client.completion_summary(by_user_data[221]) == (
            221,
            uring_api.COMPLETION_KIND_SEND,
            4,
            0,
            4,
        )
        assert by_user_data[220].res == 4
        assert by_user_data[220].result == 4
        assert bytes(buf) == b"pong"
        assert by_user_data[221].res == 4
        assert by_user_data[221].result == 4
        assert python_deliveries == []
    finally:
        reader.close()
        writer.close()

def test_c_api_datagram_operations_when_available():
    require_uring()

    client = build_c_api_client()
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sender.setblocking(False)
        receiver.setblocking(False)
        sender.bind(("127.0.0.1", 0))
        receiver.bind(("127.0.0.1", 0))
        with uring_api.Ring() as ring:
            buf = bytearray(5)
            client.prepare_recvmsg(ring, receiver.fileno(), buf, 0, 230)
            client.prepare_sendto(ring, sender.fileno(), b"hello", receiver.getsockname(), 0, 231)

            first, second = collect_completions(ring, 1.0, 2)

        by_user_data = {first.user_data: first, second.user_data: second}
        recv_completion = by_user_data[230]
        send_completion = by_user_data[231]
        assert client.completion_summary(recv_completion) == (
            230,
            uring_api.COMPLETION_KIND_RECVMSG,
            5,
            0,
            sender.getsockname(),
        )
        assert client.completion_summary(send_completion) == (
            231,
            uring_api.COMPLETION_KIND_SENDTO,
            5,
            0,
            5,
        )
        assert bytes(buf) == b"hello"
    finally:
        sender.close()
        receiver.close()

def test_c_api_sendmsg_operation_when_available():
    require_uring()

    client = build_c_api_client()
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sender.setblocking(False)
        receiver.setblocking(False)
        sender.bind(("127.0.0.1", 0))
        receiver.bind(("127.0.0.1", 0))
        with uring_api.Ring() as ring:
            client.prepare_sendmsg(ring, sender.fileno(), b"hello", receiver.getsockname(), 0, 244)
            completion = wait_one(ring, 1.0)

        assert completion is not None
        assert client.completion_summary(completion) == (
            244,
            uring_api.COMPLETION_KIND_SENDMSG,
            5,
            0,
            5,
        )
        assert client.completion_sequence(completion) == 0
        assert completion.kind == uring_api.COMPLETION_KIND_SENDMSG
        data, address = receiver.recvfrom(5)
        assert data == b"hello"
        assert address[1] == sender.getsockname()[1]
    finally:
        sender.close()
        receiver.close()

def test_c_api_sendmsg_zc_operation_when_available():
    require_uring_capability("IORING_OP_SENDMSG_ZC")

    client = build_c_api_client()
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sender.setblocking(False)
        receiver.setblocking(False)
        sender.bind(("127.0.0.1", 0))
        receiver.bind(("127.0.0.1", 0))
        with uring_api.Ring() as ring:
            client.prepare_sendmsg_zc(ring, sender.fileno(), b"hello", receiver.getsockname(), 0, 245)
            completion = wait_one(ring, 1.0)
            notification = wait_one(ring, 1.0)

        assert completion is not None
        assert client.completion_summary(completion) == (
            245,
            uring_api.COMPLETION_KIND_SENDMSG_ZC,
            5,
            completion.flags,
            5,
        )
        assert client.completion_sequence(completion) == 0
        assert completion.kind == uring_api.COMPLETION_KIND_SENDMSG_ZC
        assert not (completion.flags & uring_api.IORING_CQE_F_NOTIF)
        assert notification is None
        data, address = receiver.recvfrom(5)
        assert data == b"hello"
        assert address[1] == sender.getsockname()[1]
    finally:
        sender.close()
        receiver.close()

def test_c_api_send_zc_operation_when_available():
    require_uring_capability("IORING_OP_SEND_ZC")

    client = build_c_api_client()
    reader, writer = connected_tcp_pair()
    try:
        with uring_api.Ring() as ring:
            client.prepare_send_zc(ring, writer.fileno(), b"hello", 0, 0, 246)
            completion = wait_one(ring, 1.0)
            notification = wait_one(ring, 1.0)

        assert completion is not None
        assert client.completion_summary(completion) == (
            246,
            uring_api.COMPLETION_KIND_SEND_ZC,
            5,
            completion.flags,
            5,
        )
        assert completion.kind == uring_api.COMPLETION_KIND_SEND_ZC
        assert not (completion.flags & uring_api.IORING_CQE_F_NOTIF)
        assert notification is None
        assert reader.recv(5) == b"hello"
    finally:
        reader.close()
        writer.close()

def test_c_api_poll_operation_when_available():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring() as ring:
            client.prepare_poll(ring, reader.fileno(), select.POLLIN, 250)
            writer.send(b"x")
            completion = wait_one(ring, 1.0)

        assert completion is not None
        assert client.completion_summary(completion) == (
            250,
            uring_api.COMPLETION_KIND_POLL,
            completion.res,
            0,
            completion.res,
        )
        assert completion.res & select.POLLIN
    finally:
        reader.close()
        writer.close()

def test_c_api_poll_multishot_operation_when_available():
    require_uring_capability("IORING_POLL_MULTISHOT")

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring() as ring:
            client.prepare_poll_multishot(ring, reader.fileno(), select.POLLIN, 251)
            writer.send(b"a")
            first = wait_one(ring, 1.0)
            writer.send(b"b")
            second = wait_one(ring, 1.0)

        assert first is not None
        assert second is not None
        for sequence, completion in ((0, first), (1, second)):
            assert client.completion_summary(completion) == (
                251,
                uring_api.COMPLETION_KIND_POLL_MULTISHOT,
                completion.res,
                completion.flags,
                completion.res,
            )
            assert client.completion_sequence(completion) == sequence
            assert completion.res & select.POLLIN
            if sequence == 0:
                assert completion.flags & uring_api.IORING_CQE_F_MORE
    finally:
        reader.close()
        writer.close()

def test_c_api_poll_remove_operation_when_available():
    require_uring_capability("IORING_POLL_MULTISHOT")

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        with uring_api.Ring() as ring:
            handle = ring.prepare_poll_multishot(reader.fileno(), select.POLLIN, 252)
            writer.send(b"a")
            first = wait_one(ring, 1.0)
            assert first is not None
            assert first.kind == uring_api.COMPLETION_KIND_POLL_MULTISHOT

            client.prepare_poll_remove(ring, handle)
            assert ring.submit() >= 1
            removed = False
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                for completion in wait_batch(ring, 0.0):
                    if completion.kind == uring_api.COMPLETION_KIND_POLL_REMOVE:
                        removed = True
                        assert completion.user_data is None
                        assert completion.cancel_target is handle
                        break
                if removed:
                    break
            assert removed
    finally:
        reader.close()
        writer.close()

def test_c_api_socket_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    sock = None
    with uring_api.Ring() as ring:
        client_api.prepare_socket(ring, socket.AF_INET, socket.SOCK_STREAM, 0, 0, 245)
        completion = wait_one(ring, 1.0)

    assert completion is not None
    assert completion.kind == uring_api.COMPLETION_KIND_SOCKET
    if completion.res < 0:
        errno_value = -completion.res
        if errno_value in {errno.ENOSYS, errno.EOPNOTSUPP, errno.EINVAL}:
            pytest.skip(f"IORING_OP_SOCKET is not supported: errno {errno_value}")
    assert completion.res >= 0
    try:
        user_data, kind, res, flags, result = client_api.completion_summary(completion)
        assert user_data == 245
        assert kind == uring_api.COMPLETION_KIND_SOCKET
        assert res == completion.res
        assert flags == 0
        assert result == completion.res
        sock = socket.socket(fileno=completion.res)
        assert sock.family == socket.AF_INET
        assert sock.type & socket.SOCK_STREAM
    finally:
        if sock is not None:
            sock.close()
        elif completion.res >= 0:
            os.close(completion.res)

def test_c_api_accept_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client = None
    accepted = None
    try:
        server.setblocking(False)
        server.bind(("127.0.0.1", 0))
        server.listen()
        with uring_api.Ring() as ring:
            client_api.prepare_accept(ring, server.fileno(), 240, socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC)
            client = connect_to_listener(server)

            completion = wait_one(ring, 1.0)

        assert completion is not None
        user_data, kind, res, flags, result = client_api.completion_summary(completion)
        accepted_fd = result
        assert accepted_fd == res
        assert_fd_nonblocking_cloexec(accepted_fd)
        accepted = socket.socket(fileno=accepted_fd)
        assert user_data == 240
        assert kind == uring_api.COMPLETION_KIND_ACCEPT
        assert flags == 0
        assert accepted.getpeername() == client.getsockname()
    finally:
        if accepted is not None:
            accepted.close()
        if client is not None:
            client.close()
        server.close()

def test_c_api_recv_multishot_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                client_api.prepare_recv_multishot(ring, reader.fileno(), buf_group, 246, 0)
            except OSError as exc:
                if exc.errno in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}:
                    pytest.skip(f"recv multishot buffers are not supported: errno {exc.errno}")
                raise
            writer.send(b"hello")
            completion = wait_one(ring, 1.0)

        assert completion is not None
        if completion.res < 0:
            errno_value = -completion.res
            if errno_value in {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOBUFS}:
                pytest.skip(f"recv multishot is not supported: errno {errno_value}")
        user_data, kind, res, _flags, result = client_api.completion_summary(completion)
        assert user_data == 246
        assert completion.multishot is True
        assert kind == uring_api.COMPLETION_KIND_RECV_MULTISHOT
        assert isinstance(result, uring_api.BufView)
        assert res == result.length
        view = memoryview(result)
        try:
            assert bytes(view) == b"hello"
        finally:
            del view
        assert client_api.completion_sequence(completion) == 0
    finally:
        reader.close()
        writer.close()

def test_c_api_recv_buf_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            try:
                buf_group = ring.create_buf_group(8, 4)
                client_api.prepare_recv_buf(ring, reader.fileno(), buf_group, 247, 0)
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
                pytest.skip(f"recv buf is not supported: errno {errno_value}")
        user_data, kind, res, _flags, result = client_api.completion_summary(completion)
        assert user_data == 247
        assert kind == uring_api.COMPLETION_KIND_RECV_BUF
        assert isinstance(result, uring_api.BufView)
        assert res == result.length
        view = memoryview(result)
        try:
            assert bytes(view) == b"hello"
        finally:
            del view
    finally:
        reader.close()
        writer.close()

def test_c_api_cancel_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        buf = bytearray(5)
        with uring_api.Ring() as ring:
            target = ring.prepare_recv(reader.fileno(), buf, 0, "target")
            writer.send(b"hello")
            assert wait_one(ring, 1.0) is target

            client_api.prepare_cancel(ring, target)
            completion = wait_one(ring, 1.0)

        assert completion is not None
        user_data, kind, res, _flags, result = client_api.completion_summary(completion)
        assert user_data is None
        assert completion.cancel_target is target
        assert kind == uring_api.COMPLETION_KIND_CANCEL
        assert res < 0
        assert result is None
    finally:
        reader.close()
        writer.close()

def test_c_api_connect_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    accepted = None
    try:
        server.setblocking(False)
        server.bind(("127.0.0.1", 0))
        server.listen()
        client.setblocking(False)
        with uring_api.Ring() as ring:
            client_api.prepare_connect(ring, client.fileno(), server.getsockname(), 241)

            completion = wait_one(ring, 1.0)

        assert completion is not None
        assert client_api.completion_summary(completion) == (
            241,
            uring_api.COMPLETION_KIND_CONNECT,
            0,
            0,
            None,
        )
        accepted, _address = server.accept()
    finally:
        if accepted is not None:
            accepted.close()
        client.close()
        server.close()

def test_c_api_shutdown_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            client_api.prepare_shutdown(ring, writer.fileno(), socket.SHUT_WR, 242)
            completion = wait_one(ring, 1.0)

        assert completion is not None
        assert client_api.completion_summary(completion) == (
            242,
            uring_api.COMPLETION_KIND_SHUTDOWN,
            0,
            0,
            None,
        )
        assert completion.kind == uring_api.COMPLETION_KIND_SHUTDOWN
        assert reader.recv(1) == b""
    finally:
        reader.close()
        writer.close()

def test_c_api_close_operation_when_available():
    require_uring()

    client_api = build_c_api_client()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fd = sock.detach()
    with uring_api.Ring() as ring:
        client_api.prepare_close(ring, fd, 243)
        completion = wait_one(ring, 1.0)

    assert completion is not None
    assert client_api.completion_summary(completion) == (
        243,
        uring_api.COMPLETION_KIND_CLOSE,
        0,
        0,
        None,
    )
    assert completion.kind == uring_api.COMPLETION_KIND_CLOSE
    with pytest.raises(OSError) as excinfo:
        os.fstat(fd)
    assert excinfo.value.errno == errno.EBADF

def test_c_api_completion_result_is_none_for_pending_completion_when_available():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        buf = bytearray(5)
        with uring_api.Ring() as ring:
            pending = ring.prepare_recv(reader.fileno(), buf, 0, 247)

            assert client.completion_summary(pending) == (
                247,
                uring_api.COMPLETION_KIND_RECV,
                0,
                0,
                None,
            )

            writer.send(b"hello")
            completion = wait_one(ring, 1.0)

        assert completion is pending
        assert client.completion_summary(completion) == (
            247,
            uring_api.COMPLETION_KIND_RECV,
            5,
            0,
            5,
        )
    finally:
        reader.close()
        writer.close()

def test_c_api_statx_when_available():
    require_uring()

    client = build_c_api_client()
    token = 262
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        path = tmp.name
    try:
        with open(path, "wb") as handle:
            handle.write(b"hello")
        buf = bytearray(uring_api.STATX_BUFFER_SIZE)
        with uring_api.Ring() as ring:
            client.prepare_statx(ring, -100, path, 0, uring_api.STATX_SIZE, buf, token)
            completion = wait_one(ring, 1.0)

        assert completion is not None
        assert client.completion_summary(completion) == (
            token,
            uring_api.COMPLETION_KIND_STATX,
            0,
            0,
            None,
        )
        assert uring_api.statx_st_size(buf) == 5
    finally:
        os.unlink(path)

def test_c_api_statx_st_size_reads_buffer():
    client = build_c_api_client()
    buf = bytearray(uring_api.STATX_BUFFER_SIZE)
    buf[0:4] = uring_api.STATX_SIZE.to_bytes(4, "little")
    buf[uring_api.STATX_STX_SIZE_OFFSET : uring_api.STATX_STX_SIZE_OFFSET + 8] = (9).to_bytes(8, "little")
    assert client.statx_st_size(buf) == 9

def test_c_api_statx_fdsize_when_available():
    require_uring()

    client = build_c_api_client()
    token = 263
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        path = tmp.name
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT)
        try:
            assert os.write(fd, b"hello") == 5
            with uring_api.Ring() as ring:
                client.prepare_statx_fdsize(ring, fd, token)
                completion = wait_one(ring, 1.0)
            assert completion is not None
            assert client.completion_summary(completion) == (
                token,
                uring_api.COMPLETION_KIND_STATX_FDSIZE,
                0,
                0,
                5,
            )
        finally:
            os.close(fd)
    finally:
        os.unlink(path)

def test_c_api_openat_read_write_round_trip_when_available():
    require_uring()

    client = build_c_api_client()
    token = 261
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "openat-capi.txt")
        with uring_api.Ring() as ring:
            client.prepare_openat(ring, -100, path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644, token)
            open_completion = wait_one(ring, 1.0)
            assert open_completion is not None
            fd = open_completion.res
            assert fd >= 0

            client.prepare_write(ring, fd, 0, b"hello", token)
            write_completion = wait_one(ring, 1.0)
            buf = bytearray(5)
            client.prepare_read(ring, fd, 0, buf, token)
            read_completion = wait_one(ring, 1.0)
            client.prepare_close(ring, fd, token)
            close_completion = wait_one(ring, 1.0)

        assert client.completion_summary(open_completion) == (
            token,
            uring_api.COMPLETION_KIND_OPENAT,
            fd,
            0,
            fd,
        )
        assert write_completion is not None
        assert read_completion is not None
        assert close_completion is not None
        assert bytes(buf) == b"hello"



def test_c_api_close_nowait_when_available():
    require_uring()

    client = build_c_api_client()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fd = sock.detach()
    token = 262
    with uring_api.Ring() as ring:
        client.prepare_close_nowait(ring, fd)
        reader, writer = socket.socketpair()
        try:
            reader.setblocking(False)
            writer.setblocking(False)
            buf = bytearray(1)
            pending = ring.prepare_recv(reader.fileno(), buf, 0, token)
            writer.send(b"q")
            done = wait_one(ring, 1.0)
        finally:
            reader.close()
            writer.close()

    assert done is pending
    assert done.user_data == token
    assert done.res == 1
    with pytest.raises(OSError) as excinfo:
        os.fstat(fd)
    assert excinfo.value.errno == errno.EBADF


def test_c_api_file_read_write_operation_when_available():
    require_uring()

    client = build_c_api_client()
    token = 260
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        path = tmp.name
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT)
        try:
            with uring_api.Ring() as ring:
                client.prepare_write(ring, fd, 0, b"hello", token)
                write_completion = wait_one(ring, 1.0)
                buf = bytearray(5)
                client.prepare_read(ring, fd, 0, buf, token)
                read_completion = wait_one(ring, 1.0)

            assert write_completion is not None
            assert read_completion is not None
            assert client.completion_summary(write_completion) == (
                token,
                uring_api.COMPLETION_KIND_WRITE,
                5,
                0,
                5,
            )
            assert client.completion_summary(read_completion) == (
                token,
                uring_api.COMPLETION_KIND_READ,
                5,
                0,
                5,
            )
            assert bytes(buf) == b"hello"
        finally:
            os.close(fd)
    finally:
        os.unlink(path)


def test_c_api_construct_send_and_prepare():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        token = object()
        with uring_api.Ring() as ring:
            pending = client.construct_send(ring, writer.fileno(), b"capi", 0, token)
            assert pending.kind == uring_api.COMPLETION_KIND_SEND
            assert pending.user_data is token
            assert client.completion_prepared(pending) is False
            assert pending.prepared is False

            n = client.prepare(ring, pending)
            assert n == 1
            assert client.completion_prepared(pending) is True

            completion = wait_one(ring, 1.0)
            assert completion is pending
            assert completion.res == 4
            assert reader.recv(4) == b"capi"
    finally:
        reader.close()
        writer.close()


def test_c_api_construct_send_all_and_prepare():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        token = object()
        with uring_api.Ring() as ring:
            pending = client.construct_send_all(ring, writer.fileno(), b"capi-all", 0, token)
            assert pending.kind == uring_api.COMPLETION_KIND_SEND_ALL
            assert pending.user_data is token
            assert pending.prepared is False
            assert client.prepare(ring, pending) == 1
            assert pending.prepared is True
            completion = wait_one(ring, 1.0)
            assert completion is pending
            assert completion.res == 8
            assert reader.recv(8) == b"capi-all"
    finally:
        reader.close()
        writer.close()


def test_c_api_abort_queue_cancels_the_active_send_all():
    require_uring()

    client = build_c_api_client()
    reader, writer = connected_tcp_pair()
    reader.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    writer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
    fd = writer.detach()
    try:
        with uring_api.Ring(flags=0) as ring:
            pending = client.construct_send_all(ring, fd, b"x" * (256 * 1024), 0, object())
            queued = client.construct_send(ring, fd, b"more", 0, object())
            assert client.prepare(ring, [pending, queued]) == 2
            assert queued.prepared is False
            assert client.abort_queue(ring, queued) is True
            stranger = client.construct_send(ring, fd, b"z", 0, object())
            assert client.abort_queue(ring, stranger) is False
    finally:
        reader.close()
        try:
            os.close(fd)
        except OSError:
            pass


def test_c_api_prepare_close_on_busy_send_all_parks():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        with uring_api.Ring() as ring:
            send_all = client.construct_send_all(ring, writer.fileno(), b"hello", 0, object())
            close = client.construct_close(ring, writer.fileno(), object())
            assert client.prepare(ring, [send_all, close]) == 2
            assert client.completion_prepared(send_all) is True
            assert client.completion_prepared(close) is False
            assert close.prepared is False
            assert ring.pending_count() == 2
    finally:
        reader.close()
        writer.close()


def test_c_api_construct_recv_and_prepare():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        writer.send(b"capi")
        token = object()
        buf = bytearray(4)
        with uring_api.Ring() as ring:
            pending = client.construct_recv(ring, reader.fileno(), buf, 0, token)
            assert pending.kind == uring_api.COMPLETION_KIND_RECV
            assert pending.user_data is token
            assert client.completion_prepared(pending) is False

            n = client.prepare(ring, pending)
            assert n == 1
            assert client.completion_prepared(pending) is True

            completion = wait_one(ring, 1.0)
            assert completion is pending
            assert completion.res == 4
            assert bytes(buf) == b"capi"
    finally:
        reader.close()
        writer.close()


def test_c_api_arm_link_timeout_rejects_bad_timespec():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        buf = bytearray(4)
        with uring_api.Ring() as ring:
            pending = client.construct_recv(ring, reader.fileno(), buf, 0, object())
            client.arm_link_timeout(pending, 0, 0)
            assert pending.timeout == 0.0
            with pytest.raises(ValueError, match="timeout must be >= 0"):
                client.arm_link_timeout(pending, -1, 0)
            assert pending.timeout == 0.0
            with pytest.raises(ValueError, match="tv_nsec"):
                client.arm_link_timeout(pending, 0, 1_000_000_000)
            assert pending.timeout == 0.0
            send = client.construct_send(ring, writer.fileno(), b"capi", 0, object())
            client.arm_link_timeout(send, 1, 0)
            assert send.timeout == 1.0
            assert client.prepare(ring, pending) == 1
            with pytest.raises(ValueError, match="after prepare"):
                client.arm_link_timeout(pending, 1, 0)
    finally:
        reader.close()
        writer.close()


def test_c_api_arm_link_timeout_cancels_empty_recv():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        buf = bytearray(4)
        with uring_api.Ring() as ring:
            pending = client.construct_recv(ring, reader.fileno(), buf, 0, object())
            client.arm_link_timeout(pending, 0, 50_000_000)
            assert client.prepare(ring, pending) == 1
            assert ring.pending_count() == 2
            completion = wait_one(ring, 1.0)
            assert completion is pending
            assert completion.res in (-errno.ECANCELED, -errno.EINTR)
            deadline = time.monotonic() + 1.0
            while ring.pending_count() and time.monotonic() < deadline:
                assert not wait_batch(ring, 0.05)
            assert ring.pending_count() == 0
            assert buf == bytearray(4)
    finally:
        reader.close()
        writer.close()


def test_c_api_construct_read_write_and_prepare():
    require_uring()

    client = build_c_api_client()
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        path = tmp.name
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT)
        try:
            token = object()
            with uring_api.Ring() as ring:
                write = client.construct_write(ring, fd, 0, b"hello", token)
                assert write.kind == uring_api.COMPLETION_KIND_WRITE
                assert client.completion_prepared(write) is False
                assert client.prepare(ring, write) == 1
                assert wait_one(ring, 1.0) is write
                assert write.res == 5

                buf = bytearray(5)
                read = client.construct_read(ring, fd, 0, buf, token)
                assert read.kind == uring_api.COMPLETION_KIND_READ
                assert client.prepare(ring, read) == 1
                assert wait_one(ring, 1.0) is read
                assert read.res == 5
                assert bytes(buf) == b"hello"
        finally:
            os.close(fd)
    finally:
        os.unlink(path)


def test_c_api_construct_sendto_and_recvmsg():
    require_uring()

    client = build_c_api_client()
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        sender.setblocking(False)
        buf = bytearray(5)
        with uring_api.Ring() as ring:
            send = client.construct_sendto(ring, sender.fileno(), b"hello", receiver.getsockname(), 0, object())
            recv = client.construct_recvmsg(ring, receiver.fileno(), buf, 0, object())
            assert send.prepared is False
            assert recv.prepared is False
            assert client.prepare(ring, [send, recv]) == 2
            seen = []
            for _ in range(10):
                seen.extend(wait_batch(ring, 0.2))
                if send in seen and recv in seen:
                    break
            assert send in seen and recv in seen
            assert send.res == 5
            assert recv.res == 5
            assert bytes(buf) == b"hello"
    finally:
        sender.close()
        receiver.close()


def test_c_api_construct_cancel_of_unprepared_recv():
    require_uring()

    client = build_c_api_client()
    reader, writer = socket.socketpair()
    try:
        reader.setblocking(False)
        writer.setblocking(False)
        buf = bytearray(1)
        with uring_api.Ring() as ring:
            recv = ring.construct_recv(reader.fileno(), buf)
            cancel = client.construct_cancel(ring, recv, object())
            assert cancel.kind == uring_api.COMPLETION_KIND_CANCEL
            assert cancel.prepared is False
            assert client.prepare(ring, [recv, cancel]) == 2
            seen = []
            for _ in range(10):
                seen.extend(wait_batch(ring, 0.2))
                if recv in seen and cancel in seen:
                    break
            assert recv in seen and cancel in seen
            assert recv.res < 0
            assert -recv.res == errno.ECANCELED
    finally:
        reader.close()
        writer.close()


def test_c_api_completion_callback_is_delivered():
    require_uring()

    client = build_c_api_client()
    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        seen = []

        def on_recv(completion):
            seen.append(completion.user_data)
            assert completion.callback is on_recv

        buf = bytearray(4)
        with uring_api.Ring(flags=0) as ring:
            pending = client.construct_recv(ring, left.fileno(), buf, 0, "tok")
            assert client.completion_callback(pending) is None
            client.set_completion_callback(pending, on_recv)
            assert client.completion_callback(pending) is on_recv
            with pytest.raises(TypeError, match="callable"):
                client.set_completion_callback(pending, 1)
            assert client.completion_callback(pending) is on_recv
            client.set_completion_callback(pending, None)
            assert client.completion_callback(pending) is None
            client.set_completion_callback(pending, on_recv)
            assert client.prepare(ring, pending) == 1
            assert right.send(b"ping") == 4
            ring.wait(2.0)
        assert seen == ["tok"]
        assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_c_api_completion_c_callback_replaces_the_python_slot():
    require_uring()

    client = build_c_api_client()
    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        token_calls = []
        ring_seen = []
        sq_seen = []

        def token():
            token_calls.append(1)

        buf = bytearray(4)
        with uring_api.Ring(flags=0) as ring:
            pending = client.construct_recv(ring, left.fileno(), buf, 0, token)
            assert client.completion_has_c_callback(pending) is False
            ring.callback = ring_seen.append
            client.set_completion_c_callback(pending, sq_seen)
            assert client.completion_has_c_callback(pending) is True
            assert pending.callback is None
            assert client.completion_callback(pending) is None

            def on_recv(completion):
                sq_seen.append(("py", completion))

            client.set_completion_callback(pending, on_recv)
            assert client.completion_has_c_callback(pending) is False
            assert pending.callback is on_recv
            client.set_completion_c_callback(pending, sq_seen)
            assert pending.callback is None
            assert client.completion_has_c_callback(pending) is True
            assert client.prepare(ring, pending) == 1
            assert right.send(b"ping") == 4
            ring.wait(2.0)
        assert sq_seen == [pending]
        assert ring_seen == []
        assert token_calls == []
        assert pending.user_data is token
        assert bytes(buf) == b"ping"
    finally:
        left.close()
        right.close()


def test_c_api_clearing_the_native_callback_uses_the_ring_callback():
    require_uring()

    client = build_c_api_client()
    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        ring_seen = []
        sq_seen = []
        buf = bytearray(4)
        with uring_api.Ring(flags=0) as ring:
            pending = client.construct_recv(ring, left.fileno(), buf, 0, "tok")
            ring.callback = ring_seen.append
            client.set_completion_c_callback(pending, sq_seen)
            client.clear_completion_c_callback(pending)
            assert client.completion_has_c_callback(pending) is False
            assert pending.callback is None
            assert client.prepare(ring, pending) == 1
            assert right.send(b"ping") == 4
            ring.wait(2.0)
        assert sq_seen == []
        assert ring_seen == [pending]
    finally:
        left.close()
        right.close()


def test_c_api_native_callback_error_propagates():
    require_uring()

    client = build_c_api_client()
    left, right = socket.socketpair()
    try:
        left.setblocking(False)
        right.setblocking(False)
        buf = bytearray(4)
        with uring_api.Ring(flags=0) as ring:
            pending = client.construct_recv(ring, left.fileno(), buf, 0, None)
            client.set_completion_c_callback_fail(pending)
            assert client.completion_has_c_callback(pending) is True
            assert client.prepare(ring, pending) == 1
            assert right.send(b"ping") == 4
            with pytest.raises(ValueError, match="native completion callback failed"):
                ring.wait(2.0)
    finally:
        left.close()
        right.close()


def test_c_api_accept_multishot_shell_copies_the_native_callback():
    require_uring()
    if not uring_api.probe().get("IORING_ACCEPT_MULTISHOT"):
        pytest.skip("IORING_ACCEPT_MULTISHOT is not available")

    client = build_c_api_client()
    listener = socket.socket()
    peer = socket.socket()
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.setblocking(False)
        seen = []
        ring_seen = []
        with uring_api.Ring(flags=0) as ring:
            armed = ring.construct_accept_multishot(
                listener.fileno(), socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC, "tok"
            )
            client.set_completion_c_callback(armed, seen)
            ring.callback = ring_seen.append
            assert client.prepare(ring, armed) == 1
            peer.connect(listener.getsockname())
            ring.wait(2.0)
        assert seen
        assert seen[0] is not armed
        assert seen[0].user_data == "tok"
        assert client.completion_has_c_callback(seen[0]) is True
        assert ring_seen == []
        os.close(seen[0].result)
    finally:
        peer.close()
        listener.close()

