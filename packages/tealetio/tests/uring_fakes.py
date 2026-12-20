"""Shared io_uring fakes for tealetio proactor and streams tests."""

from __future__ import annotations

import errno
import os
import select
import socket
import struct
import threading
from types import SimpleNamespace
from collections.abc import Callable
from typing import Any, TypeVar

import pytest
import uring_api


class _FakeCompletion(SimpleNamespace):
    def take_user_data(self) -> object:
        user_data = self.user_data
        self.user_data = None
        return user_data


def _no_deliver_multi_suppresses(completion: SimpleNamespace) -> bool:
    """Silence only recv_multishot. Accept, poll, and oneshot stay queued."""

    if not getattr(completion, "no_deliver_multi", False):
        return False
    return getattr(completion, "kind", None) == uring_api.COMPLETION_KIND_RECV_MULTISHOT


def _pack_fake_statx_buffer(
    buf: bytearray | memoryview,
    *,
    size: int,
    mode: int = 0o100644,
    ino: int = 1,
    atime_sec: int = 0,
    mtime_sec: int = 0,
    ctime_sec: int = 0,
    dev_major: int = 1,
    dev_minor: int = 0,
    rdev_major: int = 0,
    rdev_minor: int = 0,
) -> None:
    view = memoryview(buf)
    mask = uring_api.STATX_BASIC_STATS
    struct.pack_into("<IIQ", view, 0, mask, 4096, 0)
    struct.pack_into("<IIIH", view, 16, 1, os.getuid(), os.getgid(), mode)
    struct.pack_into("<QQQ", view, 32, ino, size, (size + 511) // 512)
    struct.pack_into("<Q", view, 56, 0)
    struct.pack_into("<qi", view, 64, atime_sec, 0)
    struct.pack_into("<qi", view, 96, ctime_sec, 0)
    struct.pack_into("<qi", view, 112, mtime_sec, 0)
    struct.pack_into("<IIII", view, 128, rdev_major, rdev_minor, dev_major, dev_minor)


def _native_uring_extension_imported() -> bool:
    return getattr(uring_api, "_native_import_error", None) is None


def _is_oneshot_poll_many_user_data(user_data: object) -> bool:
    """True when ``user_data`` is emulated oneshot poll_many ``(handler, cb, extra)``."""

    if type(user_data) is not tuple or len(user_data) != 3:
        return False
    extra = user_data[2]
    if type(extra) is not tuple or not extra:
        return False
    holder = extra[0]
    return hasattr(holder, "completion") and hasattr(holder, "mask") and hasattr(holder, "fd")


def _user_data_handler_name(user_data: object) -> str | None:
    """Return the CQE shaper name from ``user_data = (handler, user_cb, extra)``."""

    if type(user_data) is tuple and user_data:
        return getattr(user_data[0], "__name__", None)
    return None


def _default_uring_capabilities(**overrides: bool) -> dict[str, bool]:
    capabilities = {
        "available": _native_uring_extension_imported(),
        "IORING_ACCEPT_MULTISHOT": True,
        "IORING_BUF_RING": True,
        "IORING_RECV_MULTISHOT": True,
        "IORING_POLL_MULTISHOT": True,
        "IORING_OP_SEND_ZC": True,
        "IORING_OP_SENDMSG_ZC": True,
        "IORING_OP_STATX": True,
        "IORING_OP_SOCKET": True,
        "IORING_RECVSEND_POLL_FIRST": True,
    }
    capabilities.update(overrides)
    return capabilities


def _patch_uring_capabilities(monkeypatch: pytest.MonkeyPatch, **overrides: bool) -> None:
    monkeypatch.setattr(
        uring_api,
        "probe",
        lambda *args, **kwargs: _default_uring_capabilities(**overrides),
    )


def _force_uring_multishot_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_uring_capabilities(monkeypatch)


def make_selector_proactor():
    from tealetio.proactor import SelectorProactor

    return SelectorProactor()


def make_threaded_selector_proactor():
    from tealetio.proactor import ThreadedSelectorProactor

    return ThreadedSelectorProactor()


def make_fake_uring_proactor():
    from tealetio.proactor import UringProactor

    return UringProactor(ring_factory=_FakeUringRing)


def make_fake_sync_uring_proactor():
    from tealetio.proactor import SyncUringProactor

    return SyncUringProactor(ring_factory=_FakeUringRing)


def make_native_uring_proactor():
    from tealetio.proactor import UringProactor

    return UringProactor()


def make_native_sync_uring_proactor():
    from tealetio.proactor import SyncUringProactor

    return SyncUringProactor()


PROACTOR_CONTRACT_FACTORIES: list[Any] = [
    pytest.param(make_selector_proactor, id="selector"),
    pytest.param(make_threaded_selector_proactor, id="threaded-selector"),
]
if uring_api.is_available():
    PROACTOR_CONTRACT_FACTORIES.append(pytest.param(make_native_uring_proactor, id="uring"))
    PROACTOR_CONTRACT_FACTORIES.append(pytest.param(make_native_sync_uring_proactor, id="uring-sync"))


def make_selector_scheduler():
    from tealetio.proactor import SelectorProactor, SyncProactorScheduler

    return SyncProactorScheduler(SelectorProactor)


def make_threaded_selector_scheduler():
    from tealetio.proactor import SyncProactorScheduler, ThreadedSelectorProactor

    return SyncProactorScheduler(ThreadedSelectorProactor)


def make_default_uring_scheduler():
    from tealetio.proactor import SyncProactorScheduler

    return SyncProactorScheduler()


SCHEDULER_INTEGRATION_FACTORIES: list[Any] = [
    pytest.param(make_selector_scheduler, id="selector"),
    pytest.param(make_threaded_selector_scheduler, id="threaded-selector"),
]
if uring_api.is_available():
    SCHEDULER_INTEGRATION_FACTORIES.append(pytest.param(make_default_uring_scheduler, id="uring"))


T = TypeVar("T")


def run_scheduler_task(scheduler: Any, func: Callable[[], T]) -> T:
    """Run ``func`` under ``scheduler`` with the main tealet factory installed.

    Matches ``Runner.run()``: IO waits park a scheduler-owned task, not the raw
    pytest main tealet.
    """
    return scheduler.run_until_complete(scheduler.spawn(func))


class _FakeBufGroup:
    def __init__(self, ring: "_FakeUringRing", buffer_size: int, buffer_count: int) -> None:
        self.ring = ring
        self.buffer_size = buffer_size
        self.buffer_count = buffer_count
        self.leased_count = 0
        self.inflight_count = 0

    def in_use(self) -> bool:
        return self.inflight_count != 0 or self.leased_count != 0

    def close(self) -> None:
        """No kernel ring. A cache returns this group with its own call."""

        return

    def note_chunk_released(self) -> None:
        if self.leased_count:
            self.leased_count -= 1


def _fake_multishot_recv_payload(data: bytes) -> memoryview:
    # Match native provided-buffer completions: buffer-protocol payload,
    # including EOF (res==0) as an empty view. Do not consult
    # uring_api.is_available(); TestUringProactor patches probe() to enable
    # multishot opcodes.
    if not data:
        return memoryview(b"")
    return memoryview(bytearray(data))


class _FakeUringRing:
    def __init__(self, entries: int, flags: int, cq_entries: int | None = None) -> None:
        self.entries = entries
        self.flags = flags
        self.fd = 99
        self.features = 123
        self.sq_entries = entries
        self.cq_entries = cq_entries if cq_entries is not None else entries * 2
        self.closed = False
        self.callback = None
        self.exception_handler = None
        self.nowait_error_handler = None
        self.submit_count = 0
        self.serve_count = 0
        self.stop_serving_count = 0
        self._serving = 0
        self._host_inside = 0
        self._stop_serving_event = threading.Event()
        self._wait_event = threading.Event()
        self._idle_event = threading.Event()
        self.break_count = 0
        self._driver_waiting_depth = 0
        self._driver_blocks = False
        self.completions: list[SimpleNamespace] = []
        self._cq_lock = threading.Lock()
        self.accepted_peers: list[socket.socket] = []
        self.submitted_recv: list[tuple[int, object, object]] = []
        self.recv_cqe_flags = 0
        self.submitted_recv_multishot: list[tuple[int, _FakeBufGroup, object]] = []
        self.buf_groups: list[_FakeBufGroup] = []
        self.submitted_recvmsg: list[tuple[int, object, object]] = []
        self.submitted_send: list[tuple[int, object, object]] = []
        self.submitted_send_all: list[tuple[int, object, object]] = []
        self.submitted_send_zc: list[tuple[int, object, object]] = []
        self.submitted_send_flags: list[int] = []
        self.submitted_sendto: list[tuple[int, object, object, object]] = []
        self.submitted_sendmsg_zc: list[tuple[int, object, object, object]] = []
        self.submitted_accept: list[tuple[int, object, int]] = []
        self.submitted_accept_multishot: list[tuple[int, object, int]] = []
        self.submitted_connect: list[tuple[int, object, object]] = []
        self.submitted_socket: list[tuple[int, int, int, int, object]] = []
        self.pending_connect_send: list[SimpleNamespace] = []
        self.submitted_cancel: list[object] = []
        self.submitted_shutdown: list[tuple[int, int, object]] = []
        self.submitted_close: list[tuple[int, object]] = []
        self.submitted_poll: list[tuple[int, int, object]] = []
        self.submitted_poll_multishot: list[tuple[int, int, object]] = []
        self.submitted_poll_remove: list[object] = []
        self.submitted_openat: list[tuple[int, str, int, int, object]] = []
        self.submitted_statx: list[tuple[int, str, int, int, object, object]] = []
        self.submitted_statx_fdsize: list[tuple[int, object]] = []
        self.submitted_read: list[tuple[int, object, int, object]] = []
        self.submitted_write: list[tuple[int, bytes, int, object]] = []
        self.open_fds: dict[int, bytes] = {}
        self.next_open_fd = 200
        self.pending_recv: list[SimpleNamespace] = []
        self.pending_recv_multishot: list[SimpleNamespace] = []
        self.pending_accept_multishot: list[SimpleNamespace] = []
        self.pending_poll_multishot: list[SimpleNamespace] = []
        self.pending_poll_oneshot: list[SimpleNamespace] = []
        self.pending_accept_oneshot: list[SimpleNamespace] = []
        self.pending_accept_recv: list[SimpleNamespace] = []
        self.pending_recv_oneshot: list[SimpleNamespace] = []
        self.submitted_recv_buf: list[tuple[int, _FakeBufGroup, object]] = []
        self.pending_recv_buf: list[SimpleNamespace] = []
        self.recv_multishot_sequence = 0
        self.poll_multishot_sequence = 0
        # Waitable in-flight count: +1 at prepare, -1 when the armed handle is
        # packaged to the delivery callback (same clock as Ring.pending_count()).
        self._pending_count = 0

    def submitted_stream_sends(self) -> list[tuple[int, object, object]]:
        return self.submitted_send_zc + self.submitted_send

    def _completion(
        self,
        user_data: object,
        kind: int = uring_api.COMPLETION_KIND_RECV,
        res: int = 0,
        flags: int = 0,
        result: object = None,
        sequence: int = 0,
        *,
        multishot: bool = False,
        prepared: bool = True,
    ) -> SimpleNamespace:
        """Build a Completion for a prepared SQE (no pre_submit hook)."""

        if prepared:
            self._note_armed()
        return _FakeCompletion(
            user_data=user_data,
            kind=kind,
            res=res,
            flags=flags,
            result=result,
            sequence=sequence,
            multishot=multishot,
            prepared=prepared,
            # sticky submit-time payload for MORE shells if tests inject
            # stragglers after a terminal leg already cleared ``user_data``
            _submit_user_data=user_data,
        )

    def pending_count(self) -> int:
        """In-flight armed Completions (matches ``Ring.pending_count()``)."""

        # strictly not necessary. kept for hygienic purposes, so the
        # read uses the same lock as the updates.
        with self._cq_lock:
            return self._pending_count

    def _note_armed(self) -> None:
        with self._cq_lock:
            self._pending_count += 1

    def _package_armed(self, completion: SimpleNamespace) -> None:
        """Drop the in-flight count when an armed handle is packaged to a callback."""

        if not getattr(completion, "prepared", False):
            return
        with self._cq_lock:
            if not completion.prepared:
                return
            assert self._pending_count > 0
            self._pending_count -= 1
            completion.prepared = False

    def _shell_completion(
        self,
        user_data: object,
        kind: int,
        *,
        res: int = 0,
        flags: int = 0,
        result: object = None,
        sequence: int = 0,
        multishot: bool = True,
    ) -> SimpleNamespace:
        """Multishot MORE delivery shell: copies ``user_data``, no reverse re-arm.

        Matches ``UringApiCompletion_new_multishot_delivered_shell``: intermediate
        legs do not re-arm reverse links; the submitted handle stays pending.
        """

        return _FakeCompletion(
            user_data=user_data,
            kind=kind,
            res=res,
            flags=flags,
            result=result,
            sequence=sequence,
            multishot=multishot,
        )

    def _multishot_leg(
        self,
        pending: SimpleNamespace,
        *,
        res: int,
        flags: int,
        result: object,
        sequence: int,
        kind: int | None = None,
    ) -> SimpleNamespace:
        """MORE → shell with copied user_data; !MORE → complete the armed handle."""

        if kind is None:
            kind = pending.kind
        if flags & uring_api.IORING_CQE_F_MORE:
            # Prefer live user_data; fall back to submit snapshot so out-of-order
            # complete_* after terminal (nerfed parent) still yields an armed handle.
            shell_ud = pending.user_data
            if shell_ud is None:
                shell_ud = getattr(pending, "_submit_user_data", None)
            return self._shell_completion(
                shell_ud,
                kind,
                res=res,
                flags=flags,
                result=result,
                sequence=sequence,
                multishot=True,
            )
        # terminal: deliver the original armed Completion (cancel / EOF / !MORE)
        pending.res = res
        pending.flags = flags
        pending.result = result
        pending.sequence = sequence
        return pending

    def close(self) -> None:
        self.stop_serving()
        for peer in self.accepted_peers:
            peer.close()
        self.accepted_peers.clear()
        self.closed = True

    def serve_completions(self) -> None:
        """Worker loop: deliver queued CQEs (never called from submit)."""

        if self.closed:
            raise RuntimeError("ring is closed")
        # free-threaded: += is a lost-update race without the GIL
        with self._cq_lock:
            self.serve_count += 1
            self._serving += 1
        try:
            while not self._stop_serving_event.is_set():
                completion = self._pop_completion()
                if completion is not None:
                    self._invoke_callback(completion)
                    continue
                # park until submit queues a CQE or stop is requested
                self._wait_event.wait(timeout=0.05)
                self._wait_event.clear()
        finally:
            with self._cq_lock:
                self._serving -= 1

    @property
    def running(self) -> bool:
        """True while ``wait()`` or ``serve_completions()`` is inside."""

        # one snapshot: a split read can miss a wait already inside
        with self._cq_lock:
            return self._serving > 0 or self._host_inside > 0

    @property
    def server_count(self) -> int:
        return self._serving

    def stop_serving(self) -> None:
        self._stop_serving_event.set()
        # wake park so workers observe stop without waiting out the timeout
        self._wait_event.set()
        self.stop_serving_count += 1

    def reset_serving(self) -> None:
        with self._cq_lock:
            if self._serving:
                raise RuntimeError("completion service is active")
            self._stop_serving_event.clear()

    def break_wait(self) -> None:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.break_count += 1
        self._wait_event.set()
        self._idle_event.set()

    def note_driver_waiting(self, waiting: bool) -> None:
        """Match ``Ring.note_driver_waiting``: depth plus a sticky block latch."""

        if waiting:
            self._driver_waiting_depth += 1
            self._driver_blocks = True
            return
        if self._driver_waiting_depth <= 0:
            raise ValueError("note_driver_waiting(False) without a matching True")
        self._driver_waiting_depth -= 1

    @property
    def driver_waiting(self) -> bool:
        return self._driver_waiting_depth > 0

    @property
    def driver_blocks(self) -> bool:
        return self._driver_blocks

    def submit(self) -> int:
        """Flush prepared SQEs (no-op for fakes that arm work at prepare_*)."""

        if self.closed:
            raise RuntimeError("ring is closed")
        self.submit_count += 1
        return 0

    def _recv_buffer_for_entry(self, entry: object) -> memoryview:
        """Return the recv buffer for a oneshot entry.

        Oneshot recv_many may re-submit the same entry with the same reused
        buffer; distinct buffers for one entry indicate a fake-ring setup bug.
        """
        matches = [buf for _fd, buf, user_data in self.submitted_recv if user_data is entry]
        if not matches:
            raise RuntimeError("recv buffer not found for entry")
        distinct_buffers = {id(buf) for buf in matches}
        if len(distinct_buffers) > 1:
            raise RuntimeError("multiple distinct recv buffers found for entry")
        return memoryview(matches[-1])

    def construct_recv(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_RECV,
            res=0,
            result=0,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_buf = buf
        completion._construct_flags = flags
        return completion

    def _arm_constructed_recv(self, completion: SimpleNamespace) -> None:
        fd = completion._construct_fd
        buf = completion._construct_buf
        user_data = completion.user_data
        view = memoryview(buf)
        self.submitted_recv.append((fd, buf, user_data))
        handler_name = _user_data_handler_name(user_data)
        if handler_name in ("_recv_oneshot_cqe", "_recv_many_cqe"):
            completion.res = 0
            completion.result = 0
            self.pending_recv_oneshot.append(completion)
            return
        payload = b"world" if handler_name == "_res_cqe" else b"hello"
        if len(view) >= len(payload):
            view[: len(payload)] = payload
        completion.res = len(payload)
        completion.result = len(payload)
        completion.flags = self.recv_cqe_flags
        # Inline deliver; do not retain pending_recv (would pin user_data / freelist).
        self._queue_completion(completion)

    def prepare_recv(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        completion = self.construct_recv(fd, buf, flags, user_data)
        self.prepare(completion)
        return completion

    def complete_recv_oneshot(self, data: bytes) -> None:
        completion = self.pending_recv_oneshot.pop(0)
        entry = completion.user_data
        view = self._recv_buffer_for_entry(entry)
        if data:
            view[: len(data)] = data
            completion.res = len(data)
            completion.result = len(data)
        else:
            completion.res = 0
            completion.result = 0
        self._deliver(completion)

    def construct_recv_buf(
        self,
        fd: int,
        buf_group: _FakeBufGroup,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_RECV_BUF,
            res=0,
            result=0,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_buf_group = buf_group
        completion._construct_flags = flags
        return completion

    def _arm_constructed_recv_buf(self, completion: SimpleNamespace) -> None:
        self.submitted_recv_buf.append(
            (completion._construct_fd, completion._construct_buf_group, completion.user_data)
        )
        completion.res = 0
        completion.result = 0
        self.pending_recv_buf.append(completion)

    def prepare_recv_buf(
        self,
        fd: int,
        buf_group: _FakeBufGroup,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        completion = self.construct_recv_buf(fd, buf_group, flags, user_data)
        self.prepare(completion)
        return completion

    def complete_recv_buf(self, data: bytes) -> None:
        completion = self.pending_recv_buf.pop(0)
        _, buf_group, _ = self.submitted_recv_buf[-1]
        if data:
            buf_group.leased_count += 1
            completion.res = len(data)
        else:
            completion.res = 0
        completion.result = _fake_multishot_recv_payload(data)
        self._deliver(completion)

    def create_buf_group(self, buffer_size: int, buffer_count: int) -> _FakeBufGroup:
        if self.closed:
            raise RuntimeError("ring is closed")
        buf_group = _FakeBufGroup(self, buffer_size, buffer_count)
        self.buf_groups.append(buf_group)
        return buf_group

    def construct_recv_multishot(
        self,
        fd: int,
        buf_group: _FakeBufGroup,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_RECV_MULTISHOT,
            multishot=True,
            sequence=base_sequence,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_buf_group = buf_group
        completion._construct_flags = flags
        return completion

    def _arm_constructed_recv_multishot(self, completion: SimpleNamespace) -> None:
        self.submitted_recv_multishot.append(
            (completion._construct_fd, completion._construct_buf_group, completion.user_data)
        )
        # request-relative CQE ordinal; stream index is completion.sequence
        self.recv_multishot_sequence = 0
        self.pending_recv_multishot.append(completion)

    def prepare_recv_multishot(
        self,
        fd: int,
        buf_group: _FakeBufGroup,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        completion = self.construct_recv_multishot(fd, buf_group, flags, user_data)
        self.prepare(completion)
        return completion

    def _recv_multishot_leg_sequence(self, pending: SimpleNamespace, sequence: int | None) -> int:
        """Map a request-relative CQE ordinal onto the seeded stream index."""

        if sequence is None:
            sequence = self.recv_multishot_sequence
            self.recv_multishot_sequence += 1
        return sequence

    def _recv_multishot_delivery(
        self,
        pending: SimpleNamespace,
        *,
        res: int,
        flags: int,
        result: object,
        leg_sequence: int,
    ) -> SimpleNamespace:
        if not hasattr(pending, "_sequence_base"):
            pending._sequence_base = pending.sequence
        sequence = pending._sequence_base + leg_sequence
        # parent sequence tracks next leg (staging bumps on every CQE)
        pending.sequence = sequence + 1
        return self._multishot_leg(
            pending,
            res=res,
            flags=flags,
            result=result,
            sequence=sequence,
            kind=uring_api.COMPLETION_KIND_RECV_MULTISHOT,
        )

    def complete_recv_multishot_error(self, err: int, *, sequence: int | None = None) -> None:
        pending = self.pending_recv_multishot[-1]
        sequence = self._recv_multishot_leg_sequence(pending, sequence)
        completion = self._recv_multishot_delivery(
            pending,
            res=err,
            flags=0,
            result=None,
            leg_sequence=sequence,
        )
        self._deliver(completion)

    def complete_recv_multishot_enobufs(self, *, sequence: int | None = None) -> None:
        pending = self.pending_recv_multishot[-1]
        _, buf_group, _ = self.submitted_recv_multishot[-1]
        buf_group.leased_count = buf_group.buffer_count
        sequence = self._recv_multishot_leg_sequence(pending, sequence)
        completion = self._recv_multishot_delivery(
            pending,
            res=-errno.ENOBUFS,
            flags=0,
            result=None,
            leg_sequence=sequence,
        )
        self._deliver(completion)

    def complete_recv_multishot(
        self, data: bytes, *, more: bool = True, nonempty: bool = False, sequence: int | None = None
    ) -> None:
        pending = self.pending_recv_multishot[-1]
        _, buf_group, _ = self.submitted_recv_multishot[-1]
        sequence = self._recv_multishot_leg_sequence(pending, sequence)
        if data:
            buf_group.leased_count += 1
            res = len(data)
        else:
            res = 0
        payload = _fake_multishot_recv_payload(data)
        flags = uring_api.IORING_CQE_F_MORE if more else 0
        if nonempty:
            flags |= uring_api.IORING_CQE_F_SOCK_NONEMPTY
        completion = self._recv_multishot_delivery(
            pending,
            res=res,
            flags=flags,
            result=payload,
            leg_sequence=sequence,
        )
        self._deliver(completion)

    def construct_send(self, fd: int, data: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(data)
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SEND,
            res=len(payload),
            result=len(payload),
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_data = data
        completion._construct_flags = flags
        return completion

    def construct_send_all(self, fd: int, data: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(data)
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SEND_ALL,
            res=len(payload),
            result=len(payload),
            prepared=False,
        )
        completion.skip_success = False
        completion.skip_all = False
        completion._construct_fd = fd
        completion._construct_data = data
        completion._construct_flags = flags
        return completion

    def construct_close(
        self, fd: int, user_data: object = None, callback: object = None, *, abortive: bool = False
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_CLOSE,
            res=0,
            result=None,
            prepared=False,
        )
        completion.skip_success = callback is False
        completion.skip_all = callback is False
        if callback is not None and callback is not False:
            completion.callback = callback
        completion._construct_fd = fd
        completion._construct_abortive = abortive
        return completion

    def construct_send_zc(
        self, fd: int, data: Any, flags: int = 0, zc_flags: int = 0, user_data: object = None
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(data)
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SEND_ZC,
            res=len(payload),
            result=len(payload),
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_data = data
        completion._construct_flags = flags
        return completion

    def prepare(self, completions: Any) -> int:
        if self.closed:
            raise RuntimeError("ring is closed")
        items = completions if isinstance(completions, (list, tuple)) else (completions,)
        for completion in items:
            if getattr(completion, "prepared", False):
                raise ValueError("completion is already prepared")
            kind = getattr(completion, "kind", None)
            skip_all = getattr(completion, "skip_all", False)
            skip_success = getattr(completion, "skip_success", False)
            if kind == uring_api.COMPLETION_KIND_CLOSE and skip_all:
                completion.prepared = True
                self.prepare_close_nowait(completion._construct_fd)
                continue
            completion.prepared = True
            self._note_armed()
            if kind == uring_api.COMPLETION_KIND_ACCEPT:
                if getattr(completion, "multishot", False):
                    self._arm_constructed_accept_multishot(completion)
                else:
                    self._arm_constructed_accept(completion)
            elif kind == uring_api.COMPLETION_KIND_RECV_MULTISHOT:
                self._arm_constructed_recv_multishot(completion)
            elif kind == uring_api.COMPLETION_KIND_RECV_BUF:
                self._arm_constructed_recv_buf(completion)
            elif kind == uring_api.COMPLETION_KIND_RECV:
                self._arm_constructed_recv(completion)
            elif kind == uring_api.COMPLETION_KIND_POLL_MULTISHOT:
                self._arm_constructed_poll_multishot(completion)
            elif kind in (
                uring_api.COMPLETION_KIND_SEND,
                uring_api.COMPLETION_KIND_SEND_ALL,
                uring_api.COMPLETION_KIND_SEND_ZC,
            ):
                # Count first, then queue — same order as the real ring (inc at
                # prepare, before a worker can package the CQE). skip_all /
                # skip_success omit successful delivery (fake sends always
                # succeed) so tests are not stuck on pending_count.
                self._arm_constructed_send(completion, deliver=not skip_all and not skip_success)
            else:
                raise ValueError("prepare() does not accept this constructed completion kind")
        return len(items)

    def _arm_constructed_send(self, completion: SimpleNamespace, *, deliver: bool = True) -> None:
        fd = completion._construct_fd
        data = completion._construct_data
        user_data = completion.user_data
        flags = getattr(completion, "_construct_flags", 0)
        self.submitted_send_flags.append(flags)
        if completion.kind == uring_api.COMPLETION_KIND_SEND_ZC:
            self.submitted_send_zc.append((fd, data, user_data))
        else:
            self.submitted_send.append((fd, data, user_data))
            if completion.kind == uring_api.COMPLETION_KIND_SEND_ALL:
                self.submitted_send_all.append((fd, data, user_data))
        if self._defer_stream_send_completion(user_data, fd):
            self.pending_connect_send.append(completion)
            return
        if deliver:
            self._queue_completion(completion)
            return
        self._package_armed(completion)

    def prepare_send(self, fd: int, data: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        completion = self.construct_send(fd, data, flags, user_data)
        self.prepare(completion)
        return completion

    def _defer_stream_send_completion(self, user_data: object, fd: int) -> bool:
        """Test-only: hold stream send CQEs so tests can drive them manually.

        Defers when a connect was already submitted on the same fd. Heuristic
        is intentionally narrow to connect+send scenarios; reset fake ring
        state between tests if fd reuse causes unexpected deferral.
        """
        if _user_data_handler_name(user_data) == "_send_all_cqe":
            for connect_fd, _, _ in self.submitted_connect:
                if connect_fd == fd:
                    return True
            # AF_UNIX connect is synchronous; create→connect→send still defers here.
            last_fd = getattr(self, "last_socket_fd", None)
            if last_fd is not None and last_fd == fd and self.submitted_socket:
                return True
        return False

    def complete_connect_send(self, nbytes: int | None = None) -> None:
        completion = self.pending_connect_send.pop(0)
        if nbytes is not None:
            completion.res = nbytes
            completion.result = nbytes
        self._deliver(completion)

    def prepare_recvmsg(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        del flags
        payload = b"again" if _user_data_handler_name(user_data) == "_recvfrom_cqe" else b"hello"
        memoryview(buf)[: len(payload)] = payload
        self.submitted_recvmsg.append((fd, buf, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_RECVMSG,
            res=len(payload),
            result=("127.0.0.1", 54321),
        )
        self._queue_completion(completion)
        return completion

    def prepare_sendto(
        self, fd: int, data: Any, address: Any, flags: int = 0, user_data: object = None
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(data)
        self.submitted_sendto.append((fd, data, address, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SENDTO,
            res=len(payload),
            result=len(payload),
        )
        self._queue_completion(completion)
        return completion

    def prepare_send_zc(
        self, fd: int, data: Any, flags: int = 0, zc_flags: int = 0, user_data: object = None
    ) -> SimpleNamespace:
        completion = self.construct_send_zc(fd, data, flags, zc_flags, user_data)
        self.prepare(completion)
        return completion

    def prepare_sendmsg_zc(
        self, fd: int, data: Any, address: Any, flags: int = 0, user_data: object = None
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(data)
        self.submitted_sendmsg_zc.append((fd, data, address, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SENDMSG_ZC,
            res=len(payload),
            result=len(payload),
        )
        self._queue_completion(completion)
        return completion

    def construct_accept(self, fd: int, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_ACCEPT,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_flags = flags
        return completion

    def _arm_constructed_accept(self, completion: SimpleNamespace) -> None:
        fd = completion._construct_fd
        flags = completion._construct_flags
        user_data = completion.user_data
        conn, peer = socket.socketpair()
        self.accepted_peers.append(peer)
        self.submitted_accept.append((fd, user_data, flags))
        accepted_fd = conn.detach()
        completion.res = accepted_fd
        completion.result = accepted_fd
        handler_name = _user_data_handler_name(user_data)
        if handler_name in ("_accept_many_oneshot_cqe", "_accept_many_cqe"):
            self.pending_accept_oneshot.append(completion)
            return
        self._queue_completion(completion)

    def prepare_accept(self, fd: int, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        completion = self.construct_accept(fd, flags, user_data)
        self.prepare(completion)
        return completion

    def complete_accept_oneshot(self) -> None:
        completion = self.pending_accept_oneshot.pop(0)
        self._deliver(completion)

    def complete_accept_recv(self, data: bytes) -> None:
        completion = self.pending_accept_recv.pop(0)
        entry = completion.user_data
        view = self._recv_buffer_for_entry(entry)
        if data:
            view[: len(data)] = data
            completion.res = len(data)
            completion.result = len(data)
        else:
            completion.res = 0
            completion.result = 0
        self._deliver(completion)

    def complete_accept_recv_error(self, err: int) -> None:
        completion = self.pending_accept_recv.pop(0)
        completion.res = err
        completion.result = err
        self._deliver(completion)

    def construct_accept_multishot(
        self,
        fd: int,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_ACCEPT,
            multishot=True,
            sequence=base_sequence,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_flags = flags
        return completion

    def _arm_constructed_accept_multishot(self, completion: SimpleNamespace) -> None:
        self.submitted_accept_multishot.append(
            (completion._construct_fd, completion.user_data, completion._construct_flags)
        )
        self.pending_accept_multishot.append(completion)

    def prepare_accept_multishot(
        self,
        fd: int,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        completion = self.construct_accept_multishot(fd, flags, user_data)
        self.prepare(completion)
        return completion

    def complete_accept_multishot(
        self,
        _address: object = "peer",
        *,
        more: bool = True,
        sequence: int | None = None,
    ) -> None:
        pending = self.pending_accept_multishot[-1]
        if sequence is None:
            sequence = pending.sequence
            pending.sequence = sequence + 1
        conn, peer = socket.socketpair()
        self.accepted_peers.append(peer)
        accepted_fd = conn.detach()
        completion = self._multishot_leg(
            pending,
            res=accepted_fd,
            flags=uring_api.IORING_CQE_F_MORE if more else 0,
            result=accepted_fd,
            sequence=sequence,
            kind=uring_api.COMPLETION_KIND_ACCEPT,
        )
        self._deliver(completion)

    def prepare_socket(
        self,
        domain: int,
        type: int,
        protocol: int = 0,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        sock = socket.socket(domain, type, protocol)
        fd = sock.detach()
        self.submitted_socket.append((domain, type, protocol, flags, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SOCKET,
            res=fd,
            result=fd,
        )
        self._queue_completion(completion)
        return completion

    def prepare_connect(self, fd: int, address: Any, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_connect.append((fd, address, user_data))
        completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_CONNECT, res=0, result=None)
        self._queue_completion(completion)
        return completion

    def _drop_deferred_pending(self, completion: SimpleNamespace) -> None:
        """Remove oneshot deferred handles so cancel cannot double-deliver them.

        Multishot pendings keep the armed parent for ``complete_*`` shell legs.
        """

        for name in (
            "pending_connect_send",
            "pending_recv",
            "pending_poll_oneshot",
            "pending_accept_oneshot",
            "pending_accept_recv",
            "pending_recv_oneshot",
            "pending_recv_buf",
            "pending_socket",
            "pending_connect",
            "pending_cancel_target",
        ):
            pending = getattr(self, name, None)
            if not pending:
                continue
            try:
                pending.remove(completion)
            except ValueError:
                pass

    def prepare_cancel(
        self, completion: SimpleNamespace, user_data: object = None, *, no_deliver_multi: bool = False
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_cancel.append(completion)
        if no_deliver_multi:
            completion.no_deliver_multi = True
        if user_data is None:
            user_data = completion
        cancel_completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_CANCEL, res=0, result=None)
        cancel_completion.cancel_target = completion
        # Terminal CQE for the cancel target is the armed handle itself (not a
        # shell, no pre_submit). Continuous poll_many drives its own oneshot CQE.
        # If user_data is already None, delivery already nerfed this handle —
        # real io_uring will not post another target CQE for a finished SQE.
        target_entry = completion.user_data
        if target_entry is None:
            self._queue_completion(cancel_completion)
            return cancel_completion
        # emulated oneshot poll_many keeps the poll CQE pending; stop drives
        # complete_poll_oneshot to clear the abandon sentinel.
        if not _is_oneshot_poll_many_user_data(target_entry):
            completion.res = -errno.ECANCELED
            completion.flags = 0
            completion.result = None
            # Do not leave the handle on a deferred complete_* list (double-deliver).
            self._drop_deferred_pending(completion)
            # no_deliver_multi still completes the handle. only recv_multishot
            # is left unqueued.
            if not _no_deliver_multi_suppresses(completion):
                self._queue_completion(completion)
        self._queue_completion(cancel_completion)
        return cancel_completion

    def prepare_cancel_nowait(self, completion: SimpleNamespace, *, no_deliver_multi: bool = False) -> None:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_cancel.append(completion)
        if no_deliver_multi:
            completion.no_deliver_multi = True
        target_entry = completion.user_data
        if target_entry is None:
            return
        if not _is_oneshot_poll_many_user_data(target_entry):
            completion.res = -errno.ECANCELED
            completion.flags = 0
            completion.result = None
            self._drop_deferred_pending(completion)
            if not _no_deliver_multi_suppresses(completion):
                self._queue_completion(completion)

    def prepare_shutdown(self, fd: int, how: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_shutdown.append((fd, how, user_data))
        wrapper = socket.socket(fileno=fd)
        try:
            wrapper.shutdown(how)
        except OSError:
            pass
        finally:
            wrapper.detach()
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SHUTDOWN,
            res=0,
            result=None,
        )
        self._queue_completion(completion)
        return completion

    def prepare_close(self, fd: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_close.append((fd, user_data))
        try:
            os.close(fd)
        except OSError:
            pass
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_CLOSE,
            res=0,
            result=None,
        )
        self._queue_completion(completion)
        return completion

    def prepare_close_nowait(self, fd: int) -> None:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_close.append((fd, None))
        try:
            os.close(fd)
        except OSError:
            pass

    def prepare_shutdown_nowait(self, fd: int, how: int) -> None:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_shutdown.append((fd, how, None))
        wrapper = socket.socket(fileno=fd)
        try:
            wrapper.shutdown(how)
        except OSError:
            pass
        finally:
            wrapper.detach()

    def prepare_poll(self, fd: int, mask: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_poll.append((fd, mask, user_data))
        completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_POLL, res=mask, result=mask)
        if _is_oneshot_poll_many_user_data(user_data):
            self.pending_poll_oneshot.append(completion)
            return completion
        self._queue_completion(completion)
        return completion

    def complete_poll_oneshot(self, res: int = select.POLLIN) -> None:
        completion = self.pending_poll_oneshot.pop(0)
        completion.res = res
        completion.result = res
        self._deliver(completion)

    def construct_poll_multishot(
        self, fd: int, mask: int, user_data: object = None, base_sequence: int = 0
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_POLL_MULTISHOT,
            multishot=True,
            sequence=base_sequence,
            prepared=False,
        )
        completion._construct_fd = fd
        completion._construct_mask = mask
        return completion

    def _arm_constructed_poll_multishot(self, completion: SimpleNamespace) -> None:
        self.submitted_poll_multishot.append(
            (completion._construct_fd, completion._construct_mask, completion.user_data)
        )
        self.poll_multishot_sequence = 0
        self.pending_poll_multishot.append(completion)

    def prepare_poll_multishot(self, fd: int, mask: int, user_data: object = None) -> SimpleNamespace:
        completion = self.construct_poll_multishot(fd, mask, user_data)
        self.prepare(completion)
        return completion

    def complete_poll_multishot(
        self,
        res: int = select.POLLIN,
        *,
        more: bool = True,
        sequence: int | None = None,
    ) -> None:
        pending = self.pending_poll_multishot[-1]
        if sequence is None:
            sequence = getattr(self, "poll_multishot_sequence", 0)
            self.poll_multishot_sequence = sequence + 1
        else:
            self.poll_multishot_sequence = sequence + 1
        completion = self._multishot_leg(
            pending,
            res=res,
            flags=uring_api.IORING_CQE_F_MORE if more else 0,
            result=res,
            sequence=sequence,
            kind=uring_api.COMPLETION_KIND_POLL_MULTISHOT,
        )
        self._deliver(completion)

    def prepare_poll_remove(self, completion: SimpleNamespace, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_poll_remove.append(completion)
        if user_data is None:
            user_data = completion
        remove_completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_POLL_REMOVE, res=0)
        remove_completion.cancel_target = completion
        # terminal !MORE on the armed multishot handle, then POLL_REMOVE ack
        sequence = int(getattr(completion, "sequence", 0) or 0)
        next_seq = getattr(self, "poll_multishot_sequence", None)
        if next_seq is not None:
            sequence = int(next_seq)
            self.poll_multishot_sequence = sequence + 1
        canceled = self._multishot_leg(
            completion,
            res=-errno.ECANCELED,
            flags=0,
            result=None,
            sequence=sequence,
        )
        self._queue_completion(canceled)
        self._queue_completion(remove_completion)
        return remove_completion

    def prepare_statx(
        self,
        dfd: int,
        path: str,
        flags: int,
        mask: int,
        buf: Any,
        user_data: object = None,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_statx.append((dfd, path, flags, mask, buf, user_data))
        size = len(self.open_fds.get(dfd, b""))
        _pack_fake_statx_buffer(buf, size=size)
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_STATX,
            res=0,
            result=0,
        )
        self._queue_completion(completion)
        return completion

    def prepare_statx_fdsize(self, fd: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_statx_fdsize.append((fd, user_data))
        size = len(self.open_fds.get(fd, b""))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_STATX_FDSIZE,
            res=0,
            result=size,
        )
        self._queue_completion(completion)
        return completion

    def prepare_openat(
        self,
        dfd: int,
        path: str,
        flags: int,
        mode: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_openat.append((dfd, path, flags, mode, user_data))
        fd = self.next_open_fd
        self.next_open_fd += 1
        self.open_fds[fd] = b""
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_OPENAT,
            res=fd,
            result=fd,
        )
        self._queue_completion(completion)
        return completion

    def prepare_write(self, fd: int, data: Any, offset: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        payload = bytes(memoryview(data))
        self.submitted_write.append((fd, payload, offset, user_data))
        existing = self.open_fds.get(fd, b"")
        if offset == len(existing):
            updated = existing + payload
        else:
            buf = bytearray(existing)
            end = offset + len(payload)
            if end > len(buf):
                buf.extend(b"\x00" * (end - len(buf)))
            buf[offset:end] = payload
            updated = bytes(buf)
        self.open_fds[fd] = updated
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_WRITE,
            res=len(payload),
            result=len(payload),
        )
        self._queue_completion(completion)
        return completion

    def prepare_read(self, fd: int, buf: Any, offset: int, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_read.append((fd, buf, offset, user_data))
        view = memoryview(buf)
        payload = self.open_fds.get(fd, b"hello")[offset:]
        nbytes = min(len(view), len(payload))
        if nbytes:
            view[:nbytes] = payload[:nbytes]
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_READ,
            res=nbytes,
            result=nbytes,
        )
        self._queue_completion(completion)
        return completion

    def wait(self, timeout: float | None = None) -> list[SimpleNamespace] | None:
        """Harvest queued completions, or park while the driver is marked waiting.

        With no service thread and a callback: deliver each CQE and return
        None. Without a callback: return a list. ``note_driver_waiting(True)``
        is the threaded host: park until ``break_wait`` and leave the queue
        for ``serve_completions``.
        """

        if self.closed:
            raise RuntimeError("ring is closed")
        with self._cq_lock:
            self._host_inside += 1
        try:
            return self._wait_body(timeout)
        finally:
            with self._cq_lock:
                self._host_inside -= 1

    def _wait_body(self, timeout: float | None) -> list[SimpleNamespace] | None:
        if self.driver_waiting:
            if timeout != 0:
                self._driver_blocks = True
            if timeout == 0:
                self._idle_event.clear()
                return None
            if self._idle_event.wait(timeout=timeout):
                self._idle_event.clear()
            return None
        batch: list[SimpleNamespace]
        completion = self._pop_completion()
        if completion is not None:
            batch = [completion]
        elif timeout == 0:
            batch = []
        else:
            self._wait_event.clear()
            if timeout is None:
                self._wait_event.wait()
            else:
                self._wait_event.wait(timeout)
            completion = self._pop_completion()
            batch = [completion] if completion is not None else []
        if self.callback is not None:
            for item in batch:
                self._invoke_callback(item)
            return None
        return batch

    def _pop_completion(self) -> SimpleNamespace | None:
        with self._cq_lock:
            if not self.completions:
                return None
            return self.completions.pop(0)

    def _queue_completion(self, completion: SimpleNamespace) -> None:
        """Submit step: CQE is ready. Never invoke the delivery callback."""

        with self._cq_lock:
            self.completions.append(completion)
        self._wait_event.set()

    def deliver_queued(self) -> int:
        """Second step: deliver all currently queued CQEs on this thread.

        Used by tests after submit/cancel when they need deterministic delivery
        without waiting on serve workers. Real rings separate submit from wait;
        this matches that split for the fake.
        """

        n = 0
        while True:
            completion = self._pop_completion()
            if completion is None:
                break
            if self.callback is not None:
                self._invoke_callback(completion)
            n += 1
        return n

    def _invoke_callback(self, completion: SimpleNamespace) -> None:
        assert self.callback is not None
        # Package before the callback so the count matches real-ring
        # package_ready_completion (dec, then Python complete handler).
        self._package_armed(completion)
        try:
            self.callback(completion)
        except BaseException as exc:
            handler = self.exception_handler
            if handler is None:
                raise
            handler(
                {
                    "message": "Exception in delivery callback",
                    "exception": exc,
                    "ring": self,
                    "completion": completion,
                }
            )

    def _deliver(self, completion: SimpleNamespace) -> None:
        """Second step (complete_* / explicit): invoke callback, else queue for wait."""

        if self.callback is not None:
            self._invoke_callback(completion)
        else:
            self._queue_completion(completion)


class _FailingConnectUringRing(_FakeUringRing):
    def prepare_connect(self, fd: int, address: Any, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_connect.append((fd, address, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_CONNECT,
            res=-errno.ECONNREFUSED,
            result=None,
        )
        self._queue_completion(completion)
        return completion


class _DeferredConnectUringRing(_FakeUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.pending_connect: list[SimpleNamespace] = []

    def prepare_connect(self, fd: int, address: Any, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_connect.append((fd, address, user_data))
        completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_CONNECT, res=0, result=None)
        self.pending_connect.append(completion)
        return completion

    def complete_connect(self) -> None:
        completion = self.pending_connect.pop(0)
        self._deliver(completion)


class _DeferredSocketUringRing(_FakeUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.pending_socket: list[SimpleNamespace] = []
        self.last_socket_fd: int | None = None

    def prepare_socket(
        self,
        domain: int,
        type: int,
        protocol: int = 0,
        flags: int = 0,
        user_data: object = None,
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_socket.append((domain, type, protocol, flags, user_data))
        completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_SOCKET,
            res=0,
            result=0,
        )
        self.pending_socket.append(completion)
        return completion

    def complete_socket(self) -> None:
        completion = self.pending_socket.pop(0)
        domain, type, protocol, _flags, _user_data = self.submitted_socket[-1]
        sock = socket.socket(domain, type, protocol)
        fd = sock.detach()
        self.last_socket_fd = fd
        completion.res = fd
        completion.result = fd
        self._deliver(completion)


class _DeferredCreateSocketUringRing(_DeferredSocketUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.pending_connect: list[SimpleNamespace] = []

    def prepare_connect(self, fd: int, address: Any, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_connect.append((fd, address, user_data))
        completion = self._completion(user_data, kind=uring_api.COMPLETION_KIND_CONNECT, res=0, result=None)
        self.pending_connect.append(completion)
        return completion

    def complete_connect(self) -> None:
        completion = self.pending_connect.pop(0)
        self._deliver(completion)


def _wait_for_uring(proactor: Any, predicate: Callable[[], bool], *, timeout: float = 5.0) -> None:
    """Pump a fake or native ``UringProactor`` until ``predicate()`` is true.

    Inline mode: ``wait`` reaps CQEs. Threaded mode: completion workers deliver;
    ``wait`` parks until ``wake_wait`` / idle. On free-threaded builds, always
    wait for the real condition — do not assume a single drain is enough.
    """

    deadline = proactor.get_time() + timeout
    while not predicate():
        if proactor.get_time() >= deadline:
            raise TimeoutError("timed out waiting for uring condition")
        # also drain any CQEs still on the fake queue (inline / race with workers)
        deliver = getattr(proactor.ring, "deliver_queued", None)
        if deliver is not None:
            deliver()
        proactor.wait(min(deadline, proactor.get_time() + 0.05))


def _deliver_fake_uring(
    proactor: Any,
    until: Callable[[], bool] | None = None,
    *,
    timeout: float = 5.0,
) -> None:
    """Deliver queued fake CQEs after submit (submit never callbacks).

    Optional ``until`` waits for a post-delivery condition. Prefer that (or
    ``_wait_for_uring``) on threaded free-threaded proactors: workers may own
    CQEs, so a single ``deliver_queued`` can return while callbacks are still
    in flight.
    """

    deliver = getattr(proactor.ring, "deliver_queued", None)
    if deliver is not None:
        deliver()
    if until is not None:
        _wait_for_uring(proactor, until, timeout=timeout)


def _deferred_create_socket_stage(ring: _DeferredCreateSocketUringRing) -> str | None:
    """Return the current deferred compose stage, if any."""

    if ring.pending_socket:
        return "socket"
    if ring.pending_connect:
        return "connect"
    if ring.pending_connect_send:
        return "send"
    if ring.submitted_socket:
        if ring.submitted_connect:
            if ring.pending_connect_send:
                return "send"
            if ring.pending_connect:
                return "connect"
            if ring.submitted_stream_sends():
                return "send"
        elif ring.pending_connect:
            return "connect"
    return None


def _await_deferred_create_socket_stage(proactor: Any, *, timeout: float = 5.0) -> str:
    """Wait until a deferred create→connect compose reaches a known ring stage."""

    ring = proactor.ring
    _wait_for_uring(proactor, lambda: _deferred_create_socket_stage(ring) is not None, timeout=timeout)
    found = _deferred_create_socket_stage(ring)
    assert found is not None
    return found


def _ensure_deferred_socket_completed(ring: _DeferredCreateSocketUringRing) -> None:
    if ring.pending_socket:
        ring.complete_socket()


def _ensure_deferred_connect_completed(ring: _DeferredCreateSocketUringRing) -> None:
    if ring.pending_connect:
        ring.complete_connect()


class _DeferredUringRing(_FakeUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.pending_cancel_target: list[SimpleNamespace] = []

    def prepare_recv(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        del flags
        self.submitted_recv.append((fd, buf, user_data))
        completion = self._completion(user_data)
        self.pending_recv.append(completion)
        return completion

    def complete_recv(self, data: bytes = b"hello") -> None:
        _fd, buf, user_data = self.submitted_recv[-1]
        memoryview(buf)[: len(data)] = data
        completion = self.pending_recv[-1]
        completion.res = len(data)
        completion.flags = 0
        completion.result = len(data)
        self._deliver(completion)

    def complete_recv_error(self, err: int) -> None:
        completion = self.pending_recv.pop(-1)
        completion.res = err
        completion.result = err
        completion.flags = 0
        self._deliver(completion)

    def prepare_cancel(
        self, completion: SimpleNamespace, user_data: object = None, *, no_deliver_multi: bool = False
    ) -> SimpleNamespace:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_cancel.append(completion)
        if no_deliver_multi:
            completion.no_deliver_multi = True
        if user_data is None:
            user_data = completion
        cancel_completion = self._completion(
            user_data,
            kind=uring_api.COMPLETION_KIND_CANCEL,
            res=0,
            result=None,
        )
        cancel_completion.cancel_target = completion
        target_entry = completion.user_data
        # no_deliver_multi still produces a target CQE. complete_cancel_target sets
        # -ECANCELED and skips delivery. Same as the eager fake.
        if not _is_oneshot_poll_many_user_data(target_entry):
            self.pending_cancel_target.append(completion)
        self._queue_completion(cancel_completion)
        return cancel_completion

    def prepare_cancel_nowait(self, completion: SimpleNamespace, *, no_deliver_multi: bool = False) -> None:
        if self.closed:
            raise RuntimeError("ring is closed")
        self.submitted_cancel.append(completion)
        if no_deliver_multi:
            completion.no_deliver_multi = True
        target_entry = completion.user_data
        if target_entry is None:
            return
        if not _is_oneshot_poll_many_user_data(target_entry):
            self.pending_cancel_target.append(completion)

    def complete_cancel_target(self) -> None:
        # Armed target handle, not a second counted Completion. no_deliver_multi
        # still stores -ECANCELED. only recv_multishot skips the queue.
        completion = self.pending_cancel_target.pop(-1)
        completion.res = -errno.ECANCELED
        completion.result = None
        completion.flags = 0
        if _no_deliver_multi_suppresses(completion):
            return
        self._deliver(completion)


class _FailingPrepareUringRing(_DeferredUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.fail_next_prepare = False
        self.last_user_data: object | None = None

    def prepare_recv(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        self.last_user_data = user_data
        if self.fail_next_prepare:
            self.fail_next_prepare = False
            raise RuntimeError("prepare_recv failed")
        return super().prepare_recv(fd, buf, flags, user_data)


class _FailOnResubmitUringRing(_FakeUringRing):
    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self.recv_submit_count = 0

    def prepare_recv(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> SimpleNamespace:
        self.recv_submit_count += 1
        if self.recv_submit_count > 1:
            raise RuntimeError("deferred recv resubmit failed")
        return super().prepare_recv(fd, buf, flags, user_data)


class _FailFirstSendUringRing(_FakeUringRing):
    """Raise on the first stream send prepare (construct then prepare)."""

    def prepare(self, completions: Any) -> int:
        raise RuntimeError("first send prepare failed")


class _DeferredSendUringRing(_FakeUringRing):
    """Hold stream send CQEs until cancel or ``complete_connect_send``."""

    def _defer_stream_send_completion(self, user_data: object, fd: int) -> bool:
        return True


class _FailFirstPollUringRing(_FakeUringRing):
    """Raise on the first oneshot poll prepare (emulated poll_many first-leg)."""

    def prepare_poll(self, fd: int, mask: int, user_data: object = None) -> SimpleNamespace:
        raise RuntimeError("first poll prepare failed")


class _FailSecondPollUringRing(_FakeUringRing):
    """First oneshot poll_many leg succeeds; next-leg prepare raises."""

    def __init__(self, entries: int = 8, flags: int = 0) -> None:
        super().__init__(entries, flags)
        self._poll_count = 0

    def prepare_poll(self, fd: int, mask: int, user_data: object = None) -> SimpleNamespace:
        self._poll_count += 1
        if self._poll_count > 1:
            raise RuntimeError("next-leg poll prepare failed")
        return super().prepare_poll(fd, mask, user_data)
