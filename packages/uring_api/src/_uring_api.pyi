from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Any, Literal, TypeAlias

# Non-negative byte offset for prepare_read/prepare_write (negative values raise ValueError).
FileOffset: TypeAlias = int

__liburing_version__: str
__compiled_liburing_version__: str
__compiled_liburing_version_info__: tuple[int, int]
C_API_ABI_VERSION: int
C_API_STRUCT_SIZE: int
C_API_FEATURE_CORE: int
C_API_FEATURES: int
ACCEPT_TCP_NODELAY: int
IORING_SETUP_SQPOLL: int
IORING_SETUP_CQSIZE: int
IORING_SETUP_CLAMP: int
IORING_SETUP_COOP_TASKRUN: int
IORING_SETUP_TASKRUN_FLAG: int
IORING_SETUP_SINGLE_ISSUER: int
IORING_SETUP_DEFER_TASKRUN: int
IORING_CQE_F_MORE: int
IORING_CQE_F_SOCK_NONEMPTY: int
IORING_CQE_F_NOTIF: int
IORING_RECVSEND_POLL_FIRST: int
IORING_SEND_ZC_REPORT_USAGE: int
IORING_NOTIF_USAGE_ZC_COPIED: int
COMPLETION_KIND_RECV: int
COMPLETION_KIND_RECV_MULTISHOT: int
COMPLETION_KIND_RECV_BUF: int
COMPLETION_KIND_READ: int
COMPLETION_KIND_WRITE: int
COMPLETION_KIND_OPENAT: int
COMPLETION_KIND_STATX: int
COMPLETION_KIND_STATX_FDSIZE: int
AT_FDCWD: int
AT_EMPTY_PATH: int
STATX_BASIC_STATS: int
STATX_SIZE: int
STATX_BUFFER_SIZE: int
STATX_STX_SIZE_OFFSET: int
COMPLETION_KIND_SEND: int
COMPLETION_KIND_SEND_ALL: int
COMPLETION_KIND_SEND_ZC: int
COMPLETION_KIND_WAKE: int
COMPLETION_KIND_SENDTO: int
COMPLETION_KIND_RECVMSG: int
COMPLETION_KIND_ACCEPT: int
COMPLETION_KIND_CONNECT: int
COMPLETION_KIND_CANCEL: int
COMPLETION_KIND_SHUTDOWN: int
COMPLETION_KIND_CLOSE: int
COMPLETION_KIND_SENDMSG: int
COMPLETION_KIND_SENDMSG_ZC: int
COMPLETION_KIND_SOCKET: int
COMPLETION_KIND_POLL: int
COMPLETION_KIND_POLL_MULTISHOT: int
COMPLETION_KIND_POLL_REMOVE: int

class BufGroup:
    @property
    def buffer_size(self) -> int: ...
    @property
    def buffer_count(self) -> int: ...
    @property
    def leased_count(self) -> int: ...
    @property
    def inflight_count(self) -> int: ...
    def in_use(self) -> bool: ...
    @property
    def group_id(self) -> int: ...
    @property
    def ring(self) -> Ring | None: ...
    def close(self) -> None: ...

class BufView:
    @property
    def length(self) -> int: ...
    @property
    def buffer_id(self) -> int: ...
    @property
    def buf_group(self) -> BufGroup | None: ...
    @property
    def recycled(self) -> bool: ...
    def __bool__(self) -> bool: ...
    def close(self) -> None: ...

class Completion:
    @property
    def user_data(self) -> object: ...
    @user_data.setter
    def user_data(self, value: object) -> None: ...
    @user_data.deleter
    def user_data(self) -> None: ...
    def take_user_data(self) -> object: ...
    @property
    def callback(self) -> Callable[[Completion], object] | None: ...
    @callback.setter
    def callback(self, value: Callable[[Completion], object] | None) -> None: ...
    @property
    def kind(self) -> int: ...
    @property
    def res(self) -> int: ...
    @property
    def flags(self) -> int: ...
    @property
    def result(self) -> object: ...
    @property
    def sequence(self) -> int: ...
    @sequence.setter
    def sequence(self, value: int) -> None: ...
    @property
    def multishot(self) -> bool: ...
    @property
    def cancel_target(self) -> object: ...
    @property
    def prepared(self) -> bool: ...
    @property
    def skip_success(self) -> bool: ...
    @skip_success.setter
    def skip_success(self, value: bool) -> None: ...
    @property
    def skip_all(self) -> bool: ...
    @skip_all.setter
    def skip_all(self, value: bool) -> None: ...
    @property
    def no_deliver_multi(self) -> bool: ...
    @no_deliver_multi.setter
    def no_deliver_multi(self, value: bool) -> None: ...
    @property
    def timeout(self) -> float | None: ...
    @timeout.setter
    def timeout(self, value: float | None) -> None: ...

# None or omitted: ring fallback. A callable is the per-SQ slot.
SqCallback: TypeAlias = Callable[[Completion], object] | None
# False is skip_all: no callback, handle still returned. Only skip_all kinds accept it.
SkipAllCallback: TypeAlias = SqCallback | Literal[False]

class Ring:
    def __init__(
        self,
        entries: int = 8,
        flags: int = IORING_SETUP_SQPOLL,
        cq_entries: int | None = None,
        skip_owner_break_wait: bool = True,
        auto_break: bool = False,
        always_submit: bool | None = None,
    ) -> None: ...
    @property
    def fd(self) -> int: ...
    @property
    def features(self) -> int: ...
    @property
    def sq_entries(self) -> int: ...
    @property
    def cq_entries(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    @property
    def running(self) -> bool: ...
    @property
    def server_count(self) -> int: ...
    @property
    def skip_owner_break_wait(self) -> bool: ...
    @property
    def auto_break(self) -> bool: ...
    @property
    def always_submit(self) -> bool: ...
    @property
    def callback(self) -> Callable[[Completion], object] | None: ...
    @callback.setter
    def callback(self, value: Callable[[Completion], object] | None) -> None: ...
    @property
    def exception_handler(self) -> Callable[[dict[str, object]], object] | None: ...
    @exception_handler.setter
    def exception_handler(self, value: Callable[[dict[str, object]], object] | None) -> None: ...
    @property
    def nowait_error_handler(self) -> Callable[[dict[str, object]], object] | None: ...
    @nowait_error_handler.setter
    def nowait_error_handler(self, value: Callable[[dict[str, object]], object] | None) -> None: ...
    def close(self) -> None: ...
    def pending_count(self) -> int: ...
    def stats(self) -> dict[str, int]: ...
    def submit(self) -> int: ...
    def serve_completions(self) -> None: ...
    def stop_serving(self) -> None: ...
    def reset_serving(self) -> None: ...
    def break_wait(self) -> None: ...
    def note_driver_waiting(self, waiting: bool) -> None: ...
    @property
    def driver_waiting(self) -> bool: ...
    @property
    def driver_blocks(self) -> bool: ...
    def poll(self, timeout: float | None = None) -> bool: ...
    def create_buf_group(self, buffer_size: int, buffer_count: int) -> BufGroup: ...
    def create_buf_view(self, buf_group: BufGroup, buffer_id: int, length: int) -> BufView: ...
    def construct_recv(
        self,
        fd: int,
        buf: Any,
        flags: int = 0,
        user_data: object = None,
        *,
        timeout: float | None = None,
    ) -> Completion: ...
    def prepare_recv(
        self,
        fd: int,
        buf: Any,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
        *,
        timeout: float | None = None,
    ) -> Completion: ...
    def construct_recv_buf(
        self,
        fd: int,
        buf_group: BufGroup,
        flags: int = 0,
        user_data: object = None,
    ) -> Completion: ...
    def prepare_recv_buf(
        self,
        fd: int,
        buf_group: BufGroup,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    # METH_FASTCALL at the C layer: keyword arguments are not accepted.
    def construct_recv_multishot(
        self,
        fd: int,
        buf_group: BufGroup,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
        /,
    ) -> Completion: ...
    def prepare_recv_multishot(
        self,
        fd: int,
        buf_group: BufGroup,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
        callback: SqCallback = None,
        /,
    ) -> Completion: ...
    def construct_send(
        self,
        fd: int,
        data: Any,
        flags: int = 0,
        user_data: object = None,
        /,
    ) -> Completion: ...
    def construct_send_all(
        self,
        fd: int,
        data: Any,
        flags: int = 0,
        user_data: object = None,
        /,
    ) -> Completion: ...
    def construct_send_zc(
        self, fd: int, data: Any, flags: int = 0, zc_flags: int = 0, user_data: object = None, /
    ) -> Completion: ...
    def prepare(self, completions: Completion | Sequence[Completion], /) -> int: ...
    def prepare_send(
        self,
        fd: int,
        data: Any,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
        /,
    ) -> Completion: ...
    def prepare_send_all(
        self,
        fd: int,
        data: Any,
        flags: int = 0,
        user_data: object = None,
        callback: SkipAllCallback = None,
        /,
    ) -> Completion: ...
    def prepare_send_zc(
        self,
        fd: int,
        data: Any,
        flags: int = 0,
        zc_flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
        /,
    ) -> Completion: ...
    def construct_recvmsg(self, fd: int, buf: Any, flags: int = 0, user_data: object = None) -> Completion: ...
    def prepare_recvmsg(
        self, fd: int, buf: Any, flags: int = 0, user_data: object = None, callback: SqCallback = None
    ) -> Completion: ...
    def construct_sendto(
        self, fd: int, data: Any, address: Any, flags: int = 0, user_data: object = None
    ) -> Completion: ...
    def prepare_sendto(
        self,
        fd: int,
        data: Any,
        address: Any,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def construct_sendmsg(
        self, fd: int, data: Any, address: Any = None, flags: int = 0, user_data: object = None
    ) -> Completion: ...
    def prepare_sendmsg(
        self,
        fd: int,
        data: Any,
        address: Any = None,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def construct_sendmsg_zc(
        self, fd: int, data: Any, address: Any = None, flags: int = 0, user_data: object = None
    ) -> Completion: ...
    def prepare_sendmsg_zc(
        self,
        fd: int,
        data: Any,
        address: Any = None,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def construct_accept(self, fd: int, flags: int = 0, user_data: object = None, /) -> Completion: ...
    def prepare_accept(
        self, fd: int, flags: int = 0, user_data: object = None, callback: SqCallback = None, /
    ) -> Completion: ...
    def construct_accept_multishot(
        self,
        fd: int,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
        /,
    ) -> Completion: ...
    def prepare_accept_multishot(
        self,
        fd: int,
        flags: int = 0,
        user_data: object = None,
        base_sequence: int = 0,
        callback: SqCallback = None,
        /,
    ) -> Completion: ...
    def construct_connect(self, fd: int, address: Any, user_data: object = None) -> Completion: ...
    def prepare_connect(
        self, fd: int, address: Any, user_data: object = None, callback: SqCallback = None
    ) -> Completion: ...
    def construct_poll(self, fd: int, mask: int, user_data: object = None, /) -> Completion: ...
    def prepare_poll(
        self, fd: int, mask: int, user_data: object = None, callback: SqCallback = None, /
    ) -> Completion: ...
    def construct_poll_multishot(
        self,
        fd: int,
        mask: int,
        user_data: object = None,
        base_sequence: int = 0,
        /,
    ) -> Completion: ...
    def prepare_poll_multishot(
        self,
        fd: int,
        mask: int,
        user_data: object = None,
        base_sequence: int = 0,
        callback: SqCallback = None,
        /,
    ) -> Completion: ...
    def construct_poll_remove(self, completion: Completion, user_data: object = None, /) -> Completion: ...
    def prepare_poll_remove(
        self, completion: Completion, user_data: object = None, callback: SkipAllCallback = None, /
    ) -> Completion: ...
    def prepare_poll_remove_nowait(self, completion: Completion, /) -> None: ...
    def construct_cancel(
        self,
        completion: Completion,
        user_data: object = None,
        /,
        *,
        no_deliver_multi: bool = False,
    ) -> Completion: ...
    def prepare_cancel(
        self,
        completion: Completion,
        user_data: object = None,
        callback: SkipAllCallback = None,
        /,
        *,
        no_deliver_multi: bool = False,
    ) -> Completion: ...
    def prepare_cancel_nowait(self, completion: Completion, /, *, no_deliver_multi: bool = False) -> None: ...
    def abort_queue(self, completion: Completion, /) -> bool: ...
    def construct_shutdown(self, fd: int, how: int, user_data: object = None, /) -> Completion: ...
    def prepare_shutdown(
        self, fd: int, how: int, user_data: object = None, callback: SkipAllCallback = None, /
    ) -> Completion: ...
    def prepare_shutdown_nowait(self, fd: int, how: int, /) -> None: ...
    def construct_close(self, fd: int, user_data: object = None, *, abortive: bool = False) -> Completion: ...
    def prepare_close(
        self, fd: int, user_data: object = None, callback: SkipAllCallback = None, *, abortive: bool = False
    ) -> Completion: ...
    def prepare_close_nowait(self, fd: int, /, *, abortive: bool = False) -> None: ...
    def construct_read(self, fd: int, buf: Any, offset: FileOffset, user_data: object = None) -> Completion: ...
    def prepare_read(
        self, fd: int, buf: Any, offset: FileOffset, user_data: object = None, callback: SqCallback = None
    ) -> Completion: ...
    def construct_write(self, fd: int, data: Any, offset: FileOffset, user_data: object = None) -> Completion: ...
    def prepare_write(
        self, fd: int, data: Any, offset: FileOffset, user_data: object = None, callback: SqCallback = None
    ) -> Completion: ...
    def construct_openat(
        self, dfd: int, path: str, flags: int, mode: int = 0, user_data: object = None
    ) -> Completion: ...
    def prepare_openat(
        self,
        dfd: int,
        path: str,
        flags: int,
        mode: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def construct_statx(
        self, dfd: int, path: str, flags: int, mask: int, buf: Any, user_data: object = None
    ) -> Completion: ...
    def prepare_statx(
        self,
        dfd: int,
        path: str,
        flags: int,
        mask: int,
        buf: Any,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def construct_statx_fdsize(self, fd: int, user_data: object = None) -> Completion: ...
    def prepare_statx_fdsize(self, fd: int, user_data: object = None, callback: SqCallback = None) -> Completion: ...
    def construct_socket(
        self, domain: int, type: int, protocol: int = 0, flags: int = 0, user_data: object = None
    ) -> Completion: ...
    def prepare_socket(
        self,
        domain: int,
        type: int,
        protocol: int = 0,
        flags: int = 0,
        user_data: object = None,
        callback: SqCallback = None,
    ) -> Completion: ...
    def wait(self, timeout: float | None = None) -> None: ...
    def __enter__(self) -> Ring: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...

def probe(entries: int = 2, flags: int = 0) -> dict[str, bool]: ...
def statx_st_size(buf: Any) -> int: ...
