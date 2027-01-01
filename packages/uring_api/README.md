# uring-api

`uring-api` is a small Python wrapper around Linux `io_uring`.

The goal is deliberately modest: expose enough of the native ring lifecycle,
socket send/recv submission, completion waiting, and callback delivery to build
higher-level completion abstractions in Python. It does not implement an event
loop, scheduler, or asyncio compatibility layer.

Future work is tracked in [ROADMAP.md](ROADMAP.md), including queue resizing
and specialised kernel tuning. Caller-owned provided-buffer receive with leased
`BufView` delivery is already part of the Python surface.

## Quick Check

```python
import uring_api

print(uring_api.probe())

with uring_api.Ring() as ring:
    print(ring.fd)
```

## Socket I/O

Need to drive socket work through a ring without building a full event loop?
`Ring` exposes direct prepare wrappers for the common Python-oriented cases:

- stream I/O: `prepare_recv()`, and provided-buffer `prepare_recv_buf()` /
  `prepare_recv_multishot()` via `create_buf_group()`;
- message I/O: `prepare_recvmsg()`, `prepare_sendto()`, `prepare_sendmsg()`, and
  zero-copy `prepare_sendmsg_zc()`;
- listeners and setup: `prepare_accept()`, `prepare_accept_multishot()`,
  `prepare_connect()`, and `prepare_socket()`;
- lifecycle: `prepare_shutdown()`, `prepare_close()`, nowait
  `prepare_*_nowait()` for close/shutdown/cancel/poll_remove, send helpers
  `prepare_send()` / `prepare_send_zc()`, `wait()` for completion reaping, and
  `poll()` to report whether a completion is queued, without running a callback.

Each submitted operation carries a Python `user_data` object which comes back
with its completion. `completion.take_user_data()` returns that payload and
clears the slot — the usual completion-callback pattern when a waitable
reverse-links the `Completion`. `completion.user_data` is still **settable**
(assign `None` or `del` to clear without taking). Kernel SQE identity remains
the `Completion` pointer, not `user_data`. Inspect the semantic operation with
`completion.kind` (`CompletionKind` enum, or the matching `COMPLETION_KIND_*`
constants) when callbacks need to branch on completion type rather than
inferring from `result` alone.

A completion can name the function that should run when it finishes.
Delivery calls `completion.callback` with the completion when that slot is
set, and otherwise calls the ring callback. `user_data` stays a token
either way, including when that token is itself callable.
The `prepare_*` methods take that callable after `user_data`. Multishot
methods keep `base_sequence` before the callback, so existing positional
calls stay valid. On recv, `timeout` stays keyword-only. Close `abortive`
and cancel `no_deliver_multi` stay keyword-only. `construct_*` stays
cargo-only: after construct the handle is not kernel-visible, so
`Completion.callback`, `skip_all`, `sequence`, and reverse links can be
set before `Ring.prepare`. Setting `Completion.callback` after `prepare_*`
returns is unsafe once `serve_completions` is running.

`callback=False` is skip-all. It is valid on close, shutdown, cancel,
poll_remove, and `send_all`. The slot stays empty, no callback runs, and
the method still returns the `Completion`, so a parked close or a
`send_all` can still be cancelled. Kinds that must deliver, including
recv and send, raise `ValueError`. `prepare_*_nowait` remains the
lightweight path: it returns `None` and does not keep a handle.

The same slot can hold a native function instead of that callable. The C
API installs it with `completion_set_c_callback`. The function is
`int (*)(PyObject *ring, PyObject *completion)`: return 0, or set an
exception and return -1. `completion.user_data` is still the token. From
Python the attribute reads as `None` while the function is installed, and
assigning a callable or `None` replaces it. Delivery prefers the native
function, then the Python callable, then the ring callback. An empty slot
still falls through.

```python
def on_recv(completion):
    print(completion.user_data, completion.res)


ring.prepare_recv(sock.fileno(), buf, 0, conn, on_recv)
```

`wait()` and `serve_completions()` start with no ring callback. A
completion that has neither its own callback nor a ring callback raises
`RuntimeError` when it is delivered.

### Multishot delivery contract

Multishot ops (`prepare_*_multishot`) keep one **armed** `Completion` handle —
the object returned from prepare, also the cancel / poll_remove target. Kernel
SQE `user_data` always points at that handle.

- **Intermediate legs** (`IORING_CQE_F_MORE`): delivery is a fresh **shell**
  `Completion` that copies `user_data`, `callback`, and leg `sequence` from the armed
  handle. `take_user_data()` on the armed handle defers while more CQEs are
  staged, so a concurrent `!MORE` delivery cannot clear the slot first. The
  armed object is left untouched; shells do not re-arm reverse links.
- **Terminal leg** (`!MORE`, including cancel / poll_remove / `-ENOBUFS` /
  stream end): delivery **is** the armed handle itself. Call
  `completion.take_user_data()` (or assign `None`) to drop the cycle with
  any waitable that stored the reverse link.

Clients that reverse-link waitable → `Completion` should take `user_data` on
every delivered object (shell or terminal); only the terminal call hits the
armed handle, and that clear waits until every staged leg has been packaged.
Do not assume every multishot CQE is a distinct object — only MORE legs are.

**In-flight handle.** Prepare holds an extra reference on the armed
`Completion` because the kernel SQE stores only a pointer. Oneshot drops that
ref when its CQE is packaged. Multishot and zero-copy send share the pointer
across several CQEs, so the extra ref stays until every **already staged** CQE
for that handle has been turned into a Python object (MORE shells first, then
the parent on `!MORE`; for `send_zc`, until the internal `NOTIF` CQE). A
per-handle counter (`aux_refcount`) plus a sticky “terminal was staged” flag
(`AUX_DECREF`) make it safe to package `!MORE` before an earlier MORE row in
the same batch — the parent is not `DECREF`’d while a shell still needs it.

**Safe clear.** `take_user_data()` on a shell or idle handle steals the
payload and writes `None` immediately. On an armed handle that still has
staged CQEs it returns a new reference, sets `USER_DATA_CLEAR`, and leaves
the live slot so a not-yet-built MORE shell can copy the waitable. The real
clear runs after the last staged leg is packaged (same window as the
in-flight ref). The flag and the pointer are updated together under the
ring’s completion mutex; the old waitable is released after the lock is
dropped. Assigning `None` or `del` is the same deferred-clear window without
returning the payload. Assigning any other object replaces the slot
immediately, including while a MORE shell is being built. The shell copies
the pointer under that same mutex and keeps its own reference, so it sees
either the previous object or the new one. A shell that already exists keeps
the object it copied. The terminal leg is the armed handle: its callback
reads whatever is in the slot when it loads `user_data`.

Calling `take_user_data()` or assigning `user_data` after the `Ring` object
has been deallocated is **undefined**. `ring.close()` is fine (the mutex
still belongs to the live `Ring`); dropping the last reference so the ring
is collected while a handle remains is not a supported use.

**Send-all:** `prepare_send_all(fd, data)` (or `construct_send_all` then
`prepare`) is a synthetic drain: the kernel still sees ordinary send SQEs, but
Python gets one `Completion` when the buffer is exhausted. Partial CQEs re-arm
the remainder internally (`POLL_FIRST` on later legs when probed).
`Completion.timeout` set before `prepare` is per leg, not a deadline for the
drain. Each submitted send is linked to a new relative timer of that full
duration. Time spent parked, or between a partial completion and the next
submit, does not count, and a peer that keeps accepting data can outlast
`timeout`. A leg that stalls finishes the drain with `-ECANCELED` or
`-EINTR`. A later leg that cannot take its slots, including a link-timeout
allocation failure, fails the drain. `res` is `-ENOMEM` when the error is
`MemoryError`, otherwise `-EIO`, and `wait()` raises. The operation is not
left queued. Success `res`
is the total byte count, clamped to `INT_MAX`;
`result` is the full unsigned count. Zero-byte send on a non-empty remainder fails
with `-EAGAIN`. `skip_success` keeps successful
drains off `wait()` / `callback` and delivers the handle on failure.
`skip_all` skips user delivery entirely (errors use
`nowait_error_handler`). Unlike tagged nowait helpers, `send_all` still
holds the prepare in-flight ref and is included in `pending_count()` until the
drain terminals. `prepare_cancel` of the handle sets an abandon bit before
the cancel is queued. There is no parked next leg. The leg completion reads
that bit under the ring lock and does not arm another send. The drain finishes
with `-ECANCELED`, unless the leg already emptied the buffer. A `send_all`
still queued, with no leg submitted, is filled as a NOP when the drain
reaches it. That CQE is what `wait()` and a callback deliver, and abandon
finishes it `-ECANCELED`. The cancel follows the NOP.
`Completion.no_deliver_multi` only affects `recv_multishot`. Set it once the
caller wants nothing more from the connection, so later CQEs of that receive
are not delivered through `wait()` or a callback: MORE legs, EOF (`res == 0`),
other errors, and the terminal `-ECANCELED`. That avoids an extra completion
for each leftover chunk. Accept multishot, poll multishot, and oneshot
completions are still delivered, flag or not. The flag may be set on those
kinds; it is ignored. Buffers and the in-flight ref are released first. An
omitted MORE leg does not allocate a shell `Completion`. An omitted terminal
leg keeps `res` and `flags` on the armed handle and does not allocate a
`BufView`, including the empty EOF view. The flag is not copied onto MORE
shells (the check reads the armed handle), and unlike `skip_success` it can
be set after `prepare`.
`prepare_cancel(..., no_deliver_multi=True)` and the matching
`construct_cancel` / `*_nowait` helpers set that flag on the **target**
before the cancel SQE is submitted. That is a convenience, not a request to
hide the cancel completion: the waitable cancel is still delivered. Later
`recv_multishot` CQEs are dropped even if that cancel never enters the kernel. If
that call fails before a cancel SQE exists, a bit it just set is cleared, so
a later CQE is not swallowed. `no_deliver_multi=False` does not clear a flag
you set yourself, and a failed call does not clear that either.

While a send-all is busy on an fd,
`prepare` of send/close/shutdown/another send-all on that fd parks on a
per-fd conflict FIFO (`prepared` stays false until the send-all completion
copies it into the SQ). Recv is full-duplex and still fills an SQE. `sendto` is datagram and
does not park (it is not mixed with stream send-all); `sendmsg` on a stream
still conflicts. `prepare([send_all, close])`
therefore serialises in one batch. `prepare()` returns the number **accepted**
(SQE fills and conflict-FIFO parks); `Completion.prepared`
is true only after an SQE is filled, so a parked close stays `prepared is
False`. A conflicting `prepare` parks because the fd is busy. A full
submission queue does not spill onto that FIFO. The send-all completion
copies the FIFO until the next send-all is active or it is empty. A copy
that cannot take a slot leaves the head queued. `wait()` raises or that
worker stops, and the library does not complete the head or wait for
`pending_count` to reach 0. Cancel of the active drain still fills an SQE
when one is free; cancel of a **queued** op stays behind it; cancel of an
already-prepared (SQ / in-kernel) send on that fd fills an SQE now.
Once an fd has used send-all, later send/shutdown/close on it should go
through the ring until that fd is idle (libc `close()` while a drain is live
stales the table). Why the FIFO is separate from the submission queue is
[Send-all](docs/SEND_ALL.md).

**Where a Completion sits after `prepare`:**

| Place | Role | `prepared` |
| --- | --- | --- |
| Kernel SQ | Lazy batch. Next `submit()` or sleep publish runs it. | true |
| Conflict FIFO | Per-fd busy serialisation behind send-all. | false |

A link timeout
needs two slots, so one free slot stays unused until both fit. `prepare` does
not take the first slot of a pair. A nowait helper posts when a slot is free
and the op need not park. Otherwise it allocates a `skip_all` `Completion`
and that prepare follows the same rule.
`Completion.prepared` is true only after an SQE fill. A full queue
enters to take the op.

**Lazy submit:** `prepare_*` and the nowait helpers, including cancel and
`poll_remove`, only fill SQEs. The kernel sees that work when you call
`ring.submit()`, when `wait()` or `poll()` publishes, when a
`serve_completions()` sleep publishes, when a callback returns on an
`IORING_SETUP_SQPOLL` ring, or when `prepare` hits a full submission
queue. When `always_submit` is on, filling an SQE publishes that tail
as well. If that automatic publish fails, the fill still stands and
the next `submit()`, `wait()`, or `poll()` reports the enter. The
keyword is omitted by default: an SQPOLL ring turns it
on, because the publish is a tail store, and a plain ring leaves it
off. Pass `always_submit=False` to keep lazy publish on SQPOLL. An
empty SQPOLL callback return does not enter. A plain ring does not
publish from the callback. `ring.submit()` returns how many SQEs that
publish copied. `wait()` and `poll()` publish the unpublished tail. One
enter submits the whole unpublished tail, so
a send-all next leg or a conflict-FIFO copy goes out with any application
SQE already queued. With completion workers, call `submit()` before the
host parks if that tail has to run while the host stays awake. An enter
the kernel rejects is `OSError`. That failure is not recoverable:
`wait()` raises or the worker stops, and the application exits. Which
sleep publishes is [Auto-submit](docs/AUTO_SUBMIT.md).

A nowait cancel of a `recv_multishot` with `no_deliver_multi` still
posts an SQE. Neither that ack nor later target CQEs are delivered. It
goes out with the rest of the tail.

A blocking or timed `wait()` that reaped only silent CQEs (nothing
delivered, and not a `break_wait`) parks again. That next sleep publishes
when it lands on the floor. A timed wait keeps the original deadline.
A zero timeout peeks while the completion queue still has entries, and
returns when a peek finds none. It does not sleep. SQEs a callback
prepares during that peek wait for the next publish.
`break_wait` still returns: a wake
NOP, or a sticky latch taken before the reaper entered the kernel, is
not retried.

**Pending count:** `ring.pending_count()` is waitable `Completion`s that still
hold the prepare in-flight ref, plus one for each link-timeout submission
whose timer completion has not been consumed. The completion count goes up at
successful waitable `prepare` (SQE fill or conflict-FIFO enqueue), and down when that ref is dropped (oneshot CQE packaged, or
multishot / `send_zc` / `send_all` after the terminal CQE). Each filled
link-timeout SQE adds one until that CQE is consumed and its timespec is
freed. The timer is not delivered. It is often in the same harvest as the
operation; when it is not, the count stays non-zero so a drain keeps waiting.
Closing while the count is still non-zero abandons the copy, the same as any
other undrained submission. Construct without prepare, ordinary nowait
helpers, and MORE shells do not change the count, unless the nowait op has a
link timeout. Nowait `send_all` keeps the in-flight ref until the drain
terminals. The ring keeps one reference to each counted completion. A
per-fd queue holds that reference while the
operation is parked, and copying it onto an SQE does not take another.
Destroying the ring releases a parked completion and its buffer.
`close()` does not: the queue stays until the ring object is gone. An
operation already in the kernel is still abandoned at `close()`.

**Runtime counters:** `ring.stats()` is how full the queues get and who
flushes them. The dict is monotonic — subtract two calls; there is no reset.

| Key | Counts |
| --- | --- |
| `sqe` | SQEs obtained, including the occasional wake NOP |
| `cqe` | CQEs consumed, including NOPs, nowait, link-timeout timers, multishot legs, and zero-copy notifications |
| `sq_full` | A fill attempt's first peek found no free slot |
| `next_leg` | Send-all continuation sends filled, including one filled after abandon. A continuation that cannot be submitted fails that send-all. It is not a counter. |
| `submit_main_events` / `submit_main_sqes` | Owning thread: `submit()`, `wait()`, `poll()`, and an SQPOLL callback return on that thread |
| `submit_worker_events` / `submit_worker_sqes` | A non-owner publish: a sleep on the publish floor, an SQPOLL callback return, a non-owner `wait()` or `poll()`, and a non-owner `break_wait` NOP. The floor starts at 1 and drops to 0 on the first blocking `wait()`. The whole tail is one enter, including a send-all continuation filled while handling the completion |
| `submit_sq_full_events` / `submit_sq_full_sqes` | A make-room flush because the submission queue had no free slot |
| `wait_calls` | Every `wait()` that reached the reap, including an empty return |
| `reap_events` / `reap_cqes` | One harvest that returned a completion, and how many CQEs that drain consumed. The waiter is `wait()`, `poll()`, or `serve_completions()` |
| `cq_overflow` | Kernel overflow count at this call; `0` after `close()` |

`submit_*_sqes / submit_*_events` is the average batch per publish. On a
normal ring that batch is what `io_uring_submit` submitted. With
`IORING_SETUP_SQPOLL` the call is unconditional. The counted batch is how
many SQEs liburing had not yet copied, its userspace head against
`sqe_tail`. A call that copies nothing adds nothing, and the counters do
not track how many SQEs the kernel thread has still not issued. `sqe`
minus that sum is SQEs not yet published.

A reap event is one harvest that returned a completion. `reap_cqes` is how
many that drain took, so `reap_cqes / reap_events` is how many were gathered
at a time. An empty reap is not an event. One `wait()` can harvest more
than once, and a service thread can harvest with no `wait()` in the loop,
so `reap_events` can pass `wait_calls`. A `poll()` that holds the kernel
waiter counts in `reap_events` too. `poll()` and `serve_completions()`
are not `wait_calls`. `cqe` matches `reap_cqes` (one completion of sampling
skew aside). `cqe` can still run ahead of the submission-side fields.

**Construct then prepare:** every waitable op has `construct_*` (bind cargo,
no SQE) and `prepare_*` (construct + prepare of one handle). Cargo lives on
the matching sidecar; `completion.prepared` is false until an SQE is filled
(a conflict-FIFO park is accepted by `prepare()` but stays
`prepared is False`). Arm a reverse link on the constructed object, then
`ring.prepare(completion)` or `ring.prepare([c1, c2, ...])`. `prepare` returns
the number accepted (SQE fills and parks). It only fills a free slot. A
full SQ submits first. `wait()` /
`submit()` flush as usual. A
completion callback submits once after it returns, as described above.
On prepare error, earlier entries in the list may already be accepted.

```python
pending = []
for chunk in outgoing:
    completion = ring.construct_send(fd, chunk, 0, token)
    # arm reverse here — nothing can complete yet
    pending.append(completion)
ring.prepare(pending)


def on_completion(completion):
    pending.remove(completion)


ring.callback = on_completion
ring.wait(1.0)
```

Internal `break_wait` NOPs use tagged `user_data` (wake `…01`). Nowait prepare
stamps a tagged nowait token (`…11` with kind/fd payload), not a `Completion*`;
a constructed nowait handle is only a temporary hold for `prepare` and is never
delivered to the client.

```python
import socket
import uring_api

reader, writer = socket.socketpair()
try:
    reader.setblocking(False)
    writer.setblocking(False)

    with uring_api.Ring() as ring:
        token = {"operation": "greeting"}
        buf = bytearray(5)
        ring.prepare_recv(reader.fileno(), buf, 0, token)
        # optional explicit flush; wait() also flushes first
        ring.submit()
        writer.send(b"hello")

        assert ring.poll(1.0) is True
        seen = []
        ring.callback = seen.append
        ring.wait(0)

    assert len(seen) == 1
    completion = seen[0]
    assert completion.user_data is token
    assert bytes(buf) == b"hello"
    print(completion.res, completion.result)
finally:
    reader.close()
    writer.close()
```

For sends, `uring-api` keeps the exported buffer alive until the kernel reports
the completion. That avoids copying the outgoing payload into an internal bytes
object just to keep memory valid. The export is dropped before the completion
callback runs, so the callback may `memoryview.release()` that buffer while
the `Completion` is still alive. Zero-copy sends keep the export for longer.
`prepare_send_zc()` uses `IORING_OP_SEND_ZC`, and `prepare_sendmsg_zc()` uses
`IORING_OP_SENDMSG_ZC`. The operation CQE is the send result the caller sees,
from `wait()` or the callback. The kernel may read the payload until a later
`IORING_CQE_F_NOTIF` completion. That notification is not delivered. It drops
the ring's reference, and the buffer export ends when the `Completion` is
destroyed. A reference the caller kept keeps the export after the notification.

A `memoryview` of the payload can therefore remain exported after the send
has completed from the caller's point of view. `memoryview.release()` raises
`BufferError` for as long as that export lasts. Dropping the reference does
not raise. The completion holds the view, and the final release frees it.

Leave those bytes unchanged until the export ends. `bytes` cannot be
overwritten. A `bytearray`, or any other mutable buffer, is accepted too:
copying it into `bytes` would give up zero-copy of a buffer the caller
already owns. The export blocks a resize. It leaves in-place stores alone,
and a store races the kernel until the completion releases the buffer.

`prepare_shutdown()` is a socket operation and mirrors `shutdown(fd, how)`.
`prepare_*` / `construct_*` take SQE cargo first and `user_data` last.
METH_FASTCALL helpers (send, accept, poll, close, …) are positional-only: a
three-arg `prepare_send(fd, data, x)` is flags, not a token. `openat` is
`prepare_openat(dfd, path, flags, mode=0, user_data=None)`.
`prepare_recv` / `prepare_recvmsg` take `flags` like send. Include
`IORING_RECVSEND_POLL_FIRST` to poll before the first recv/send; the
extension puts that bit in SQE `ioprio` and leaves other `MSG_*` in
`msg_flags`. **`POLL_FIRST` is `1 << 0`, the same bit as `MSG_OOB`:**
that value is treated as poll-first, not out-of-band. Do not pass
`socket.MSG_OOB` in this word. A separate ioprio argument can wait
until we need more `IORING_RECVSEND_*` bits.
`probe()["IORING_RECVSEND_POLL_FIRST"]` is the 5.19 floor. Do **not**
combine `POLL_FIRST` with `prepare_recv_multishot` — liburing does not
test that pairing, and the kernel can leave a `MORE` handle with no
terminal CQE. The bit is ignored on multishot prepare.
`IORING_CQE_F_SOCK_NONEMPTY` may appear on `completion.flags` after a recv
when more data is already queued.
`prepare_accept()` and `prepare_accept_multishot()` accept optional accept flags;
pass `socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC` when accepted sockets should
be ready for proactor ownership without a follow-up `fcntl()` call. OR in
`ACCEPT_TCP_NODELAY` to disable Nagle on each accepted fd. That bit is not an
`accept4` flag: it is removed before the SQE is filled, and the extension
calls `setsockopt(IPPROTO_TCP, TCP_NODELAY)` before the fd is delivered,
including a multishot `MORE` leg. A `setsockopt` failure is ignored and
the fd is still delivered. An `AF_UNIX` listener rejects the option.
Multishot first-leg numbering is `completion.sequence`. Python
`construct_*_multishot` / `prepare_*_multishot` take an optional last
positional `base_sequence=0` after `user_data` so the index is set before
the SQE is filled (needed when SQPOLL or another thread can complete before
the caller runs another statement). `prepare_recv_multishot` is
`fd, buf_group, flags=0, user_data=None, base_sequence=0`. Setting
`completion.sequence` after construct still works; do not set it after
`prepare_*` returns. C construct stays cargo-only (`completion_set_sequence`
after construct).
`prepare_accept()` and `prepare_accept_multishot()` deliver the accepted fd in
`completion.res` and `completion.result`. Call `getpeername()` on the fd when
you need the peer address.
`prepare_close()` is lower-level: pass only a raw fd whose ownership has already
been transferred away from Python objects such as `socket.socket`, for example
with `detach()`. Otherwise, Python and the kernel may both believe they own the
same descriptor. When you do not need a result or waitable handle, nowait
helpers construct a temporary `Completion`, prepare a tagged nowait SQE, and
drop the handle: `prepare_close_nowait(fd)`,
`prepare_shutdown_nowait(fd, how)`, `prepare_cancel_nowait(completion)`, and
`prepare_poll_remove_nowait(completion)`. They return `None`, and never deliver via `wait()` or callbacks.
`prepare_close`, `construct_close`, and the nowait close helpers take
keyword-only `abortive=False`. Pass `abortive=True` when a TCP close should
reset the connection. That is a convenience for
`setsockopt(SOL_SOCKET, SO_LINGER)` with `l_onoff=1` and `l_linger=0`,
for example `socket.setsockopt` before `detach()`. The extension applies
it when the close is accepted onto the conflict FIFO or an SQE. Set the
same option yourself and pass a normal close: the kernel resets the same
way, and the fd is not marked. Constructing the close does not change the
socket. A prepare that fails
before that acceptance, including a link timeout the ring cannot hold,
leaves the option unset. A full SQ enters and arms the option when the
close SQE is taken. A
`setsockopt` failure is ignored,
so a file or an `AF_UNIX` fd still closes. A nowait `send_all` that fails,
and `Ring.abort_queue`, set the same option and keep the fd abortive until
a close of that fd has its SQE taken. Operations that leave that
slot are submitted with fd `-1`. The stored fd stays the caller's. A
waitable or `skip_success` failure leaves a queued close graceful unless
`abortive=True` was set on it. `abort_queue` does not submit that close.
`prepare_cancel` and `prepare_cancel_nowait` take keyword-only
`no_deliver_multi=False`. When set, the target's `no_deliver_multi` flag is
stored before the cancel SQE is posted. On a `recv_multishot` target, further
CQEs (MORE legs, EOF, errors, and the terminal `-ECANCELED`) are consumed in C
and do not show up in `wait()`. Accept, poll, and oneshot targets are not
affected. The cancel does not have to enter the kernel for that to take
effect. The cancel request itself, when you used the waitable helper, is
still delivered.
To batch with waitable ops, construct the close, shutdown, cancel, or
poll_remove, set `completion.skip_all = True`, and pass it to `prepare`.
On kernels with
`IORING_FEAT_CQE_SKIP`, successful nowait ops post no CQE
(`IOSQE_CQE_SKIP_SUCCESS`). Failed nowait CQEs (`res < 0`) invoke optional
`Ring.nowait_error_handler` (successful CQEs, when posted without
`CQE_SKIP_SUCCESS`, are dropped silently) with a context dict (`message`,
`ring`, `res`, `flags`, `kind` as `COMPLETION_KIND_*`, and advisory `fd` or
`None`). `Completion.skip_all` is that fire-and-forget flag (implies
`skip_success`). `Completion.skip_success` alone keeps the handle, skips
successful delivery, and completes **only on error** (no kernel
`CQE_SKIP_SUCCESS`; counted in `pending_count()` until the CQE). `send_all`
always keeps the handle. `user_data` is only a token.
Nowait cancel acks of `-ENOENT` / `-EALREADY` (target already gone
or already completing) are dropped silently; waitable cancel still reports
those as `res < 0`. If that hook raises, `exception_handler` is used; the
CQ drain always continues.

## File metadata and positioned I/O

`Ring` also exposes positioned file helpers for caller-owned fds:

- `prepare_openat(dfd, path, flags, mode=0, user_data=None)` opens a path and
  returns the new fd in the completion result (`dfd=AT_FDCWD` for a cwd-relative
  path);
- `prepare_read(fd, buf, offset)` and `prepare_write(fd, data, offset)` perform
  explicit-offset I/O into caller buffers;
- `prepare_statx_fdsize(fd)` is the common fast path for open-file metadata: it
  runs fd-only statx internally and puts the byte length in `completion.result`
  on success (`completion.kind == CompletionKind.STATX_FDSIZE`);
- `prepare_statx(dfd, path, flags, mask, buf)` fills a caller-provided 256-byte
  statx buffer asynchronously when you need a custom mask or path lookup.

The usual positioned-file case (append EOF, `SEEK_END`, sendfile bounds) is an
open fd whose size you already own:

```python
handle = ring.prepare_statx_fdsize(fd)
seen = []
ring.callback = seen.append
ring.wait()
completion = seen[0]
if completion.res == 0:
    size = completion.result
```

No caller buffer is required for `prepare_statx_fdsize()`. Use `prepare_statx()`
when you need path-based metadata or fields beyond `stx_size`.

Successful `prepare_statx()` completions always leave `completion.result` as
`None`; read fields from the caller-owned submit buffer (for example via
`statx_st_size(buf)` when you requested `STATX_SIZE`). Only
`prepare_statx_fdsize()` puts the byte length in `completion.result`. If the
internal buffer lacks size fields, `completion.result` is `None` and the
completion is still delivered.

Provided-buffer receive uses a caller-owned ring created with
`create_buf_group()`. Submit one-shot receives with `prepare_recv_buf()` or
stream receives with `prepare_recv_multishot(fd, buf_group, ...)`. Both paths
return read-only `BufView` objects rather than copying into `bytes`. Export the
payload with `memoryview(view)` and drop the export (or call
`memoryview.release()`) before the kernel buffer is recycled:

```python
buf_group = ring.create_buf_group(buffer_size=16384, buffer_count=256)
pending = ring.prepare_recv_buf(reader.fileno(), buf_group, 0, token)
seen = []
ring.callback = seen.append
ring.wait(1.0)
completion = seen[0]

view = memoryview(completion.result)
try:
    process(view)
finally:
    del view
```

Multishot receive reuses the same `BufGroup` contract. Each CQE delivers a
leased `BufView`, sets `completion.sequence` for out-of-order callback
reconstruction, and uses `IORING_CQE_F_MORE` until EOF, cancellation, or
`-ENOBUFS` when the buffer ring is empty. MORE legs are shell Completions;
the terminal `!MORE` is the armed submit handle (see multishot delivery
contract above). After `-ENOBUFS`, return buffers to the ring and submit a
fresh `prepare_recv_multishot()`; stream consumers should continue ordinal
indexing from the terminal completion's `sequence`.

```python
handle = ring.prepare_recv_multishot(reader.fileno(), buf_group, 0, token)
seen = []
ring.callback = seen.append
ring.wait(1.0)
completion = seen[0]
view = memoryview(completion.result)
try:
    process(view)
finally:
    del view
```

`BufView` tracks active exported memoryviews and recycles the selected buffer
back to the ring when the last export is released. Provided-buffer completions
always return `BufView`, including EOF (`completion.res == 0`), where the view
has `length == 0` and is falsy. Detect stream end from `completion.res`, not
from the result type. `BufGroup` and `BufView` cannot be constructed directly;
use `Ring.create_buf_group()` and let receive completions create the views.

`buf_group.inflight_count` is how many `recv_buf` / `recv_multishot`
SQEs are still armed on this group. It goes up when the SQE is filled
(not at construct, and not while the op is only parked on a full queue)
and down once on the terminal `!MORE` CQE, including when that CQE is
not delivered. It is not `leased_count`: an armed recv that has not
selected a buffer holds no view. `buf_group.in_use()` is true when
either count is non-zero.

`BufGroup.close()` unregisters the provided-buffer ring. An idle group
unregisters immediately. An armed group stays registered until the last
terminal CQE: unregistering that bgid and handing it to a new group lets
the old request write into the new storage. A second `close()` before
that CQE does nothing. `close()` is not thread-safe. `close_mu` pairs
that release with the terminal completion's inflight drop.

Do not arm a new receive on a group you have closed. `close()` does not
interlock with `prepare`. Finalization still frees the group if nothing
called `close()`. To reuse a group, hand it to the cache or broker that
owns it. `close()` does not do that.

`completion.kind` uses `RECV_MULTISHOT` (13) for multishot provided-buffer
receive and `RECV_BUF` (16) for one-shot `prepare_recv_buf()`.

`CompletionKind` values are stable across releases and mirror the C API
constants in `uring_api_completion_kinds.h`. Prefer the enum in Python code;
native clients include the same header and call `completion_kind()` on the
completion object.

The local liburing headers expose more socket-adjacent operations than this
wrapper publishes, but those are intentionally outside the core Python-oriented
surface. Readiness polling is optional for a completion proactor, fixed-buffer
send variants still need a different ownership contract than leased `BufView`
receive, and socket command or NAPI controls are specialised tuning hooks. Those
items are tracked in [ROADMAP.md](ROADMAP.md) rather than implied by `probe()`,
which remains a compact runtime availability check.

When the SQ is full, prepare paths flush pending entries and retry. With
`IORING_SETUP_SQPOLL`, after a second flush that still leaves the queue
completely full, they wait for the kernel poller to free a slot and retry
(not a CQE wait). If some slots are free but fewer than this prepare needs,
that wait would return immediately, so the same path sleeps and retries until
enough slots are free or the deadline passes. Non-SQPOLL rings must free a
slot after one successful flush. If the slots still cannot be obtained,
prepare raises `RuntimeError` — a stuck queue or dead poller, not ordinary
backpressure. A link timeout asks for two free slots through that same path
and does not take either slot until both are free. If `sq_entries` is less
than two, that prepare raises `RuntimeError` immediately: the queue cannot
hold the pair, so this is not a dead poller and nothing is submitted.

## Checking Availability

`io_uring` availability depends on more than the Python package importing
successfully. The kernel, container sandbox, seccomp profile, and process limits
can all affect whether a ring can actually be created.

Use `probe()` when you want a compact availability and capability dictionary:

```python
import uring_api

probe = uring_api.probe()

if probe:
    print("io_uring is available")
    print("capabilities:", probe)
else:
    print("io_uring is not available")
```

Use `is_available()` when you only need a boolean:

```python
import uring_api

if not uring_api.is_available():
    raise RuntimeError("io_uring is not available in this environment")
```

`probe()` creates a tiny temporary ring and closes it right away to test ring
creation with the requested `entries` and `flags`. Targeted capability probes run
once per process and are cached in static variables; later `probe()` calls reuse
those results. If ring creation fails,
it returns an empty dictionary. If it succeeds, the dictionary contains
`"available": True` plus named optional capabilities such as
`"IORING_ACCEPT_MULTISHOT"`, `"IORING_POLL_MULTISHOT"`, `"IORING_RECV_MULTISHOT"`, and
`"IORING_OP_SEND_ZC"` and `"IORING_OP_SENDMSG_ZC"` (version-gated at kernel
6.0 per `io_uring_enter(2)`), and `"IORING_OP_STATX"` (version-gated at 5.6).
Production code should
still handle `OSError` when it creates the real ring because limits or sandbox
policy may differ for larger settings.

Pass setup flags to `probe(flags=...)` to check whether this build and kernel
combination accepts a ring mode before using it for the real ring:

```python
import uring_api

flags = uring_api.IORING_SETUP_SINGLE_ISSUER
probe = uring_api.probe(flags=flags)

if probe:
    print("setup flags accepted")
else:
    print("setup flags rejected")
```

Some flags also impose application-level contracts. For example,
`IORING_SETUP_SINGLE_ISSUER` means callers must **submit** (`io_uring_enter`)
from a single owning thread even on kernels that accept the flag. The owner
is the thread that **created** the ring (same as the kernel). Filling an
SQE is not that: any thread may `prepare` if the SQ has a free slot. A
full SQ enters. An enter the kernel rejects is
`OSError` with `errno` `EEXIST`. Do not set the flag without
`SQPOLL` when a worker needs to enter. A send-all next leg that cannot be
submitted fails that send-all. `submit()` from another task is the same
`OSError`, unless the ring also has `IORING_SETUP_SQPOLL`: the kernel
thread is the issuer, and any thread may publish the tail. Construct the
ring on the event-loop thread; do not create it on a factory thread and
hand it over.

**Caveat:** `SINGLE_ISSUER` without `SQPOLL` plus `serve_completions` workers.
A worker may fill a free slot. The following publish enters and is
`OSError` (`EEXIST`), and that worker stops. A full SQ is the same
error. A send-all next leg that cannot take a slot fails
the send-all. Prefer `flags=0`, or `SQPOLL` (any thread may publish),
when workers must enter. `IORING_SETUP_DEFER_TASKRUN` pins submit and
reap to that same owning thread. A blocking `wait()`, `poll()`, or
`serve_completions()` from another thread is `OSError` when it enters.
A peek publishes the unpublished tail. A non-empty tail enters, and
that enter from another thread is the same `OSError`. An empty
plain-ring tail does not enter, and that peek does not raise.
`break_wait()` does not pre-check and does not raise. Kernels expect
`IORING_SETUP_DEFER_TASKRUN` together with `IORING_SETUP_SINGLE_ISSUER`.

`Ring()` includes `IORING_SETUP_SQPOLL`: a kernel thread issues the
submission queue. Pass `flags=0` for a ring without that poller. Any other
explicit `flags` value is used as given, so OR `IORING_SETUP_SQPOLL` back
in when you add a mode of your own. Construction may raise `OSError` if the
environment rejects the poller (privileges, container policy). There is no
dedicated capability key — `probe(flags=IORING_SETUP_SQPOLL)` checks it.
`probe()` and `is_available()` still use a plain ring. With the poller,
userspace still publishes at the same points: `wait()`, `poll()`, a
`serve_completions` sleep that lands on the floor (including a
nowait-only queue), a full submission queue, and `submit()`. Each of
those calls is `io_uring_submit`. liburing copies the tail
when its userspace head is behind, and it does not enter when that copy
published nothing. `submit()` and `submit_*_sqes` count the SQEs that copy
handed over. They do not count SQEs the poller has not issued yet. A free
slot is a different question: the slot stays occupied until the poller
consumes it, so a full queue
still waits on the kernel head. `prepare` on its own leaves the SQE
invisible until one of those publishes when `always_submit` is off.
The default `Ring()` is SQPOLL, so omitted `always_submit` is on and
that fill publishes immediately. Pass `always_submit=False` to keep
the SQE unpublished until a later publish.
`close()` then waits until the poller has consumed SQEs already
published, and only then unmaps the ring. Unpublished SQEs are still
dropped. A stuck poller raises `RuntimeError` and leaves the ring open.
When the SQ is full and the poller has not yet freed a slot,
prepare waits with the GIL released but still under the ring mutex
(up to a few seconds). Other Python threads can run during that wait.
They cannot prepare, submit, or unmap this ring until the waiter
finishes. `IORING_SETUP_SINGLE_ISSUER` does not restrict that
publish. The lock policy is [Ring mutex](docs/RING_LOCK.md).

The compiled liburing version fields report the header version used to build the
binary extension. This is useful in CI because Linux distribution images can
compile the same Python package against different liburing development packages
while still running on the hosted runner's kernel.

`prepare_send_zc()` and `prepare_sendmsg_zc()` are best gated with
`probe()["IORING_OP_SEND_ZC"]` and `probe()["IORING_OP_SENDMSG_ZC"]`. Both
entries use the documented kernel 6.0 floor via `uname(2)`. Zerocopy can still
complete with `ENOTSUP` or `EOPNOTSUPP` for some protocols (for example
`AF_UNIX` on WSL); higher layers should route those sockets through copying
send paths. If your CI image is expected to support zerocopy on inet sockets,
make that expectation explicit:

```bash
uv run --active python - <<'PY'
import uring_api

probe = uring_api.probe()
print(probe)
raise SystemExit(0 if probe.get("IORING_OP_SEND_ZC") and probe.get("IORING_OP_SENDMSG_ZC") else 1)
PY
```

If the native extension cannot be imported after installation, importing
`uring_api` still succeeds and `probe()` returns `{}`. Source builds with
unsupported native dependencies warn and install the pure Python wrapper without
`_uring_api`.

The `IORING_ACCEPT_MULTISHOT` capability uses a runtime operation probe rather
than a kernel version check. It creates a private temporary ring and loopback
listener, submits one multishot accept request, connects a local client, and
checks whether the first accept completion keeps the request armed. If the build
headers do not expose the helper flag, the capability simply reports `False`.

The `IORING_POLL_MULTISHOT` capability uses a runtime operation probe. It creates
a private socket pair, submits one multishot poll for `POLLIN`, writes one byte
to the peer, and reports `True` only if the first completion reports readiness
and keeps the request armed with `IORING_CQE_F_MORE`. Gate
`prepare_poll_multishot()` on this entry; one-shot `prepare_poll()` and
`prepare_poll_remove()` are treated as baseline poll surface.

The `IORING_RECV_MULTISHOT` capability is also checked with a runtime operation
probe because it requires newer kernel support than multishot accept. It creates
a private socket pair and provided-buffer ring, submits one multishot receive,
sends one byte, and reports `True` only if the first completion selects a buffer
and keeps the request armed with `IORING_CQE_F_MORE`.

## Initialising a Ring

The current wrapper exposes the native ring lifecycle. A ring is a file
descriptor plus shared submission/completion queues owned by the process.

```python
import uring_api

with uring_api.Ring(entries=8) as ring:
    print("fd:", ring.fd)
    print("kernel features:", ring.features)
    print("submission entries:", ring.sq_entries)
    print("completion entries:", ring.cq_entries)
```

`entries` is the requested submission queue depth. The kernel may round or size
the actual submission and completion queues, so inspect `sq_entries` and
`cq_entries` after initialisation if the exact capacity matters.

Pass `flags=` to request setup modes that were accepted by `probe(flags=...)`:

```python
import uring_api

flags = uring_api.IORING_SETUP_SINGLE_ISSUER

if uring_api.probe(flags=flags):
    with uring_api.Ring(entries=8, flags=flags) as ring:
        ...
```

The constructor passes these flags to `io_uring_queue_init_params()` for the
real ring. The application is still responsible for the contracts implied by
each flag. `IORING_SETUP_SINGLE_ISSUER` requires submissions to come from
the owning thread. With `IORING_SETUP_SQPOLL` the kernel thread is the
issuer, so any thread may `submit()`. The extension does not pre-check
the flag. A forbidden `io_uring_enter` raises `OSError`.

If initialisation fails, the constructor raises `OSError`:

```python
import errno
import uring_api

try:
    ring = uring_api.Ring(entries=256)
except OSError as exc:
    if exc.errno == errno.EPERM:
        raise RuntimeError("io_uring is blocked by seccomp or policy") from exc
    if exc.errno == errno.ENOMEM:
        raise RuntimeError("io_uring could not allocate or pin the requested resources") from exc
    raise
else:
    try:
        print(ring.fd)
    finally:
        ring.close()
```

## Threading Model

`Ring` deliberately stays close to liburing's shared-ring model, but the Python
object adds native locking around the parts that matter for normal use.
Submission-queue fill, publish, and unmap share one ring mutex. That mutex
stays held if the calling thread drops the GIL. A contended acquire of
that mutex drops the GIL, so a waiter cannot pin the interpreter while
the holder has already released it.

The intended baseline is simple:

- one thread may reap completions with `wait()`;
- a side thread blocks in `poll()` and, once it returns, signals the
    owning thread. `poll()` is `wait()` that leaves when a copy is queued,
    without running the callback. The copy stays on the queue and the exit
    wakes a worker. The owning thread's `wait(0)` delivers it. `poll()`
    publishes the unpublished tail, then waits. A blocking
    `poll()` sleep stays in the awake count and does not publish again.
    See [Auto-submit](docs/AUTO_SUBMIT.md).
    A peek that publishes a non-empty tail enters. An empty plain-ring
    tail does not enter, and that peek does not fail a setup flag;
- other threads may call `construct_*` / `prepare_*`, `create_buf_group()`,
    and `break_wait()`. `poll()` follows the same caller-thread rules as `wait()`.
    An enter the kernel rejects is `OSError`;
- `break_wait()` is safe to call while another thread is blocked in `wait()`
    or `poll()`. It does not raise for `SINGLE_ISSUER` or `DEFER_TASKRUN`.
    With nobody inside `io_uring_enter` it returns without entering;
- multiple concurrent `wait()` calls are serialised by the `Ring` object;
- alternatively, callers may start their own Python threads and have each one
    call `serve_completions()` to wait for completions and call the callback
    directly.

Rings created with `IORING_SETUP_DEFER_TASKRUN` pin submit and reap to the
creating thread. `wait()`, `poll()`, and `serve_completions()` raise
`OSError` when they enter from another thread. A peek publishes the
unpublished tail. A non-empty tail enters. An empty plain-ring tail does
not enter, and that peek does not raise. `break_wait()` does not raise.

`break_wait()` ends the host park. A client either blocks in `wait()`,
or blocks in `poll()` and then runs `wait(0)` to deliver. One leave
flag covers that park, including a sole `wait()`, and it sticks if the
call has not entered yet. The broadcast wakes a participant blocked
on a copied CQE. A best-effort internal NOP (not a user completion)
is posted when that call is already inside `io_uring_enter`, which is
what lets the reaper return on an empty CQ. `poll()` and `wait()`
share the flag and the enter mark. Whichever call runs clears the
flag on the way out, including a zero timeout, so a pending break
does not survive into the next call.
A `serve_completions()` worker blocked in the kernel is not NOP'd by
`break_wait()`: the leave flag is enough for the host park, and the
workers keep reaping. `stop_serving()` posts that NOP itself so a
worker blocked in the kernel can observe stop. The NOP does not set
the leave flag.

`skip_owner_break_wait` is fixed when the ring is created (default true).
A `break_wait()` from the creating thread does nothing unless that thread
is already inside `wait()` or `poll()`. It looks at queued work before it parks,
so an early wake would only make the next call return empty. A call from
any other thread sets the same leave flag. Pass
`skip_owner_break_wait=False` when another thread is the waiter, as in an
inline `wait_async` host: the creating thread must be able to arm the wake
before that other thread parks. Honouring the call only once a waiter is
already inside the kernel would drop the early wake. Assigning
`ring.skip_owner_break_wait` raises `AttributeError`. `stop_serving()`
asks the workers to quit and posts its NOP from the creating thread.
`wait()` and `poll()` ignore that call. They leave on `break_wait()`
or their deadline, the same way those sleeps are sliced, whether or
not a service thread has joined.

`auto_break` is also fixed when the ring is created (default false).
When it is true, a user-visible callback latches the same leave as
`break_wait()` once the copy queue is empty. A later silent copy can be
the delivery that empties it. A callback that raises still counts.
The host `wait()` then returns, including when a `serve_completions()`
worker ran the callbacks. A silent-only burst does not count, so a
nowait or a skipped success still leaves the park in place. `poll()`
does not run callbacks and is unchanged. Assigning `ring.auto_break`
raises `AttributeError`.
A host that wants `wait()` to return after completions, such as an
asyncio proactor, can set the flag and leave `break_wait()` out of the
callbacks.

`always_submit` is fixed when the ring is created. Omit it, or pass
`None`, and the value follows SQPOLL: true when that setup bit is set,
false otherwise. When it is true, filling an SQE also publishes the
unpublished tail. On SQPOLL that publish is a tail store. On a plain
ring it is an enter, so the default stays off there. Pass
`always_submit=False` to keep lazy publish on SQPOLL, or
`always_submit=True` to publish after each fill on a plain ring.
`ring.always_submit` reads the resolved value. A parked conflict-FIFO
op is not filled yet, so it stays unpublished until a later copy.
If that automatic publish fails, the fill still stands and the next
`submit()`, `wait()`, or `poll()` reports the enter.
Assigning `ring.always_submit` raises `AttributeError`.

An enter the kernel rejects is `OSError` on that worker. `poll()`
publishes the unpublished tail. Which sleep publishes is
[Auto-submit](docs/AUTO_SUBMIT.md).

`wait()` is the host's entry into the same reap loop as
`serve_completions()`. While workers are running the caller competes
for the harvest and runs callbacks. With no service thread it is the
sole reaper. `Ring.running` is true for the whole call, and for
`poll()` the same way. It stays true while a service thread is inside
`serve_completions()`. `Ring.server_count` is how many of those calls
are inside. `wait()` and `poll()` are not counted. The stop flag stays
set until `reset_serving()`, so a worker that has not entered yet still
returns. A service thread may start during the call.
A second `wait()` still cannot. A callback must not
call `wait()`, `poll()`, or `serve_completions()`. A positive timeout is the longest
the call may block waiting. Callback delivery sits outside that bound,
so the call can run longer than the timeout. It may also return sooner.
A zero timeout does not block: it peeks while the completion queue has
entries, runs those callbacks, and returns when a peek finds none.
`poll()` uses that same bound on its park. `wait()` returns `None`
either way. Blocking sleeps are 100ms slices,
so `SIGINT` raises `KeyboardInterrupt` without one long kernel wait,
including when `timeout` is `None`. A `wait(0)` peek that returns `EINTR`
runs the same check and peeks again. That retry does not block.
A handler that returns does not end the call, unless `auto_break` is on.
Many threads may call `break_wait()`, but only one host may be in
`wait()` at a time. Concurrent `wait()` calls are not supported.

If the submission queue is full, the NOP may be omitted and `break_wait()` still
succeeds: a full SQ means outstanding work, so a real CQE will arrive soon
enough. The missing NOP does not leave that waiter stuck.

The NOP is not a broadcast to worker threads. Serve workers that drain a wake CQE
treat it as an empty/internal batch and continue.

Serving workers and a joined `wait()` share one reap loop. `wait()` with a
delivery callback joins that loop as another participant. It has a deadline
and a leave flag, and it is not a service worker. The unique kernel waiter
peeks every completion already in the completion queue and copies each one
onto a work FIFO. Every participant then pulls one copy and runs it to
completion (package, `Ring.callback`, and any follow-up SQE that fits). A
lone `wait()` pulls against itself. `stop_serving()` and `break_wait()`
take effect after the copies from that reap have been delivered.
`break_wait()` makes that `wait()` return `None` and leaves the workers
running. `wait()` and `serve_completions()` start without a ring callback.
A completion that has neither its own callback nor a ring callback raises
`RuntimeError` when it is delivered. Set `Ring.callback`, or the C ring
callback, before `wait()` or `serve_completions()`. Changing either while
that call is active is undefined. The call keeps the callback it read at
entry. `poll()` is that same loop and leaves when a copy is
queued, without running the callback. The exit wakes a worker to take it.
Each worker calls
`serve_completions()`, then loops until `stop_serving()` asks the service
to exit. Other threads never enter the completion queue. Under
`SINGLE_ISSUER` without `SQPOLL`, a worker that publishes gets `OSError`
(see the setup-flags caveat).
`stop_serving()` sets the stop flag, wakes queue waiters, and posts a
NOP so a worker blocked in the kernel wait can observe stop and exit.
It does not end `wait()` or `poll()`. The caller owns the threads, so the
caller must join them before closing the ring; `close()` and `__exit__()` raise
while completion service is still active. The stop flag stays set until
`reset_serving()`, so a worker that has not entered yet still returns.
Join the workers you stopped, then `reset_serving()`, before starting
another set. `reset_serving()` raises `RuntimeError` while a worker is
still inside. If a delivery
callback raises, the ring invokes `exception_handler` when one is set. The handler
receives a context dict with `message`, `exception`, `ring`, and `completion`
(the CQE being delivered). When the handler returns normally, that worker
continues serving. When no handler is set, or the handler itself raises,
`serve_completions()` exits with the exception; only that worker stops — other
serving workers keep running until `stop_serving()`. A kernel wait that
returns without a completion checks pending signals. On a worker thread
that does nothing. On the main thread `SIGINT` raises `KeyboardInterrupt`
from that `serve_completions()` call. `io_uring_wait_cqe` returns `EINTR`,
so the wait does not have to be sliced for that. The host's own sleeps
stay at 100ms because its condvar wait does not return `EINTR`.

Native C clients can register a worker-thread callback through the C API.
Delivery calls the completion's native function when that slot holds one,
then its Python callable. Otherwise a C ring callback, when present, is
called instead of `Ring.callback`. `completion_set_c_callback` and
`completion_set_callback` write that one slot; setting either kind
replaces the other. Set it after construct and before `ring_prepare`.

```python
import uring_api
import threading


def delivered(completion):
    print(completion.user_data, completion.res, completion.result)


with uring_api.Ring() as ring:
    ring.callback = delivered
    threads = [threading.Thread(target=ring.serve_completions) for _ in range(2)]
    for thread in threads:
        thread.start()
    try:
        ring.prepare_recv(fd, bytearray(4096), 0, 200)
        ring.submit()
    finally:
        ring.stop_serving()
        for thread in threads:
            thread.join()
```

`close()` is still an owner-coordinated shutdown operation for submissions. Do
not close a ring while another thread may submit new user operations.

## C API

Native clients can include `uring_api_capi.h` and import `_uring_api._C_API` with
`PyCapsule_Import()`. Use `uring_api.get_include()` to find the installed header
directory when compiling an extension module.

The capsule currently exposes:

- `abi_version`, `struct_size`, and `feature_flags` for compatibility checks.
  While the package remains pre-release, `abi_version` stays at **1** but the
  function table may be reordered or extended; clients should compare
  `struct_size` and null-check pointers they rely on. C clients construct,
  then `ring_prepare()`. `ring_construct_*_multishot` does not take
  `base_sequence`; set `completion.sequence` after construct. Python
  construct/prepare accept optional `base_sequence` after `user_data`.
  A C completion callback receives one `Completion` per call. Python
  `Ring.prepare_*` is construct+prepare sugar with cargo then `user_data`.
  Rebuild any out-of-tree C client that cached `offsetof` values;
- `compiled_liburing_major` and `compiled_liburing_minor` for build-time header
    visibility;
- `probe(entries, flags)`, which returns a new reference to the same flat
    availability and capability dictionary as `_uring_api.probe()`;
- `ring_new()` (omits `always_submit`, so an SQPOLL ring publishes after
    each fill and a plain ring stays lazy), lifecycle helpers, metadata
    helpers, `ring_construct_*()` for every waitable op, `statx_st_size()`,
    `ring_prepare()`,
    `completion_prepared()`, `completion_arm_link_timeout()` (any completion,
    before `ring_prepare`; `prepare` links the timeout SQE; `send_all`
    reapplies that same relative timeout on each leg, not as a drain deadline;
    `UringApiTimespec` is `tv_sec` plus `tv_nsec` in `0..999999999`, and
    `{0, 0}` is already expired; Python `Completion.timeout` stores the same
    value, in seconds),
    `completion_skip_success()`, `completion_set_skip_success()`,
    `completion_skip_all()`, `completion_set_skip_all()`,
    `ring_break_wait()`, `ring_wait()` (returns `None`), and `ring_poll()`
    (leaves a queued copy, runs no callback, publishes the unpublished
    tail);
- **not yet:** `BufGroup` lifecycle over the C API (`create_buf_group`,
    `close`). Provided-buffer constructs take
    a Python `BufGroup` object; manage groups from Python until that surface is
    added (see `ROADMAP.md`);
- `ring_set_callback()`, `ring_set_exception_handler()`, `ring_set_c_callback()`,
    `ring_serve_completions()`, `ring_stop_serving()`, and `ring_reset_serving()`
    for completion-service control;
- `completion_check()`, `completion_user_data()`, `completion_set_user_data()`,
    `completion_take_user_data()`, `completion_callback()`,
    `completion_set_callback()` (the per-SQ Python callable; `None` clears
    either kind), `completion_c_callback()`, `completion_set_c_callback()`
    (the native function in that same slot; `NULL` clears either kind).
    Set either before `ring_prepare`,
    `completion_res()`, `completion_flags()`, `completion_sequence()`,
    `completion_set_sequence()`, `completion_result()`, and
    `completion_kind()` for native completion inspection. Kind values match
    `URING_API_COMPLETION_KIND_*` in `uring_api_completion_kinds.h` and
    `CompletionKind` in Python;
- `ring_set_nowait_error_handler()` and `ring_submit()` (flush prepared SQEs).
    Tagged nowait is `completion_set_skip_all` then `ring_prepare`; error-only
    delivery is `completion_set_skip_success` then `ring_prepare` (no dedicated C
    nowait slots). A full SQ always enters. `ring_wait()` and
    `ring_poll()` publish the unpublished tail. A blocking `ring_wait()`
    and a `serve_completions` thread also publish when a sleep lands on
    the publish floor. An SQPOLL ring also publishes it when a callback
    returns. See `docs/AUTO_SUBMIT.md`.
    `ring_stats()` fills `UringApiRingStats` with the same counters as `Ring.stats()`.

Check `URING_API_CAPI_FEATURE_CORE` before calling the function table. The flag
describes the capsule API surface, not runtime kernel support for individual
operations. Use `probe()` to check whether this process can create a ring and to
read runtime support for optional operation helpers from the returned flat
dictionary. A C completion callback receives the ring object, one user-visible
`Completion` per call, and the supplied `user_data`. Return `0` for success;
return a negative value with a Python exception set so the current
`serve_completions()` call exits with that error (other workers are not
stopped). Callback pointers must
not be changed while `serve_completions()` workers are active.

## Choosing Ring Sizes

Ring sizing is about queue depth, not payload buffer size. A modest application
can start with a small number of in-flight operations; a server usually wants
enough entries to cover its expected concurrent I/O without constantly draining
and refilling the ring.

Typical starting points:

| Use case | Suggested entries | Notes |
| --- | ---: | --- |
| Availability probe | 2 | Enough to prove the kernel will create a ring. |
| Modest local I/O | 8-32 | Good for simple tools and initial experiments. |
| Concurrent client work | 64-256 | Enough room for batches without large memory pressure. |
| Server-style I/O | 512-4096 | Needs deliberate resource-limit checks and backpressure. |

`UringProactor` still defaults to `entries=8` (modest / test size). Production
rings should pick from this table and may want `IORING_SETUP_CQSIZE` so a
multishot burst does not overflow the CQ. Create-time depth, `CQSIZE`,
`COOP_TASKRUN`, and recv/send hints (`POLL_FIRST`, `SOCK_NONEMPTY`) are
tracked in [ROADMAP.md](ROADMAP.md) under **Setup flags and SQ/CQ sizing**.

Ring entries and provided-buffer pools should be configured separately:

- ring entries control how many operations can be submitted or completed at
  once;
- `create_buf_group()` registers a provided-buffer ring whose storage stays
  pinned for receive operations that select buffers from that group;
- large provided-buffer pools can exceed `RLIMIT_MEMLOCK` even when ring
  creation itself succeeds.

`uring-api` does not yet expose fixed-buffer registration for send-side fixed
zero-copy variants. When that is added, treat it as a separate pool from
caller-owned `BufGroup` rings.

That distinction matters. During probing, a 64 MiB fixed-buffer pool exceeded a
default 64 MiB memlock limit because the limit must cover the pinned payload
memory plus kernel/accounting overhead.

You can inspect the process limit before choosing `BufGroup` sizes:

```python
import resource

soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)

print("memlock soft limit:", soft)
print("memlock hard limit:", hard)
```

Size provided-buffer pools explicitly rather than assuming the largest useful
value is safe:

```python
buffer_size = 16 * 1024
buffer_count = 256
pool_bytes = buffer_size * buffer_count

print("planned pinned buffer pool:", pool_bytes)
```

Good default `create_buf_group()` profiles would look something like:

| Profile | Ring entries | Buffer size | Buffer count | Pinned bytes |
| --- | ---: | ---: | ---: | ---: |
| modest | 32 | 16 KiB | 64 | 1 MiB |
| interactive | 128 | 16 KiB | 256 | 4 MiB |
| server | 1024 | 64 KiB | 1024 | 64 MiB |

The server profile is intentionally near the common default memlock limit on
some systems. In practice, leave headroom or raise the limit before registering
that much memory.

## Containers and Limits

Containers may block `io_uring_setup()` even when the host kernel supports it.
For example, Docker's default seccomp profile commonly rejects ring creation
with `EPERM`. A less restricted profile may be required for development.

Large `BufGroup` pools may also require raising `RLIMIT_MEMLOCK`. Prefer smaller
buffers while developing the operation model, then make server profiles opt-in
and explicit.

## Build Requirements

`uring-api` links against system `liburing`:

```bash
sudo apt install liburing-dev
```

The native extension requires `liburing >= 2.4`. Older headers do not expose the
version macros we use for build-time validation, and they also predate the data
and ring entry helpers used by the extension. On Ubuntu, that means
`ubuntu-23.10` or newer from distro packages; `ubuntu-22.04` needs a newer
liburing installed from another source to build `_uring_api`.

The extension uses multi-phase module initialisation and declares itself safe to
import without enabling the GIL on free-threaded CPython builds.
