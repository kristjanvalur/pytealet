# uring-api Roadmap

`uring-api` currently targets a deliberately small `liburing >= 2.4` surface:
ring creation, probe/version reporting, Python-oriented socket operations,
completion waiting, and caller-owned completion service workers. The basic
socket I/O surface is now complete for the intended proactor baseline. This
roadmap tracks newer liburing and kernel features that remain optional,
specialised, or only worth exposing if they can keep a clear Python ownership
model.

The bias here is practical server I/O: features that improve socket throughput,
reduce completion overhead, or let applications adapt queue pressure should come
before broad opcode coverage. Remaining socket-adjacent work should not be read
as a gap in the baseline API unless it supports a Python-friendly ownership
contract.

## Current Socket Surface

The wrapper currently exposes these socket-oriented operations. Each waitable
op has `construct_*` (no SQE) and `prepare_*` (construct + prepare); names
below are the `prepare_*` helpers:

- `prepare_recv()` / `IORING_OP_RECV`
- `create_buf_group()` / caller-owned provided-buffer rings (`BufGroup`)
- `prepare_recv_buf()` / `IORING_OP_RECV` with caller-owned `BufGroup`, delivering
  leased read-only `BufView` results
- `prepare_recv_multishot()` / `IORING_OP_RECV` with `IORING_RECV_MULTISHOT`
  and caller-owned `BufGroup`, delivering leased `BufView` results per CQE
- `prepare_recvmsg()` / `IORING_OP_RECVMSG`
- `prepare_send()` / `IORING_OP_SEND`
- `prepare_send_all()` / synthetic drain of one buffer via repeated
  `IORING_OP_SEND` (one waitable; partial CQEs consumed internally). The
  per-fd conflict FIFO serialises send/close/shutdown on a busy fd. See
  `docs/SEND_ALL.md`. Zero-copy send-all is still open: two CQEs per partial
  plus a buffer pin until NOTIF.
- `prepare_send_zc()` / `IORING_OP_SEND_ZC`, retaining the submitted buffer
  until the `Completion` is destroyed. The ring drops its reference on the
  internal `IORING_CQE_F_NOTIF`. The operation CQE is the send result, so a
  `memoryview` of the payload can stay exported afterwards and
  `memoryview.release()` can fail. Mutable buffers stay legal; leave them
  unchanged until the export ends.
- `prepare_sendto()` / `IORING_OP_SEND`
- `prepare_sendmsg()` / `IORING_OP_SENDMSG`
- `prepare_sendmsg_zc()` / `IORING_OP_SENDMSG_ZC`, retaining the submitted
  `msghdr` buffer on the same terms as `prepare_send_zc()`: until the
  `Completion` is destroyed, after the internal `IORING_CQE_F_NOTIF`
- `prepare_accept()` / `IORING_OP_ACCEPT`
- `prepare_accept_multishot()` / `IORING_OP_ACCEPT` with `IORING_ACCEPT_MULTISHOT`
- `prepare_connect()` / `IORING_OP_CONNECT`
- `prepare_shutdown()` / `IORING_OP_SHUTDOWN`
- `prepare_close()` / `IORING_OP_CLOSE`, for caller-owned raw fds
- `prepare_socket()` / `IORING_OP_SOCKET`, returning a caller-owned raw fd
- `prepare_cancel()` / `IORING_OP_ASYNC_CANCEL`, for pending request handles
- `prepare_poll()` / `IORING_OP_POLL_ADD`
- `prepare_poll_multishot()` / `IORING_OP_POLL_ADD` with `IORING_POLL_MULTISHOT`
- `prepare_poll_remove()` / `IORING_OP_POLL_REMOVE`, for multishot poll handles

Basic regular-file I/O is also exposed:

- `prepare_read()` / `IORING_OP_READ`, with an explicit file offset
- `prepare_write()` / `IORING_OP_WRITE`, with an explicit file offset
- `prepare_openat()` / `IORING_OP_OPENAT`, returning a caller-owned fd; path
  strings are copied into completion-owned heap state for the submission lifetime

This is the complete basic Python-oriented socket surface for the low-level
package. It covers ordinary byte I/O, message I/O, zero-copy send lifetimes,
listener accept, multishot accept, caller-owned provided-buffer receive with
leased `BufView` delivery (one-shot and multishot), connection setup,
shutdown, fd creation/close, handle-based cancellation, readiness polling
for any pollable file descriptor, positional file read/write, and async
`openat` for caller-owned fds.

The local liburing headers also expose helpers that are not part of this
baseline. `io_uring_prep_openat2()` covers extended open resolve flags.
`prepare_statx()` now covers async metadata via `io_uring_prep_statx()`.
Fixed-buffer zero-copy
sends still require a different ownership contract than caller-owned `BufGroup`
rings and leased `BufView` results.

## Kernel Support Notes

Most currently exposed methods are baseline one-shot io_uring operations in the
installed liburing documentation. The man pages do not call out special kernel
version gates for the simple forms of `recv`, `send`, `sendto`, `recvmsg`,
`sendmsg`, `accept`, `connect`, `shutdown`, `close`, `NOP` wakeups, completion
waiting, or basic user-data cancellation.

The caveats are attached to optional variants, specialised optimisations, or
operations that intentionally stay outside the basic Python surface:

- `prepare_cancel()` uses basic user-data cancellation. The documented extended
  cancel flags are newer: `IORING_ASYNC_CANCEL_ALL`, `IORING_ASYNC_CANCEL_FD`,
  and `IORING_ASYNC_CANCEL_ANY` are available since kernel 5.19;
  `IORING_ASYNC_CANCEL_FD_FIXED` is available since kernel 6.0.
- `prepare_accept()` exposes one-shot accept. `prepare_accept_multishot()` exposes
  multishot accept, available since kernel 5.19. Both accept methods expose
  accept flags, so proactor users can request `SOCK_NONBLOCK | SOCK_CLOEXEC` for
  accepted sockets. Direct-descriptor accept still needs registered files and is
  not exposed because normal Python sockets use ordinary process fds.
- `prepare_recv()` and `prepare_recvmsg()` expose one-shot receive.
  `create_buf_group()`, `prepare_recv_buf()`, and `prepare_recv_multishot()`
  expose caller-owned provided-buffer rings and leased `BufView` delivery.
  Multishot receive is available since kernel 6.0.
  `probe()` includes a targeted `"IORING_RECV_MULTISHOT"` runtime capability
  entry because it is newer than multishot accept and depends on provided-buffer
  support. Receive/send polling hints such as
  `IORING_RECVSEND_POLL_FIRST` and `IORING_CQE_F_SOCK_NONEMPTY` are available
  since kernel 5.19, but they are optimisation hints rather than required
  baseline behaviour (tracked under **Setup flags and SQ/CQ sizing**).
- `prepare_send_zc()` exposes basic `io_uring_prep_send_zc()`. The normal
  operation CQE is delivered to Python; the separate `IORING_CQE_F_NOTIF`
  notification CQE is consumed internally because it only closes the ring's
  reference. The buffer export ends when the `Completion` is destroyed, so
  `memoryview.release()` can fail after the send result. `bytes` cannot be
  overwritten during that window. Mutable buffers such as `bytearray` stay
  accepted; the caller leaves them unchanged until the export ends. Copying
  them into `bytes` would drop zero-copy, and a readonly view does not freeze
  the underlying object. The fixed-buffer variant does not fit the current
  caller-owned buffer model.
- `prepare_sendmsg_zc()` exposes `io_uring_prep_sendmsg_zc()` with the same
  operation-CQE plus notification-CQE lifetime split. `probe()` reports
  `"IORING_OP_SEND_ZC"` and `"IORING_OP_SENDMSG_ZC"` via the documented kernel
  6.0 floor; protocol-specific `-EOPNOTSUPP` (for example `AF_UNIX`) is handled
  in higher layers rather than by a runtime zerocopy submission probe.
- `prepare_socket()` uses `IORING_OP_SOCKET`, which is a newer socket opcode even
  though the installed man page does not give a precise kernel version. `probe()`
  now includes a targeted `"IORING_OP_SOCKET"` runtime capability entry by
  submitting a private socket creation request and closing the returned fd if it
  succeeds.
- `prepare_poll()` exposes one-shot `io_uring_prep_poll_add()`. One-shot poll and
  `prepare_poll_remove()` are treated as baseline poll surface and are not probed
  separately.
- `prepare_poll_multishot()` exposes `io_uring_prep_poll_multishot()`. `probe()`
  includes a targeted `"IORING_POLL_MULTISHOT"` runtime capability entry because
  multishot poll is newer than one-shot poll. Successful poll completions expose
  the event mask as `result == res`.

Keep `probe()` focused on runtime capabilities that higher layers may need to
branch on. Ring creation is the broad availability check; targeted entries are
appropriate for operations that are either optional or known to vary across
kernels and liburing builds.

## Priorities

### 1. Queue resizing

`io_uring_resize_rings()` landed in liburing 2.9 and is available with kernel
6.13. It allows resizing SQ and CQ rings after creation, which is useful when a
server discovers that its initial completion queue was too small for real load.

A first low-level API could look like:

```python
ring.resize(sq_entries=None, cq_entries=None, clamp=True)
```

Expose the primitive first. Callers can then grow after observing queue
pressure. Initial SQ/CQ depth and create-time `IORING_SETUP_CQSIZE` are a
separate, cheaper experiment — see **Setup flags and SQ/CQ sizing** below.

Important constraints:

- kernel 6.13 or newer is required;
- the ring must be created with `IORING_SETUP_DEFER_TASKRUN` (kernel
  `-EINVAL` otherwise). That flag requires `IORING_SETUP_SINGLE_ISSUER`,
  so resize is a **single-issuer, single-consumer** feature;
- resize from a non-owner thread on a `SINGLE_ISSUER` ring is `-EEXIST`;
- resizing a CQ that is already in overflow is not legal;
- liburing currently does not support resizing rings created with
  `IORING_SETUP_NO_MMAP`, even though the kernel can;
- recent liburing releases include resize cleanup fixes, so CI should exercise
  the exact liburing versions we claim to support.

That ring shape is usable today: any thread may **prepare** if an SQ slot
exists; only the owner **enters**. Fill-wait parks a non-issuer that would
have to enter. The owner is therefore the only thread that can `resize()`,
which matches the kernel contract.

Open design questions for the primitive:

- Should `Ring` expose `resize()` only, or also an `is_resize_supported()` helper?
- Should `probe()` report resize capability by trying a tiny resizable ring?
- Should `UringProactor` default to a resize-friendly setup (`SINGLE_ISSUER` |
  `DEFER_TASKRUN`) once resize is exposed? Only `SyncUringProactor` (inline
  `wait()`) can honour that without an issuer thread.

#### Automatic resize

Once the primitive works, grow the rings on SQ-full / CQ pressure up to a
cap, instead of treating a small create-time `entries=` as a hard ceiling.

Sketch:

```python
with uring_api.Ring(
    entries=32,
    flags=uring_api.IORING_SETUP_SINGLE_ISSUER | uring_api.IORING_SETUP_DEFER_TASKRUN,
    auto_resize=True,
    max_entries=4096,
) as ring:
    ...
```

`auto_resize` off (default) keeps today's behaviour. When on:

- **SQ full** (after the usual flush / SQPOLL wait): the
  **issuer** grows SQ to the next power of two, not past `max_entries`, then
  retries `get_sqe_try`. If already at the cap, existing backpressure applies
  (`RuntimeError` if the queue still cannot free a slot).
- **CQ pressure:** grow CQ the same way, keeping it at least as large as the
  default ~2× SQ (or the `CQSIZE` ratio used at create). Grow **before**
  overflow: the kernel will not resize an already-overflowed CQ.
- Grow SQ and CQ together when SQ grows, so a larger batch does not overflow
  a leftover-small CQ.
- Non-issuer `prepare` still does **not** resize. Growing the ring
  enters, and a forbidden enter is `OSError`. A full SQ is that error.
  The issuer's next `submit()` / `wait()` can grow, then retry.

This is not an SQ-full FIFO. The send-all conflict FIFO stays as it is;
auto-resize only raises the kernel rings' ceiling. Create-time
`entries=` remains the starting size (cheap to keep small for tests and
idle processes).

Open questions for the policy:

- Grow SQ and CQ independently, or always together?
- Trigger CQ growth from what signal, if overflow is already too late?
- Grow only from a thread whose enter the kernel accepts? A rejected
  enter is `OSError`.
- `tealetio` default once a proactor can honour single-issuer /
  single-consumer?

### 2. Provided-buffer receive status

Caller-owned provided-buffer receive is implemented. `Ring.create_buf_group()`
registers a provided-buffer ring. `prepare_recv_buf()` and
`prepare_recv_multishot()` both require that `BufGroup` and deliver read-only
`BufView` completion results. Non-empty views keep the selected buffer alive
until the last exported `memoryview` is released, then recycle the buffer back
to the ring. EOF (`res == 0`) also returns an empty `BufView` with
`length == 0` rather than `bytes`.

**TODO — C API BufGroup surface:** the capsule can submit with a borrowed
`PyObject *buf_group`, but it does **not** create, close, or own `BufGroup`
lifetimes. Python has `create_buf_group()` and `BufGroup.close()`. A cache
keeps a group by holding the object; `close()` unregisters it. When pure-C
owners need the same contract, append vtable entries such as
`ring_create_buf_group`, `buf_group_close`, and the usual getters
(`buffer_size`, `leased_count`, …). Check `struct_size` /
null pointers; no need to bump pre-release `abi_version` solely for appends.

```python
buf_group = ring.create_buf_group(buffer_size=16384, buffer_count=256)
pending = ring.prepare_recv_buf(fd, buf_group, user_data=token)
seen = []
ring.callback = seen.append
ring.wait()
completion = seen[0]
view = memoryview(completion.result)
try:
    process(view)
finally:
    del view
```

Use `prepare_recv_multishot()` when one submission should produce many leased
views until EOF, cancellation, or `-ENOBUFS`:

```python
handle = ring.prepare_recv_multishot(fd, buf_group, 0, token)
seen = []
ring.callback = seen.append
ring.wait()
completion = seen[0]
view = memoryview(completion.result)
try:
    process(view)
finally:
    del view
ring.prepare_cancel(handle)
```

When the buffer ring is exhausted, multishot receive terminates with
`-ENOBUFS`. Return leased buffers to the ring and submit a new multishot
receive; higher layers such as `tealetio.UringProactor` resubmit automatically
and surface buffer pressure to consumers.

### 3. Multishot receive status

`io_uring_prep_recv_multishot()` is available since kernel 6.0 and pairs with
provided buffers. One submission can produce many completions until the kernel
clears `IORING_CQE_F_MORE`, the stream ends, the operation is cancelled, or the
buffer ring runs dry.

The Python API is implemented on the leased `BufView` model only. Delivered
multishot completions carry `sequence` numbers because worker-thread delivery
can be out of order even though CQEs are reaped in order. Recv multishot uses
that value to reconstruct stream order across resubmits after `-ENOBUFS`; accept
multishot carries the same ordinal for symmetry even though accept ordering has
less semantic weight.

Callers must drop exported memoryviews (or call `memoryview.release()`) before
the kernel buffer can be recycled.

The completion object still needs enough flag helpers to decode:

- whether `IORING_CQE_F_MORE` is set;
- the selected buffer ID;
- socket non-empty hints;
- receive bundle metadata when supported.

Kernel gates worth tracking:

- multishot receive: kernel 6.0;
- `IORING_RECVSEND_POLL_FIRST` and `IORING_CQE_F_SOCK_NONEMPTY`: kernel 5.19;
- recv bundles: kernel 6.10.

### 4. Multishot accept status

`io_uring_prep_multishot_accept()` is available since kernel 5.19 and is a clear
server-performance enhancer. One accept request can produce accepted sockets as
connections arrive, again using `IORING_CQE_F_MORE` to indicate whether the
request remains active.

The kernel documents that a shared `addr`/`addrlen` buffer is unsafe across
multiple multishot legs: a later accept can overwrite the peer sockaddr before
earlier CQEs are processed. `prepare_accept_multishot()` therefore passes
`NULL, NULL` (the liburing-recommended shape). Delivered completions expose the accepted fd in `completion.res` and
`completion.result`; callers that need the peer address should call
`getpeername()` on that fd. One-shot and multishot accept share this shape.

The low-level API is implemented and uses `prepare_cancel()` for explicit
teardown:

```python
# positional: fd, flags, user_data, base_sequence=0 (METH_FASTCALL; no kwargs)
handle = ring.prepare_accept_multishot(fd, socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC, token, 0)
ring.prepare_cancel(handle)
```

`base_sequence` seeds the first accept leg (same idea as
`prepare_recv_multishot`), so a continuous arm can continue after eager
accepts already used earlier indices.

At the `tealetio` layer, this likely wants a higher-level accept stream or a
server helper, not just `Operation[tuple[socket.socket, address]]`, because one
submitted request produces multiple accepted sockets.

### 5. Poll and readiness status

`io_uring_prep_poll_add()` and `io_uring_prep_poll_remove()` expose readiness
notifications through the ring. They are not socket-specific: any pollable file
descriptor can use them, so they may matter for sockets, pipes, terminals, and
some file-I/O coordination patterns.

For sockets, poll requests can support readiness-style APIs, backpressure, and
integration points where a higher layer wants to wait for `POLLIN`, `POLLOUT`,
or error/hangup readiness rather than submit an immediate recv/send operation.
They remain optional for the planned proactor because the core API submits real
I/O operations and receives completions directly.
`io_uring_prep_poll_multishot()` is especially relevant for servers because one
registration can produce repeated CQEs, using `IORING_CQE_F_MORE` to show that
the request remains active.

The low-level API is implemented and keeps the surface close to `poll(2)`:

```python
handle = ring.prepare_poll(fd, mask, user_data)
seen = []
ring.callback = seen.append
ring.wait()
completion = seen[0]
assert completion.result == completion.res  # event mask

handle = ring.prepare_poll_multishot(fd, mask, user_data)
seen = []
ring.callback = seen.append
ring.wait()
completion = seen[0]
ring.prepare_poll_remove(handle)
```

One-shot poll returns the pending handle as the delivered completion. Multishot
poll follows the same shell / terminal contract as multishot accept and recv:

- **MORE** legs deliver a shell `Completion` (copied `user_data`, leg
  `sequence`); the submitted armed handle stays pending (shells do not re-arm
  reverse links).
- **Terminal** `!MORE` (including after `prepare_poll_remove()`) delivers the
  **armed handle itself**.

`prepare_poll_remove()` is distinct from `prepare_cancel()` because poll removal is
the kernel-supported teardown path for multishot poll handles.

The native C API (`uring_api_capi.h`) exposes `ring_construct_poll()`,
`ring_construct_poll_multishot()`, and `ring_construct_poll_remove()`. C clients
prepare with `ring_prepare()` and flush with `ring_submit()`.

Remaining design questions:

- Should poll completions grow named helpers for common readiness bits, or is the
  raw event mask enough for the low-level package?
- Should higher layers (`tealetio`, proactor helpers) wrap poll behind a
  readiness stream API similar to multishot accept?

### 6. Socket command operations

`io_uring_prep_cmd_sock()` arrived in liburing 2.5. It can expose async socket
commands such as `SIOCINQ`, `SIOCOUTQ`, `getsockopt()`, and `setsockopt()`.
These are useful for richer socket management, but they are not core proactor
I/O. Common setup such as `bind()`, `listen()`, and most `setsockopt()` calls is
normally done synchronously when creating the listener socket.

Kernel support is command-specific. For example, the current man page documents
`SIOCINQ` and `SETSOCKOPT` availability from kernel 6.7, while newer socket
commands appear in later kernels.

### 7. NAPI busy-poll tuning

`io_uring_register_napi()` can reduce network round-trip latency for specialised
network workloads. It should be an explicit low-level tuning API, not a default
`UringProactor` policy.

Possible shape:

```python
ring.register_napi(timeout_us=50, prefer_busy_poll=True)
ring.unregister_napi()
```

### 8. Registered waits and wait regions

Registered waits reduce repeated timeout/signal-mask copying for wait calls.
This could matter once completion workers use more advanced wait strategies, but
it is less urgent while `serve_completions()` blocks in a simple completion wait.

### 9. Application-owned ring memory and memory sizing helpers

liburing 2.5 added application-allocated ring memory through
`io_uring_queue_init_mem()`, and later releases added helpers for sizing the
required memory. This may be useful for hugepage placement or embedding, but it
should wait until the socket performance surface is clearer.

### 10. Multi-buffer / vector stream send (for tealetio `SendBuffer`)

`prepare_sendmsg()` already exists for message-oriented I/O with a single
payload buffer. Stream writers in `tealetio` currently coalesce line-sized
`write()` calls into one `bytearray` and issue a single `send` per drain
cycle (asyncio proactor style).

A useful next step is a **scatter-gather stream send** that keeps several
caller-owned buffers without joining them:

- either multi-iovec `sendmsg` with a retained buffer list until CQE, or
- a small dedicated API if liburing/kernel makes fixed multi-buffer send
  clearer than hand-built `msghdr` iovecs.

Higher layers would then queue a list of chunks and submit one vector op
instead of copy-joining. Priority is medium: coalescing already covers the
common line-at-a-time case; vector send matters when large mixed writes make
the join cost visible.

### 11. Breadth opcodes

Futex, waitid, pipe operations, fixed file installation, bind/listen helpers,
and similar additions are useful, but they are not the first server-socket
performance bottleneck. Add them when a concrete higher-level use case appears.

### 12. Setup flags and SQ/CQ sizing

Lazy batched submit is already the default. Remaining wins here are flags and
queue depth, not new opcodes. Most of the setup flags below are already
exported on `Ring(..., flags=...)`; the work is to try them on a real
`UringProactor` workload and decide what (if anything) should become a
default.

**Recv/send hints**

- `IORING_RECVSEND_POLL_FIRST` (kernel 5.19): if the socket is not ready, stay
  in poll instead of posting a recv/send that would fail with `EAGAIN`.
  `prepare_recv` / `prepare_recvmsg` now take `flags`; send helpers already
  did. Packed `flags` bit 0 is both `POLL_FIRST` and `MSG_OOB` — documented,
  not split; a dedicated ioprio argument can wait until more
  `IORING_RECVSEND_*` bits are needed. `probe()["IORING_RECVSEND_POLL_FIRST"]`
  reports the 5.19 floor.
  `UringProactor` passes the flag on oneshot recv/send when that key is
  true. **`POLL_FIRST` + `recv_multishot` is unsupported:** liburing's
  `recv-multishot` test never sets the bit, and with it the kernel can
  post a data `MORE` CQE and never the terminal `res==0` when data and
  `SHUT_WR` are already queued. Prepare strips `POLL_FIRST` from
  multishot `ioprio`.
- `IORING_CQE_F_SOCK_NONEMPTY`: after a recv, more data is already queued.
  The constant is exported and `completion.flags` already carries the bit.
  Nothing consumes it yet — oneshot `recv_many` re-arm could omit
  `POLL_FIRST` on the next prepare when this bit is set.

**Setup flags already exported, not defaulted**

- `IORING_SETUP_CQSIZE`: ask for a CQ deeper than the SQ at create time.
  Multishot accept/recv can post many CQEs from one SQE; a 1:1 or default ~2×
  CQ overflows under burst. Try this before live `resize()` (item 1).
- `IORING_SETUP_COOP_TASKRUN` (optional `IORING_SETUP_TASKRUN_FLAG`): complete
  more work inside `io_uring_enter` without `DEFER_TASKRUN`'s single-thread
  contract. Safe with completion workers that prepare next-leg SQEs. Measure
  on `UringProactor`; do not assume a win.
- `IORING_SETUP_SQPOLL`: already supported. Needs privileges or a friendly
  container policy; prefers a single submitter. Not a default.
- `IORING_SETUP_SINGLE_ISSUER` | `IORING_SETUP_DEFER_TASKRUN`: see **Queue
  Pressure Notes**. Opt-in only. `SyncUringProactor` (inline `wait()`) is the
  only current shape that can honour the contract without an issuer thread.

**Internal `enter()` win (no public API)**

- `io_uring_register_ring_fd()`: `io_uring_enter` then uses a registered index
  instead of the ring fd. One-time register at ring init. Track as an
  implementation tweak, not a user-facing method.

**SQ and CQ depth**

`Ring(entries=)` sets SQ depth. Liburing usually sizes the CQ at about 2×
unless `IORING_SETUP_CQSIZE` asks for more.

README **Choosing Ring Sizes** has starting points (probe 2, modest 8–32,
client 64–256, server 512–4096). `UringProactor` still defaults to
`entries=8`, which is a test and local-dev size. Production servers should
pick from that table **and** consider `CQSIZE` so multishot bursts do not
overflow the CQ.

Two different problems:

- **SQ too small:** a full SQ flushes, then the prepare takes a slot.
  Concurrent in-flight waitables
  are the real limit; tealetio does not defer failed prepares onto an
  SQ-full FIFO. The per-fd
  send-all **conflict** FIFO is fd-busy serialisation, not SQ backpressure
  (`docs/SEND_ALL.md`).
- **CQ too small:** overflow under multishot or when completion threads lag.
  A deeper CQ at create time (`CQSIZE`), or later `resize()`, is the fix.

Automatic resize (item 1) is now plausible on a `SINGLE_ISSUER` |
`DEFER_TASKRUN` ring. Still distinguish SQ slot exhaustion from CQ overflow
before growing the wrong ring.

**Not worth tracking as defaults**

- `IOSQE_IO_LINK`: Python already drives next-leg (oneshot poll). Stream
  send-all is a synthetic op (`docs/SEND_ALL.md`); LINK cannot pre-build N
  send legs for one buffer.
- `IOSQE_ASYNC`: usually worse for sockets that complete inline.
- `IOSQE_FIXED_FILE` / registered files: Python sockets use ordinary process
  fds (see kernel notes on direct-descriptor accept).

## Capability Reporting

New operations should be capability-gated in two layers:

- compile-time: whether the built liburing headers expose the helper and needed
  constants;
- runtime: whether the current kernel accepts the operation or setup flags.

`probe()` already reports compiled liburing version and basic ring creation
success. Future additions should either extend `probe()` with targeted capability
checks or let methods fail with precise `OSError` values and document the common
kernel gates.

For high-level code, avoid assuming that a new liburing header implies runtime
support. Containers, seccomp, process limits, and older kernels can all reject
specific setup flags or opcodes.

## Queue Pressure Notes

There are two different queue-pressure failure modes:

- no submission queue entry is currently available;
- the completion queue is too small and completions can overflow.

The current native prepare path (`get_sqe_try`) flushes
already-prepared SQEs when the SQ is full, then retries. With
`IORING_SETUP_SQPOLL`, if a slot is still unavailable it waits for the
poller (with a timeout). If a slot still cannot be obtained after that, it
raises `RuntimeError` — a stuck queue / dead poller.

Queue resizing can still help if the application needs more concurrent
in-flight prepares. That is **not** an SQ-full FIFO: `tealetio` does not
defer failed prepares onto a library list and retry after CQEs. Auto-resize
(item 1) grows the kernel SQ/CQ up to `max_entries` on a single-issuer /
single-consumer ring. The send-all conflict FIFO stays fd-busy
serialisation, not an SQ-full queue. A full SQ enters, and a rejected
enter is `OSError`. Normal producer
flow is already limited by waitables parked on incomplete operations.

### `UringProactor` submission threading and `IORING_SETUP_SINGLE_ISSUER`

`tealetio.UringProactor` may prepare SQEs from completion-service threads for
next-leg work (oneshot continuous fallbacks, partial send legs, ENOBUFS stream
re-arm at higher layers). There is no deferred SQ-full queue for workers to
drain. Application code may also prepare through the shared `uring_api.Ring`
from other threads; the extension serialises ring access with a critical
section, but the kernel still sees the calling OS thread.

`IORING_SETUP_SINGLE_ISSUER` is exposed as `uring_api.IORING_SETUP_SINGLE_ISSUER`
and may be passed through `UringProactor(flags=...)` after `probe(flags=...)`
accepts it. **`UringProactor` does not enable this flag by default.** The
kernel enforces that **submit** (`io_uring_enter`) comes from one owning
thread (`-EEXIST`, surfaced as `OSError`). Filling an SQE is not that:
a send-all completion fills the next leg and copies that fd’s FIFO, and a
full queue enters (`get_sqe_try`). User `prepare` from another thread fills a
free slot the same way. The following publish enters. Without `SQPOLL`
that enter is `OSError` and the worker stops. A full SQ is the same
error. A next leg that cannot be submitted fails the
send-all. With `SQPOLL` the kernel thread is the issuer and any thread
may publish. Do not set `DEFER_TASKRUN` when a worker must enter. A
blocking `wait()`, `poll()`, or `serve_completions()` from another thread
is `OSError` when it enters. A peek that does not enter does not raise.
See `docs/SEND_ALL.md`.

**Current caveat:** `SINGLE_ISSUER` without `SQPOLL` plus completion
workers. A worker may fill a free slot. The publish is `OSError`
(`EEXIST`) and that worker stops. That stop is fatal for the ring.
The library does not drain parked work on the way out. The filled SQE
stays unpublished. Prefer `flags=0`, or
`SQPOLL`, when workers must enter. See `docs/AUTO_SUBMIT.md`.
`ring.fd` is not a substitute: an unsubmitted SQE does not make the CQ
readable. `DEFER_TASKRUN` still will not mark the fd readable until the
owner enters.

We considered routing all prepares through a single issuer thread so the flag
could be enabled without that split. That model is **not** the current plan:

- the kernel optimisation is only a hint and is hard to quantify for this stack;
- marshaling every prepare through Python thread hand-off adds latency for
  next-leg arms and ENOBUFS stream re-arm on completion paths;
- worker-thread and callback-thread prepare is intentional for completion
  workers, continuous-operation callbacks, and future threaded backends.

Callers that want `IORING_SETUP_SINGLE_ISSUER` must guarantee one
kernel-visible **submitter**. Prepare from workers into a free slot is
still allowed. The following publish is `OSError` without `SQPOLL`.
A dedicated issuer thread that only drains a queue is a possible future
experiment, not the default `UringProactor` shape.

`Ring.fd` is the composition handle for asyncio-hosted `tealetio.UringProactor`:
`bind_loop` can `add_reader(ring.fd)` (or `prepare_poll` that fd on an outer
ring) and harvest with `wait(0)` on the loop thread. `Ring.poll()` runs the
same loop. When it holds the kernel waiter it copies ready completions onto
the queue, then returns without a callback, for hosts that cannot watch an fd.
Neither is implemented in tealetio yet. `DEFER_TASKRUN` still will not mark
the fd readable until the owner enters. See
`packages/tealetio/docs/ASYNCIO_COEXISTENCE.md` (native uring under an asyncio
host). Default `UringProactor` still uses `serve_completions()` workers.

CQ resizing is different. It helps when completions accumulate faster than the
application can reap them, especially in server workloads with bursts or
multishot operations. Auto-resize (item 1) can grow both rings on that
single-issuer / single-consumer shape; diagnostics should still tell SQ slot
exhaustion from CQ pressure so the policy grows the right one.

Create-time SQ/CQ depth and `IORING_SETUP_CQSIZE` (a deeper CQ without a
later `resize()`) are tracked under **Setup flags and SQ/CQ sizing**.

## Per-SQ C callback

A C client can register one ring-wide function with `ring_set_c_callback`.
That call is direct. The per-SQ slot beside it is a Python callable, so
delivery goes through `PyObject_CallOneArg`. A native server that wants a
different function per operation, and does not want that Python call, needs
a C function on the completion.

The completion holds one callback, either a Python callable or a C function.
The word is a union. The discriminator is a bit in `completion->bits`, not
the low bit of the pointer and not a second field. `bits` is a 16-bit
atomic. Bits 0–4, 6–7, and 9–11 are taken. Bits 5 and 8 stay empty so the
later bits keep their places. Bit 12 is free. `Completion.flags` is the
kernel CQE flags; leave that word alone.

Every load, visit, and clear of the slot is ours. `tp_traverse` and the
locked incref read the bit before they treat the word as a `PyObject *`.
`tp_traverse` does not take `aux_lock` (that mutex belongs to the ring, and
a completion can be visited after the ring is freed). Publish a kind change
under `aux_lock` as NULL, then the bit, then the new pointer, and decref a
replaced Python object only after the unlock. An unlocked visit then never
pairs the Python kind with a function pointer.

The C function is `int (*)(PyObject *ring, PyObject *completion)`. Return
`0`, or set a Python exception and return `-1`. The ring is an argument
because the completion does not point back at it. The token stays
`completion.user_data`. An empty slot still falls through to the ring
callback. Shells copy the bit and the word together. Append the get and
set slots on the vtable. The ABI version stays 1.

Leave the ring alone. It already has a Python callback and a native one in
two fields, and delivery runs the native function when that field is set.
The completion must not grow a second pointer to copy that layout. Its one
callback word is the shared slot: a Python callable now, and later a native
function in that same word, so a per-SQ callback can be native the way the
ring callback already can.

Not in the current callback change. The Python slot already matches the
ring callback on the keep-alive one-thread bench.
