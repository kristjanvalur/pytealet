# Agent Instructions for uring-api

## Scope

`uring-api` is a low-level Linux `io_uring` wrapper. It exposes ring lifecycle,
socket submit operations, completion waiting, and optional callback-thread
delivery. It does **not** implement an event loop, scheduler, proactor, or
asyncio compatibility layer.

For API behaviour and examples, read `README.md`. Publishing is
`docs/AUTO_SUBMIT.md`. The send-all split is `docs/SEND_ALL.md`. Ring
locking is `docs/RING_LOCK.md`. For planned extensions, read
`ROADMAP.md`. This file covers build constraints, invariants, and
conventions agents should follow when changing the package.

## Build and Test

### Prerequisites

- Linux only (`Operating System :: POSIX :: Linux`)
- `liburing` development headers **>= 2.4** (`liburing-dev` on Debian/Ubuntu)
- No dependency on core `tealet` or other workspace packages

On non-Linux hosts or without liburing headers, `setup.py` skips the native
extension. The pure-Python `uring_api` package still installs, but `probe()`
returns `{}` and ring operations are unavailable.

### Commands

From the workspace root:

```bash
uv sync --active --locked --dev --package uring-api
timeout 30 uv run --active --package uring-api python -m pytest packages/uring_api/tests/ -v
```

Run unit tests with a **30-second timeout** (`timeout 30` on Linux). The full
suite should finish well inside that budget on a desktop; a hang usually means a
deadlock or a stuck `wait()` rather than slow hardware.

Install liburing on Ubuntu:

```bash
sudo apt-get install -y liburing-dev
```

C formatting for this package is included in the root Makefile:

```bash
make format-c
make format-c-check
```

### C compile policy

Match core `tealet` extension builds:

```text
-std=c17 -pedantic-errors -Wall -Wno-unused-function
```

`setup.py` defines `EXTENSION_C_COMPILE_ARGS`; keep
`tests/conftest.py` in sync. Ad-hoc compiles (`build_c_api_client()` in
`tests/helpers.py`,
public header checks) must use the same flags.

For intentional CPython `void*` slot conversions (for example `PyModuleDef_Slot`
with `Py_mod_exec`), use the local pedantic pragma pattern from
`uring_api_module.c` and `tests/capi_client/uring_api_capi_client.c`.

## Runtime Availability

Import success does not imply `io_uring` works. Ring creation can fail because
of kernel policy, containers, seccomp (`EPERM`), memory limits (`ENOMEM`), or
missing kernel support.

- Use `uring_api.probe()` for availability and named capabilities.
- Use `uring_api.is_available()` only when a boolean is enough.
- Prefer **runtime operation probes** for behavioural optional features such as
  `IORING_RECV_MULTISHOT` when a real submission is the only reliable check.
- **Version-gated** capabilities use `uname(2)` against documented
  `io_uring_enter(2)` floors: `IORING_OP_STATX` (5.6), `IORING_OP_SEND_ZC` and
  `IORING_OP_SENDMSG_ZC` (6.0). Protocol-specific zerocopy failures are handled
  above `uring_api` (for example `AF_UNIX` uses copying sends in `tealetio`).
- Production code must still handle `OSError` when creating real rings with
  larger `entries` or setup flags than the tiny probe ring.

## Test Policy

Tests live in `packages/uring_api/tests/`, split by concern (see
`tests/README.md`). Shared skip helpers are in `conftest.py`; socket helpers,
C API client build, and kernel-version utilities are in `helpers.py`. When
verifying changes locally or in automation, wrap pytest in a 30-second process
timeout so stuck tests fail fast instead of blocking the session.

Follow existing patterns:

- Gate on availability with `require_uring()`.
- Gate optional features with `require_uring_capability("NAME")`.
- Skip with `pytest.skip(...)` when the environment lacks support; do not treat
  unavailable `io_uring` as a code defect.
- For errno-sensitive paths (`EINVAL`, `ENOSYS`, `EOPNOTSUPP`, `ENOBUFS`), skip
  when the platform rejects an optional operation rather than weakening asserts.
- Do not hide segfaults or memory corruption by skipping tests unless explicitly
  requested.

`tests/capi_client/` validates the public C API capsule by compiling a small
downstream extension at test time. Keep C API changes compatible with ABI checks
in those tests.

## Design Invariants

### Ring locking

The full lock policy is `docs/RING_LOCK.md`. Keep these when changing the
C path.

- `ring_mu` is the exclusive hold for SQ fill, submit, the conflict FIFO,
  close/unmap, callback pointers, and serving flags. It stays held across
  `Py_BEGIN_ALLOW_THREADS`. A contended acquire drops the GIL: the holder
  may already have dropped it while keeping the mutex. The mutex is not
  recursive. Do not GC-allocate or drop the last `BufView` or `BufGroup`
  reference while it is held. Do not call `PyErr_SetFromErrno` while it
  is held: that helper can run cyclic GC. Record the errno and raise
  after the mutex is dropped.
- `completion_mu` guards `aux_refcount`, `user_data`, and the callback
  word. `pending_count` is an atomic counter: prepare increments it and
  drain decrements it without that mutex. `cqe_mu` guards the copy queue
  and the unique waiter.
- Lock order is `ring_mu`, then `completion_mu`. Drop `completion_mu`
  before taking `ring_mu`. Drop `cqe_mu` before a publish that takes
  `ring_mu`. `BufView` takes its own object critical section first, then
  `ring_mu`.
- Do not use `Py_BEGIN_CRITICAL_SECTION` as the ring lock. On a GIL build
  from CPython 3.13 that macro is a no-op. On a free-threaded build,
  detach suspends the section. CPython 3.10 to 3.12 already held a
  `PyThread` lock across the SQPOLL wait; `ring_mu` is that hold on every
  supported build.
- `BufView` keeps its own object critical section on 3.13+. On 3.10 to
  3.12 that section is a no-op and the GIL serialises the export state.
  A contended `ring_mu` acquire drops the GIL, so close and the last
  release recheck `export_count` after the mutex is held. BufView
  recycle and BufGroup teardown also recheck that the buf-ring mapping
  is still the one recorded at register.

### Buffer and fd ownership

- Ordinary sends and receives retain the submitted Python buffer until the
  operation CQE is packaged. The export is dropped before the user callback,
  so that callback may `memoryview.release()` the buffer while the
  `Completion` argument is still alive. A free-threaded waiter resumes
  inside the callback; holding the export until `tp_clear` makes that
  `release()` raise `BufferError`.
- `prepare_send_zc()` and `prepare_sendmsg_zc()` deliver the user `Completion`
  on the operation CQE. The later `IORING_CQE_F_NOTIF` is consumed internally
  and drops the ring's reference. `PyBuffer_Release` runs when the completion
  is destroyed, so a caller-held `Completion` keeps the export after `NOTIF`.
  Do not drop the export in the operation callback. `memoryview.release()`
  raises `BufferError` while the export is live, including after that
  callback has returned the send result. A poisoned zero-copy send or
  sendmsg is filled as one copying send. The export drops before the
  callback. There is no `NOTIF`. Dropping the caller's reference is
  safe: `Py_buffer.obj` keeps the memoryview alive until `PyBuffer_Release`.
  Keep accepting `bytearray` and other mutable buffers. `bytes` cannot be
  overwritten; a mutable buffer is the zero-copy case, and the caller must
  leave those bytes alone until the completion is destroyed. `view.readonly`
  does not freeze a `bytearray` seen through another reference, so a
  readonly check would not make an immutable-only restriction real. The
  export blocks a resize. It leaves in-place stores alone.
- `prepare_recv_multishot()` requires a caller-owned `BufGroup`, delivers leased
  `BufView` completions, and assigns `completion.sequence` so out-of-order
  callback delivery can be reconstructed. Seed the first-leg index with the
  optional last positional `base_sequence` on Python `construct_*` /
  `prepare_*` (after `user_data`; default 0). Setting `completion.sequence = N`
  after construct still works; do not set it after `prepare_*` returns —
  consume copies the field when the CQE is taken. C construct stays cargo-only;
  C clients use `completion_set_sequence` after construct. When the buffer ring
  is empty the
  multishot terminates with `-ENOBUFS`; callers return buffers and resubmit.
- **Multishot delivery contract** (accept / poll / recv): intermediate
  `IORING_CQE_F_MORE` legs deliver a **shell** `Completion` that copies
  `user_data` and `callback` from the armed handle (shells do not re-arm reverse links).
  Terminal `!MORE` (cancel, poll_remove, EOF, `-ENOBUFS`, natural end) delivers
  the **armed handle itself**. Keep this shape. Lifetime of that armed handle
  and of its `user_data` slot is below — do **not** keep a second long-lived
  `user_data` pointer on the handle.
- `prepare_close()` is for **caller-owned detached fds** only (for example after
  `socket.detach()`). Do not close fds still owned by Python socket objects.

### Multishot in-flight decref (`aux_refcount` / `AUX_DECREF`)

Prepare takes one `Py_INCREF` on the waitable `Completion` (the **in-flight
ref**). The SQE stores only a raw pointer, so that ref keeps the object alive
until its CQEs are packaged into Python objects. The ring holds that one
reference. A conflict FIFO stores it while the op is parked; moving the
completion onto an SQE transfers the reference and does not take another.
Destroying the ring drops a parked reference. An SQE already in the kernel is
still abandoned on `close()`.

Oneshot is one CQE, then drop the in-flight ref. Multishot and `send_zc`
share the **same** pointer across several CQEs: MORE legs become shells; the
armed handle is delivered only on `!MORE` (or `IORING_CQE_F_NOTIF` for
zero-copy send). Dropping the in-flight ref on the first of those CQEs
would let the parent die while another staged CQE still needs it for
`new_multishot_delivered_shell` / `complete()`.

`aux_refcount` counts staged but not-yet-packaged CQEs for that handle
(increment at record, no GIL; decrement **after** that CQE's shell or
handle is built). `AUX_DECREF` is sticky: a terminal CQE (`!MORE` or
`NOTIF`) has been staged. When the count hits zero **and** `AUX_DECREF` is
set, drop the in-flight ref. One drain list can package `!MORE` before an
earlier MORE row; the counter is what makes that safe.

### Deferred `user_data` clear (`USER_DATA_CLEAR`)

Clients break waitable cycles with `completion.take_user_data()` (return and
clear). Assigning `None` is the same deferred-clear without returning the
payload. Immediate clear of the **armed** handle's live slot races two
`serve_completions` workers: `!MORE` delivery nerfs `user_data` before a MORE
shell copies it, so the data CQE is dropped.

- Shell or idle handle (`aux_refcount == 0`): steal or write `None`
  immediately.
- Armed handle with staged CQEs (`aux_refcount > 0`): set `USER_DATA_CLEAR`,
  leave the live slot, and (for take) return a new reference. After the last
  staged CQE is built and aux hits zero, apply the clear.
- Swap the pointer under `ring->completion_mu` (borrowed as
  `completion->aux_lock` so the `Completion` method can take the same lock);
  `DECREF` the old waitable after unlock so Python does not run under the
  mutex.
- Readers that need a reference take that same mutex for the load and the
  incref, then drop it before allocating or calling Python.
  `uring_api_xnewref_locked` is that helper (`MORE` shell copy of
  `user_data`, the `user_data` getter, C `completion_user_data`). The
  callback word uses the same mutex. A native function is copied out
  with no incref. The Python callable is incref'd under that mutex.
  `Py_NewRef` is not enough on a free-threaded build: the refcount update is
  atomic, but the pointer was already loaded, and the object can be freed
  before the incref. CPython does not ship a load-and-incref.
  `PyUnstable_TryIncRef` only refuses a zero refcount; it still requires the
  memory to be live. Do not call the helper while the mutex is held.
- GC traverse does **not** take the mutex. `aux_lock` borrows the ring
  mutex, and a `Completion` can be visited after that ring is freed.
  `Py_VISIT(user_data)` stays a borrowed load. Locking there hangs shutdown.

`take_user_data()` / assigning `user_data` after the `Ring` object has been
deallocated is **undefined**. Completions do not own the ring or its mutex;
`close()` leaves the mutex alive, but `Ring` dealloc frees it. Do not allocate
a per-completion lock (not cheap on GIL builds) and do not walk prepared
handles on close. Callers that still hold a handle after the ring is gone are
already past any supported wait/cancel/clear use.

Same window as the in-flight handle ref; two resources (object vs waitable
pointer), not a second stored `user_data`.

### Submit and cancel

The user contract is `README.md`. Which sleep publishes, and the SQPOLL
callback-return publish, is `docs/AUTO_SUBMIT.md`. Why the send-all FIFO
and the next leg are separate from that publish is `docs/SEND_ALL.md`.

Keep these when changing the C path. They are not restated in those docs.

- **Argument order:** `construct_*` / `prepare_*` take SQE cargo first and
  `user_data` last. `prepare_*` then takes an optional callback.
  `construct_*` does not: after construct the handle is not
  kernel-visible, so `Completion.callback`, `skip_all`, `sequence`, and
  reverse links can be set before `Ring.prepare`. Multishot methods keep
  `base_sequence` before that callback. Recv `timeout` stays keyword-only.
  Close `abortive` and cancel `no_deliver_multi` stay keyword-only.
  `None` or omitted leaves the slot empty. `False` sets `skip_all` and
  still returns the handle; kinds that reject `skip_all` raise.
  METH_FASTCALL three-arg send/accept is flags, not a token. `openat` is
  `dfd, path, flags, mode, user_data`.
- **Per-SQ callback:** one word on the completion. Bit 12
  (`URING_API_C_CALLBACK_NATIVE`) means a C function
  `int (*)(PyObject *ring, PyObject *completion)`. Clear means a Python
  callable, or empty when the word is 0. The kind is that bit, not a
  second field and not the low bit of the pointer. Setting one kind
  replaces the other. Delivery calls the native function when the bit
  is set, otherwise the Python callable, otherwise the C ring callback,
  otherwise `Ring.callback`. A callable `user_data` is not invoked. An
  empty slot falls through. A completion with neither raises at
  delivery, not at `wait()` / `serve_completions()` entry. MORE shells
  copy the bit and the word together. Publish a kind change under
  `aux_lock` as 0, then the bit, then the pointer, and decref a replaced
  Python object only after unlock. `tp_traverse` does not take
  `aux_lock`; it reads the bit again after the word so it never visits
  a function pointer. `tp_clear` does not take the lock either (the
  ring may already be gone) and must not `Py_CLEAR` a native word.
  Leave the ring's two callback fields as they are. C API:
  `completion_callback` / `completion_set_callback` for the Python
  callable, and `completion_c_callback` / `completion_set_c_callback`
  for the native function. Set either after construct and before
  `ring_prepare`. From Python the attribute reads as `None` while a
  native function is installed.
- **C API shape:** the capsule is `ring_construct_*` + `ring_prepare` +
  `ring_submit`. There are no per-op `ring_submit_*` slots. The per-SQ
  callable is the appended `completion_callback` /
  `completion_set_callback` pair. The native function is the appended
  `completion_c_callback` / `completion_set_c_callback` pair. Neither is
  a new argument on every construct. Set either after construct and
  before `ring_prepare`. Tagged nowait
  is `completion_set_skip_all` then `ring_prepare`. Error-only delivery is
  `completion_set_skip_success` then `ring_prepare`. `prepare` is not
  transactional: a later `get_sqe_try` failure can leave the prefix
  accepted. Preparing a completion on a different ring than the one that
  constructed it is undefined. Dropping an unprepared handle releases its
  cargo.
- **Stats storage:** live counters are the embedded `UringApiStatCounters`
  on the ring. `submit_kind` classifies the next enter. It is not a
  measurement. `sqe`, `sq_full`, `next_leg`, and the `submit_*` pairs
  increment under `ring_mu`. `cqe` and `reap_*` are
  relaxed atomics written only by the unique waiter. `sq_full` is the
  first peek of a fill attempt, not the post-flush retry or an `SQPOLL`
  spin. The recorded publish batch is `sqe_tail - sqe_head` (liburing's
  userspace cursor), not `sqe_tail - khead`. Free-slot checks still use
  the kernel head: a slot stays occupied until the poller consumes it.
- **Nowait path:** the four `prepare_*_nowait` helpers share
  `nowait_post_or_defer`. A free slot that need not park posts a tagged
  SQE. Otherwise they construct a temporary `skip_all` completion, prepare
  it, and drop the handle, so the conflict FIFO is the same path.
  `construct_*_nowait` is gone: construct the op, set `skip_all`, then
  `prepare` is the hold-and-batch form.
  `nowait_error_handler` runs after the CQ drain, not under the drain
  lock. Handler errors go through `exception_handler`. The drain does not
  fail for nowait. Nowait cancel `-ENOENT` / `-EALREADY` stay silent.
- tealetio's threaded park calls `ring.submit()` before `wait()` because
  the host stays awake. `ring.wait()` and `ring.poll()` publish the
  unpublished tail. A blocking `wait()` also publishes when it sleeps.
- `always_submit` is fixed at construction. Omitted, or `None`, it is
  true when `flags` includes `IORING_SETUP_SQPOLL` and false otherwise.
  An explicit false keeps lazy publish on SQPOLL. An explicit true
  publishes after each fill on either ring. After a successful SQE
  fill, publish the unpublished tail. A failed automatic publish is
  ignored: the fill stands, and the next `submit()`, `wait()`, or
  `poll()` reports that enter. A make-room enter that fails while
  taking a slot still fails the fill. A conflict-FIFO park does not
  fill, so it does not publish. A later copy, a send-all next leg, and
  a direct nowait post do. `ring.always_submit` reads the resolved
  value. The C API `ring_new(entries, flags)` omits the keyword, so it
  follows the same default.

### Provided-buffer receive (`BufGroup` / `BufView`)

- Create pools with `Ring.create_buf_group()`; submit with `prepare_recv_buf()`
  or `prepare_recv_multishot()`. Neither `BufGroup` nor `BufView` is directly
  instantiable.
- A `BufGroup` must belong to the `Ring` that created it. Reject cross-ring use
  with `ValueError`.
- `BufGroup.in_use()` is true when `inflight_count` or `leased_count` is
  non-zero. `RecvBufferPoolCache.acquire` calls it and will not hand out
  either an armed group or one that still has a leased buffer.
  `leased_count` is an atomic counter, like `inflight`. Create and
  completion packaging increment it outside `ring_mu`. Some recycle
  paths decrement it without that mutex. The getter and `in_use()` load
  it with acquire.
- Provided-buffer completion paths always return `BufView`, never `b""`. EOF (`res == 0`)
  yields an empty `BufView` (`length == 0`, falsy). Kernel-selected zero-length
  buffers are still leased and recycle on `close()` / last `memoryview` release.
- `BufView` buffer exports are read-only. Set `format` only when
  `PyBUF_FORMAT` is requested. Recycle leased slots when exports drop to zero
  or on explicit `close()`.
- `tp_clear` / `tp_dealloc` must free provided-buffer rings and recycle leased
  slots without raising exceptions during cyclic GC.

### Queue backpressure

`get_sqe_try` enters when the SQ cannot take the slots this fill needs,
then retries. Room for one slot or for a link-timeout pair is
`sq_prepare_room(need)`: it does not take a slot. `sq_check_need` rejects
`need` greater than `sq_entries` with `RuntimeError` before any flush, park,
or wait. That is not the stuck-poller error. With `IORING_SETUP_SQPOLL`, if
`need` slots are still unavailable after the second flush, wait until they
appear or a few seconds elapse. `io_uring_sqring_wait` runs only when the SQ
is completely full. When some but not enough slots are free it returns
immediately, so that case sleeps (`URING_API_SQE_WAIT_BACKOFF_US`) instead of
spinning under `ring_mu`. Non-SQPOLL must free the slots after
one successful flush. If they still cannot be obtained, raise `RuntimeError` —
a stuck queue / dead poller. That stuck error is the same for `need=1` and
`need=2` when the ring is large enough. `prepare()` returns the number
prepared; a mid-batch failure can leave the prefix prepared. A user prepare,
a send-all next leg, and the FIFO copy all use ``get_sqe_try``: 1 + SQE, -1
error. That is ``sq_prepare_room(need=1)`` then ``io_uring_get_sqe``. A link
timeout calls ``reserve_link_timeout_sqes``, which is ``sq_prepare_room(need=2)``.
The helper does not take a slot. A shortfall notes ``sq_full`` once, then
enters. 1 means `need` slots are free. -1 is a ring that cannot hold `need`,
a stuck queue, or a flush ``OSError``, including an enter the kernel rejected.
``submit()`` and ``wait()`` publish without a full-SQ flag. A parked copy that cannot take a
slot leaves the head queued and raises. The wake NOP uses ``get_sqe_try`` and
ignores a shortfall.

**SQPOLL slot-wait and `ring_mu`:** prepare paths take an SQE
(`get_sqe_try`) under `ring_mu` so the reserved SQE stays exclusive through
prep. The SQPOLL wait therefore runs **while `ring_mu` is still held** (up to
the timeout window). The GIL is released around `io_uring_sqring_wait` / EINVAL
backoff so other Python threads can run. Those threads cannot prepare, submit,
or unmap this ring until the waiter finishes. That matches **SINGLE_ISSUER**-style
exclusive prep; multi-thread submit without SINGLE_ISSUER plus SQPOLL is
supported only with that bound. Restructuring wait outside `ring_mu` is not
done (would need a get_sqe_try/re-validate protocol across prepare).

### Threading and serving

`wait()`, `poll()`, and `serve_completions()` are wrappers around one reap
loop. The user description is the README threading model. Publishing from
that loop is `docs/AUTO_SUBMIT.md`.

Keep these when changing the loop.

- `Ring.running` is true while `wait()`, `poll()`, or
  `serve_completions()` is inside. That is `wait_in_loop` or
  `delivery_active_workers`. `Ring.server_count` is
  `delivery_active_workers` only. `close()` and re-init refuse
  either under the same `ring_mu` hold as the unmap.
  The stop flag stays set until `reset_serving()`. A
  `serve_completions()` that enters later sees it and returns.
  The callback setter does not refuse a change. A change while `wait()`, `poll()`,
  or `serve_completions()` is inside is undefined. A second `wait()`
  or `poll()` is refused while `wait_in_loop` is set. Same-thread
  re-entry of `wait()`, `poll()`, or `serve_completions()` from a
  callback is a thread-local flag: it raises `RuntimeError`.
  `stop_serving()`, then join the workers, then `close()`.
  `reset_serving()` is after that join.
- Host sleeps are 100ms slices because `pthread_cond_wait` does not return
  `EINTR`. A service thread must not slice: a 100ms return would publish
  again whenever it was the last thread awake. `io_uring_wait_cqe` does
  return `EINTR`, and a service thread checks signals on that return. Off
  the main thread the check does nothing.
- `break_wait()` posts its NOP only when `wait_in_enter` is set. A NOP the
  kernel rejects is cleared, and `break_wait()` does not raise. A service
  worker blocked in the kernel is not NOP'd by that call. `stop_serving()`
  always posts the same NOP, so a worker blocked in the kernel can exit,
  and it does not set `wait_leave`. Dealloc does not call it. That
  submit would publish the unpublished tail, and a prepared SQE does
  not hold the ring. A `wait()` or `poll()` ignores the stop
  flag because that stack is the host participant, the same way those
  sleeps are sliced to 100ms.
- `auto_break` is fixed at construction and defaults to false. After a
  user-visible callback, the ring latches `wait_leave` without the
  owner skip once the copy queue is empty. Remaining queued copies
  still deliver first. A later silent copy can be the delivery that
  empties the queue. A callback that raises still counts. A
  silent-only burst does not latch. `poll()` does not deliver, so it
  does not auto-break.
- A delivery-callback exception invokes `exception_handler` when set. A
  handler failure, or no handler, propagates from `serve_completions()` and
  stops only that worker. A user `prepare` that raises inside the callback
  is that same path.
- `IORING_SETUP_DEFER_TASKRUN` is not rejected at `serve_completions()`
  entry. `wait()`, `poll()`, and `serve_completions()` raise `OSError`
  when they enter from another thread. A peek publishes the unpublished
  tail. A non-empty tail enters. An empty plain-ring tail does not
  enter, and that peek does not raise. `break_wait()` does not
  pre-check.

### Setup flags

Python `Ring()` uses `IORING_SETUP_SQPOLL` when `flags` is omitted. An
explicit integer, including `0`, is the setup mask. The C API passes that
integer through. `probe()` and `is_available()` still use a plain ring.
`tealetio.UringProactor` and `SyncUringProactor` default to the same flag
(`DEFAULT_URING_SETUP_FLAGS`).

`close()`, re-init, and dealloc with `SQPOLL` call
`ring_sqpoll_drain_published` before `io_uring_queue_exit`. That wait
runs until `*khead` catches the tail liburing already stored in
`*ktail` (the kernel store-releases `khead` after it issues). It wakes
with `IORING_ENTER_SQ_WAKEUP` when `IORING_SQ_NEED_WAKEUP` is set, and
it does not call `io_uring_submit`, so an unpublished tail (`sqe_tail`
ahead of `sqe_head`) is still dropped. The bound is
`URING_API_SQE_WAIT_TIMEOUT_SEC`, same as a full-SQ slot wait.
`close()` and re-init raise `RuntimeError` on timeout and leave the
ring open. Dealloc clears that error and still unmaps.

`IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN` are the
caller's contract with the kernel. The extension does not pre-check them.
`owner_thread_id` is the creating thread. It is used for submit stats
(`submit_main` / `submit_worker`) and `skip_owner_break_wait`. It is not
a submit-permission policy. A forbidden `io_uring_enter` is `OSError`
with `errno` `EEXIST`. With `SQPOLL` any thread may publish, and the
kernel thread submits. Do not use `DEFER_TASKRUN`, or `SINGLE_ISSUER`
without `SQPOLL`, when a worker must enter. Use
`IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN` when deferring
taskrun. The kernel enforces that combined contract.
Check `probe(flags=...)` before constructing a real `Ring(flags=...)`.
`tealetio.UringProactor` does not default `SINGLE_ISSUER`; see
`ROADMAP.md` (`UringProactor` submission threading and
`IORING_SETUP_SINGLE_ISSUER`).

## C Extension Layout

Native sources live under `src/_uring_api/` (mirroring core `tealet`'s
`src/_tealet/` layout). They are split by concern:

| Area | Files |
| --- | --- |
| Module entry | `uring_api_module.c` |
| Shared types | `uring_api_common.h` |
| Ring lifecycle, SQ room, stats | `uring_api_ring.c`, `uring_api_core.c` |
| Construct factories and `prepare_*` sugar | `uring_api_construct.c` |
| SQE fill, including link timeouts | `uring_api_prepare.c` |
| Per-fd conflict FIFO | `uring_api_park.c` |
| Send-all legs | `uring_api_send_all.c` |
| Per-fd conflict table | `uring_api_fd_table.c` |
| Completions | `uring_api_completion.c` |
| Condvar wait | `uring_api_cond.c`, `uring_api_cond.h` |
| Provided buffers | `uring_api_bufgroup.c`, `uring_api_bufview.c` |
| statx buffer helper | `uring_api_statx.c` |
| host wait counters | `uring_api_host_wait.c` |
| Kernel version gates | `uring_api_kernel_version.c` |
| Probing | `uring_api_probe.c` |
| Wait, consume, callbacks | `uring_api_dispatch.c` (`skip_success_omit_delivery` lives with consume) |
| C API capsule | `uring_api_capi.c`, `uring_api_capi_impl.h` |
| Completion kinds | `uring_api/include/uring_api_completion_kinds.h` |

Paths above are under `src/_uring_api/` except the public kind header.

Submission follows an `_impl` + thin Python wrapper pattern:

- `UringApiRing_prepare_*_impl(...)` hold construct+prepare (and nowait) logic.
- `UringApiRing_prepare_*(self, args, kwargs)` parse arguments and delegate.
- The C API calls `_impl` functions directly where appropriate.

Public native headers: `src/uring_api/include/uring_api_capi.h` and
`uring_api_completion_kinds.h`. Python stubs: `src/_uring_api.pyi`. High-level
constants and types live in `src/uring_api/__init__.py`.

### Completion kinds and C API ABI

- Stable public kind values live in `URING_API_COMPLETION_KIND_*` macros
  (`uring_api_completion_kinds.h`). Internal pending kinds must stay aligned.
  Provided-buffer receive uses `RECV_MULTISHOT` (13) for multishot and
  `RECV_BUF` (16) for one-shot `prepare_recv_buf()`.
- `Completion.kind` on the native `Completion` object is an `int`. Export
  `CompletionKind` (`enum.IntEnum`) from `uring_api/__init__.py` only — not from
  `_uring_api.pyi` or the extension module namespace.
- C API clients must check `abi_version` / `URING_API_CAPI_ABI_VERSION` and
  `struct_size` before use, and null-check pointers they rely on. While the
  package remains pre-release, keep `URING_API_CAPI_ABI_VERSION` at **1** but
  vtable layout may change freely: insert or reorder entries in
  `uring_api_capi.h`, keep `uring_api_probe.c` and `tests/capi_client/` in
  sync. Reserve ABI version bumps for the first stable release; after that,
  append-only growth is the default compatibility rule.

Preserve refcount and buffer-lifetime invariants when touching completion
delivery or pending-operation state.

### Internal C invariants

Every submitted SQE stores a `Completion` pointer retrievable from its CQE. A
NULL `cqe_get_completion()` result means our drain/submit bookkeeping is broken,
not a user or kernel error. Document that contract with `assert` — do not raise
`SystemError` or add release-build guards that imply the caller can recover.

## What Not to Add Here

Keep this package narrow:

- No poll/readiness event loop or asyncio integration.
- No scheduler or task model.
- No broad liburing opcode surface without a clear Python ownership contract.

Track wider kernel features and specialised tuning in `ROADMAP.md` rather than
expanding the baseline API opportunistically.

## Documentation Hygiene

- Update `README.md` for user-visible API or behaviour changes.
- Update `ROADMAP.md` when deferring or adopting new kernel/liburing features.
- Update `src/_uring_api.pyi`, `uring_api_capi.h`, and
  `uring_api_completion_kinds.h` together with C API or completion-kind changes.
- Bump package version in `pyproject.toml` and record changes in
  `CHANGELOG.md` before release tags (`uring-api-vX.Y.Z`). Review
  `### Highlights` and place the finished block under that version, not under
  `[Unreleased]`. The publish job copies it into the GitHub release and fails
  if it is missing or empty.

## References

- Package README: `README.md`
- Feature roadmap: `ROADMAP.md`
- Send-all / conflict-FIFO design: `docs/SEND_ALL.md`
- Publish-before-sleep contract: `docs/AUTO_SUBMIT.md`
- Ring mutex: `docs/RING_LOCK.md`
- CI workflow: `.github/workflows/uring-api-ci.yml`
- Workspace-wide rules: `../../AGENTS.md`
