# Agent Instructions for uring-api

## Scope

`uring-api` is a low-level Linux `io_uring` wrapper. It exposes ring lifecycle,
socket submit operations, completion waiting, and optional callback-thread
delivery. It does **not** implement an event loop, scheduler, proactor, or
asyncio compatibility layer.

For API behaviour and examples, read `README.md`. For planned extensions, read
`ROADMAP.md`. This file covers build constraints, invariants, and conventions
agents should follow when changing the package.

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
  `user_data` from the armed handle (shells do not re-arm reverse links).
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
- Swap the pointer under `ring->refcount_mutex` (borrowed as
  `completion->aux_lock` so the `Completion` method can take the same lock);
  `DECREF` the old waitable after unlock so Python does not run under the
  mutex.
- Readers that need a reference take that same mutex for the load and the
  incref, then drop it before allocating or calling Python.
  `uring_api_xnewref_locked` is that helper (`MORE` shell copy, `user_data`
  getter, C `completion_user_data`).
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

- **Pending count:** `Ring.pending_count()` is the in-flight waitable count
  (same INCREF/DECREF as the prepare in-flight ref), plus one per link-timeout
  SQE until its CQE is consumed and the timespec is freed. Not a list of
  handles. The timer is not a Completion and is not delivered. Construct-only
  and ordinary nowait are excluded unless that op has a link timeout; nowait
  `send_all` holds the in-flight ref until the drain terminals. A waitable
  parked on a send-all conflict FIFO is
  counted from enqueue, not only from SQ fill. That count is not a second
  Python reference. Multishot is one until `!MORE`.
- **Stats:** `Ring.stats()` is monotonic counters, no reset. Live counters are
  the embedded `UringApiStatCounters stats` on the ring, not a separate
  allocation. `submit_kind` stays on the ring: it classifies the next enter,
  it is not a measurement. `sqe` / `sq_full`
  / `next_leg` / `submit_{main,worker,sq_full}_{events,sqes}`
  increment under the ring critical section. `cqe` and
  `wait_{front,back}_{events,cqes}` are relaxed atomics written only by the
  unique waiter. `sq_full` is the first peek of a fill attempt, not the
  post-flush retry or an `SQPOLL` spin. A continuation that cannot be
  submitted fails that send-all. It is not a counter.
  `submit_main` is the owning thread: `submit()`, and the flush inside
  `wait()` before a reap or before it parks while workers call the
  callback. An empty queue does not enter.
  `poll()` does not submit. `submit_worker` is the `serve_completions`
  harvest flush (not inline `wait()`), and one enter after a
  `serve_completions` callback on a non-owner thread when that thread
  prepared a waitable SQE, the unique waiter is already held, and, once the
  host has blocked, the host is inside that blocking wait. Until the
  first blocking wait the sleep check stays off. On the owning
  thread that enter counts as `submit_main`. A send-all continuation
  filled while handling that completion is part of the same enter.
  `submit_sq_full` is a `get_sqe_try` make-room
  flush on any thread, not counted in the other buckets. `sqe` minus the
  submit `*_sqes` sum is unpublished SQ. On a normal ring that is what
  `io_uring_submit` has not submitted. Under `SQPOLL` the call is
  unconditional. The recorded batch is `sqe_tail - sqe_head` (liburing's
  userspace publish cursor) at the call, not `sqe_tail - khead`. A copy
  of nothing adds nothing. Free-slot checks still use the kernel head:
  a slot stays occupied until the poller consumes it.
  `wait_calls` increments at the start of `drain_ready_completions`, so every
  `Ring.wait()` that reached the reap counts, empty or not. `poll()` and
  `serve_completions` do not. `wait_front` is the non-empty subset of those
  calls; `wait_back` is `waiter_consume_burst`. An event is one reap that
  returned a CQE; peeks in that drain are not extra events; an empty reap is
  not an event. `cqe` should match `wait_front_cqes + wait_back_cqes`.
  `wait_front_events / wait_calls` is the fraction of loops that found work.
  `cq_overflow` copies kernel `cq.koverflow` under the ring CS (0 if the
  ring is closed). Mean batch is `*_sqes / *_events` or `*_cqes / *_events`.
- **Lazy submit:** ordinary `prepare_*` and all nowait helpers only fill SQEs
  (including cancel / poll_remove). Flush with `Ring.submit()`, or — when
  `auto_submit` is on (default) — **`wait()` / host `submit()`** (the
  flush inside `wait()` before that park; an empty queue does not enter).
  **`poll()` does not submit.** A peek that does not enter does not fail a
  setup flag. SQ-full `get_sqe_try` with `make_room` on still enters. The **unique CQ waiter**
  also `io_uring_submit` before harvest when `auto_submit` is on. After a
  `serve_completions` callback returns, that thread submits once if it
  prepared a waitable SQE during the handling and the unique waiter is already
  held (`cqe_waiting`), including while it is inside `io_uring_wait_cqe`.
  Once the host has blocked in `wait()` with a timeout other than
  zero while workers call the callback, or opened a `note_driver_waiting(True)` span, the host must also
  be inside that span. `driver_blocks` stays set. Before it is set the
  sleep flag is ignored, so a host that only polls still gets the enter
  for a waitable SQE. A non-waitable-only batch does not enter even then.
  That is the non-SQPOLL rule. A forbidden enter is `OSError` (`EEXIST`)
  on that worker.
  SQPOLL publishes any SQE the handler kept,
  including that batch, when the handler returns.
  One per-thread count, snapshotted at handler entry
  (`ring_thread_publish_sqes` / `ring_should_we_submit`), is the SQEs this
  thread prepared that the publish rule cares about. A plain ring moves it
  for a waitable SQE: a `Completion*` fill (`sqe_set_completion`), a cancel
  that sets `sq_waitable`, or a close, shutdown, or poll_remove filled from
  a park. `SQPOLL` also moves it for a direct nowait close, shutdown,
  poll_remove, or a silenced multishot cancel, because publishing that tail
  is cheap. Not at `get_sqe_try`, not for a wake NOP, and not for a link-timeout
  SQE. A plain-ring handler that prepared only a direct nowait does not
  enter. When the count did move,
  one enter covers the whole ordered queue, so a non-waitable already in it
  rides along, including a waitable parked fill after the callback. A callback
  that did not move the count does not enter. Inline `wait()` snapshots
  the same count around each burst and submits after the burst when it
  moved. The flush before the first reap stays: a plain ring uses
  `sq_waitable`, and `SQPOLL` publishes an unpublished tail, including a
  nowait-only queue. A silent repark does not submit again before the
  next reap, and `wait()` does not flush on the way out. `prepare()` stays lazy, so
  several operations from one callback share that enter. On a free-threaded build the
  callback overlaps the waiter; on the GIL the same hole opens if the callback
  drops the GIL before `prepare`. A callback that returns before any waiter is
  held leaves the SQEs for the next harvest flush or host `submit()`. That
  flush still skips a queue of only non-waitable SQEs. `make_room=False` raises `SubmissionQueueFull`
  instead of flushing from prepare, and does not enter. With `make_room` on
  a full SQ enters; an enter the kernel rejects is `OSError`. A free slot
  is still filled. `make_room` defaults on and does not follow `auto_submit`.
  Wait/serve do not publish a caller prepare when
  `auto_submit` is off. A send-all next leg, and a copy off
  a per-fd FIFO, are still published from every thread.
  That publish copies the whole unpublished tail, so an
  application SQE already queued can ride along. See `docs/AUTO_SUBMIT.md`.
  A send-all next leg flushes even when `make_room` is off. The send-all
  completion copies its FIFO the same way, until the next send-all is
  active or the FIFO is empty. A failed copy leaves the head queued
  and raises. The library does not complete those parked operations
  or wait for `pending_count` to reach 0. See `docs/AUTO_SUBMIT.md`.
  `submit()` publishes SQEs already in the queue and never raises
  `SubmissionQueueFull`. `wait()` before
  the first reap, and `serve_completions` before harvest, submit a plain
  ring only when `sq_waitable` is set. `SQPOLL` publishes there even for a
  nowait-only queue. After a burst, `wait()` submits when
  `ring_thread_publish_sqes` moved. A plain ring moves that count for a
  waitable SQE. `SQPOLL` also moves it for a direct nowait. A cancel sets it
  unless the cancel is nowait and the target is `recv_multishot` with
  `no_deliver_multi`. A direct close, shutdown, or poll_remove does not. One
  copied out of a park does, so with ``auto_submit`` on the wait that
  releases the tail submits it.
  tealetio sync ``wait`` calls ``ring.wait``. The worker-callback
  path publishes inside that wait. Threaded async calls ``ring.submit()``
  before its event park, because that path does not enter ``ring.wait``.
  SQPOLL `get_sqe_try` may hold the
  ring CS while waiting for a slot (GIL released); intended for
  SINGLE_ISSUER-style exclusive prep.
- **Submission policy:** automatic enters read `UringApiSubmissionPolicy`
  (`submission_policy` on the ring, `uring_api_common.h`).
  `ring_submission_policy_apply` fills it from `auto_submit`, `make_room`, and
  `SQPOLL` only (`END_OF_TURN` when `auto_submit` is on). Neither flag is
  settable afterwards. Both default on and they are independent. The same
  fields apply on every thread. `on_sq_full` follows `make_room`.
  `before_reap` and `callback_sqes` follow `auto_submit`. Setup flags that
  restrict which task may enter are not stored. A forbidden `io_uring_enter`
  is `OSError` (`EEXIST`). With `SQPOLL` any thread may publish, including
  the full-SQ make-room when `make_room` is on.
  `callback_submit` selects the callback rule.
  `URING_API_CALLBACK_SUBMIT_WHEN_WAITER_HELD` is the rule above.
  `IORING_SETUP_SQPOLL` keeps the same publish points: `on_sq_full`,
  `before_reap`, and the callback publish. `io_uring_submit` copies the
  tail and the kernel thread issues. `callback_submit` is
  `URING_API_CALLBACK_SUBMIT_END_OF_TURN`, so a handler also publishes a
  direct nowait close, shutdown, poll_remove, or a silenced multishot
  cancel, without the unique-waiter or `driver_blocks` gates. Single-thread
  `wait()` publishes before the first reap, and again after a burst when
  `ring_thread_publish_sqes` moved. A silent repark does not submit
  again before the next reap, and `wait()` does not flush on the way
  out. Under `SQPOLL` the
  entry flush still publishes an unpublished tail, including a nowait-only
  queue, before the thread blocks. liburing copies the tail
  when its userspace head is behind and skips the enter when that copy
  published nothing. `submit_*_sqes` and the `submit()` return count that
  copy (`sqe_tail - sqe_head`), not SQEs the kernel thread has not issued.
  Housekeeping does not follow `auto_submit`. Every thread tries that
  publish: a next leg, and a copy off a per-fd FIFO. The whole unpublished
  tail goes with it. A rejected enter is `OSError`. Call sites read
  `ring_policy_*`. `submit()` does not. `sq_waitable`,
  the unique waiter, and `driver_blocks` stay runtime checks for
  `WHEN_WAITER_HELD`. Both rules compare `ring_thread_publish_sqes`.
  Under `SQPOLL` that count includes a direct nowait.
- **Cargo then `user_data`:** `construct_*` / `prepare_*` take SQE cargo
  first and `user_data` last. METH_FASTCALL three-arg send/accept is flags,
  not a token. `openat` is `dfd, path, flags, mode, user_data`.
- **Construct then prepare:** every waitable op has `construct_*` (cargo on the
  matching sidecar, or `cancel_target` for cancel/poll_remove; no SQE) and
  Python `prepare_*` (construct + prepare of that handle). `prepare` (one
  Completion or a sequence) does get_sqe_try + the matching `io_uring_prep_*`,
  parks on the per-fd conflict FIFO when that fd is send-all-busy.
  A free slot is still filled. A full SQ with `make_room` off raises
  `SubmissionQueueFull` and does not enter. With `make_room` on it
  enters, and a rejected enter is `OSError`.
  The return count is accepted items (SQE fills and FIFO parks);
  `Completion.prepared` / `completion_prepared` is true only after an
  SQE fill. The C capsule is `ring_construct_*` + `ring_prepare` + `ring_submit`
  (flush) only — no per-op `ring_submit_*` slots; tagged nowait is
  `completion_set_skip_all` then `ring_prepare`, error-only delivery is
  `completion_set_skip_success` then `ring_prepare`. `prepare` is not
  transactional: a later `get_sqe_try` failure can leave the prefix accepted
  (and possibly flushed). Cancel /
  poll_remove may be constructed against an unprepared target: identity is the
  `Completion` pointer. Prepare the target first if one flush should publish
  both in order. Dropping an unprepared handle just releases its cargo.
  Preparing a completion on a different ring than the one used to construct
  it is undefined.
- **Cancel / poll_remove:** same construct-then-prepare as other waitable
  submits. Cargo is `cancel_target`. If the target is still in the SQ, cancel
  prepared after it publishes in order on the next flush. No special pre/post
  flush until a real need appears. `prepare_cancel` of a `send_all` sets an abandon bit before the cancel
  is queued. That leg's CQE holds the ring critical section while it
  reads the bit and, when the bit is clear, arms the next send. There is
  no parked next leg. A full queue raises `SubmissionQueueFull` from
  `prepare_cancel` when `make_room` is off, and does not enter. With
  `make_room` on the cancel enters, and a rejected enter is `OSError`.
  A `send_all` still on a queue, with
  no leg submitted, is filled as a NOP when the drain reaches it. That CQE
  is what `wait()` and a callback deliver, and abandon finishes it
  `-ECANCELED`. The cancel follows the NOP. While an fd is send-all-busy, send/close/shutdown/further
  send-all park on that fd’s conflict FIFO; cancel of the *active* send-all
  still fills an SQE when one is free. Cancel of a FIFO-queued target parks behind it; cancel
  of an already-prepared (SQ / in-kernel) send on that fd fills now.
  The send-all completion is the only FIFO drain. It copies until the
  next send-all is active or the FIFO is empty, and a full SQ enters.
  `make_room` is not consulted. `prepare()`, `submit()`, and `wait()`
  do not walk the FIFO. A failed copy leaves the head queued: `wait()`
  raises, and that worker stops. The library does not complete those
  parked operations or wait for `pending_count` to reach 0. A two-slot
  op that does not fit does not
  take the first slot. A one-slot prepare may take a free slot.
  `make_room` still enters for a user `prepare` when it is on. A
  conflicting `prepare` parks because the fd is busy (a full SQ must not
  drop a close/send). SQ-full does not spill onto the FIFO. An fd is
  abortive only when a nowait (`skip_all`) `send_all` fails, or when
  `abort_queue` finds that completion on the pipeline. Both set
  `SO_LINGER` `{1, 0}` and do not clear it. That mark stays until a
  close of that fd has its SQE taken. The close does not store the mark.
  An explicit `abortive=True` is only that close: it is
  `setsockopt(SO_LINGER)` when the close is accepted onto the FIFO or an
  SQE, then the flag is dropped, and it does not mark the slot. The caller
  can set that option and use a normal close. The caller is not queueing
  further work after that close. An idle fd does not park. A conflicting
  send, sendmsg, shutdown, or send_all that leaves an abortive slot is
  submitted with SQE fd `-1`. The stored fd stays. `make_room` off raises
  `SubmissionQueueFull` and does not park an idle close. A
  full SQ with `make_room` on enters, and a rejected enter is `OSError`.
  A send-all next leg flushes even when `make_room` is off. `make_room=False`
  still raises `SubmissionQueueFull` from a user prepare, and does not enter.
- Nowait helpers (`prepare_close_nowait`, `prepare_shutdown_nowait`,
  `prepare_cancel_nowait`, `prepare_poll_remove_nowait`): post a **tagged**
  nowait SQE when a slot is free and the op need not park. Otherwise
  construct a temporary `Completion` with `skip_all` set and prepare it
  through the same path as a waitable op, then drop the handle. That
  covers the conflict FIFO, and a full SQ with `make_room` off. An enter
  the kernel rejects fails instead of parking. The four
  helpers share `nowait_post_or_defer` for that choice. No client delivery. Use
  `construct_*_nowait` (or `construct_close` + `completion.skip_all = True`)
  to put a nowait op in a `prepare` batch. Prefer when the result/ack is unused.
  Successful ops may post no CQE (`IOSQE_CQE_SKIP_SUCCESS` when
  `IORING_FEAT_CQE_SKIP`); failures (`res < 0`) invoke
  `Ring.nowait_error_handler` when set (after CQ drain, not under the drain lock).
  Nowait cancel `-ENOENT` / `-EALREADY` (lost race) are silent; waitable
  cancel still reports those as `res < 0`. Handler errors go through
  `exception_handler`; the drain never fails for nowait.
  `Completion.skip_success`: skip successful delivery; keep the handle and
  complete on error (no kernel `CQE_SKIP_SUCCESS`; counted in `pending_count()`
  until the CQE). `Completion.skip_all` implies `skip_success` and skips
  user delivery entirely. `send_all` always keeps the handle (re-arm).
  `user_data` is only a token.

### Provided-buffer receive (`BufGroup` / `BufView`)

- Create pools with `Ring.create_buf_group()`; submit with `prepare_recv_buf()`
  or `prepare_recv_multishot()`. Neither `BufGroup` nor `BufView` is directly
  instantiable.
- A `BufGroup` must belong to the `Ring` that created it. Reject cross-ring use
  with `ValueError`.
- `BufGroup.in_use()` is true when `inflight_count` or `leased_count` is
  non-zero. `RecvBufferPoolCache.acquire` calls it and will not hand out
  either an armed group or one that still has a leased buffer.
- Provided-buffer completion paths always return `BufView`, never `b""`. EOF (`res == 0`)
  yields an empty `BufView` (`length == 0`, falsy). Kernel-selected zero-length
  buffers are still leased and recycle on `close()` / last `memoryview` release.
- `BufView` buffer exports are read-only. Set `format` only when
  `PyBUF_FORMAT` is requested. Recycle leased slots when exports drop to zero
  or on explicit `close()`.
- `tp_clear` / `tp_dealloc` must free provided-buffer rings and recycle leased
  slots without raising exceptions during cyclic GC.

### Queue backpressure

`get_sqe_try` consults the `on_sq_full` policy flag, which follows `Ring.make_room`
(default true, independent of `auto_submit`). When on, it flushes if
the SQ is full, then retries. Room for one slot or for a link-timeout pair is
`sq_ensure_space(need)`: it does not take a slot. `sq_check_need` rejects
`need` greater than `sq_entries` with `RuntimeError` before any flush, park,
or wait. That is not the stuck-poller error. With `IORING_SETUP_SQPOLL`, if
`need` slots are still unavailable after the second flush, wait until they
appear or a few seconds elapse. `io_uring_sqring_wait` runs only when the SQ
is completely full. When some but not enough slots are free it returns
immediately, so that case sleeps (`URING_API_SQE_WAIT_BACKOFF_US`) instead of
spinning under the ring critical section. Non-SQPOLL must free the slots after
one successful flush. If they still cannot be obtained, raise `RuntimeError` —
a stuck queue / dead poller. That stuck error is the same for `need=1` and
`need=2` when the ring is large enough. When `make_room` is off, a full SQ raises
`SubmissionQueueFull` and does not enter; the caller should `submit()` and
retry. `prepare()` returns the number prepared; a mid-batch
`SubmissionQueueFull` can leave the prefix prepared. Internal fill (next-leg and the send-all FIFO copy) uses ``get_sqe_try``
with ``flush_if_full`` on: 1 + SQE, -1 error. A user prepare uses
``get_sqe_try`` with the flag off: 1 + SQE, 0 this call did not enter
(no exception), -1 error. Return 0 is ``make_room`` off. That is
``sq_prepare_room(need=1)`` then ``io_uring_get_sqe``. A link timeout calls
``reserve_link_timeout_sqes``, which is ``sq_prepare_room(need=2)``. The
helper does not take a slot. 1 means `need` slots are free, with no thread
check and no enter. 0 means they are not and this call must not enter.
-1 is a ring that cannot hold `need`, a stuck queue, or a flush ``OSError``,
including a make-room enter the kernel rejected. Enter is policy
(``on_sq_full`` / ``make_room``) or always (``submit()``, ``wait()``, a
send-all next leg, and the FIFO copy that completion starts, even when
``make_room`` is off). ``flush_if_full`` maps
to always; otherwise policy. A user prepare that must not enter returns 0
and raises ``SubmissionQueueFull``. A parked copy that cannot take a slot leaves the head queued and
raises. The wake NOP uses
``get_sqe_try`` with ``flush_if_full`` off and ignores a shortfall.

**SQPOLL slot-wait and the ring critical section:** prepare paths take an SQE
(`get_sqe_try`) under `Py_BEGIN_CRITICAL_SECTION` so the reserved SQE stays exclusive through
prep. The SQPOLL wait therefore runs **while the ring CS is still held** (up to
the timeout window). The GIL is released around `io_uring_sqring_wait` / EINVAL
backoff so other Python threads can run, but free-threaded builds still serialise
other ring ops behind that CS. That matches **SINGLE_ISSUER**-style exclusive
prep; multi-thread submit without SINGLE_ISSUER plus SQPOLL is supported only
with that bound. Restructuring wait outside the CS is not done (would need a
get_sqe_try/re-validate protocol across prepare).

### Threading and serving

- One thread should reap with `wait()`; submit methods may be called from other
  threads. `poll()` is the same park as `wait()` without `cqe_seen` /
  packaging; a later `wait()` harvests. A peek that does not enter does
  not fail a setup flag.
- `break_wait()` opens the park inside `wait()` immediately. When completion service
  is idle it also best-effort submits one internal NOP to wake `wait()` on an
  empty CQ; while serve workers are active the NOP is skipped (the park only).
  `stop_serving()` forces a NOP. SQ-full NOP failure still opens that park.
  There is no setup-flag pre-check. A NOP the kernel rejects is cleared,
  and `break_wait()` does not raise.
  `skip_owner_break_wait` is fixed at init (default true): `break_wait` from
  the creating thread is a no-op, so the driver does not latch an empty park.
  `Ring(skip_owner_break_wait=False)` keeps the sticky wake for a waiter on
  another thread (inline `wait_async`). The latch must stick before that
  thread parks. There is no setter.
- `workers` is fixed at construction (default false). False: `wait()` and
  `poll()` reap, and `serve_completions()` raises `RuntimeError`. True:
  `serve_completions()` is the only reaper. `wait()` never enters the
  kernel, including when no worker call is in progress, and `poll()`
  raises `RuntimeError`. An idle service with an empty fifo returns at
  once and does not reap. `callback` and `deliver_on_worker` are fixed at
  construction (defaults `None` and true).
  There is no setter and no `ring_set_callback` slot. `ring_set_c_callback()`
  still installs the C function pointer and must not be called while workers
  are active. A callback does not end `wait()`. After the batch, a timed or
  blocking wait parks again with the time still left. `break_wait` from the
  creating thread during that callback sets a flag and `wait()` returns
  once the batch is done. A wake NOP or a sticky latch does the same. A
  peek returns. With no callback, `wait()` returns the ready list. On a
  worker ring, `wait()` is that wait whether or not a worker is inside
  `serve_completions()`. It
  delivers a packaged fifo. When those workers call the callback, nothing
  is queued, so the same wait parks until `break_wait`, the deadline, or
  the workers leave. It returns `None` and does not reap, so it does not
  increment `wait_calls`. `driver_waiting` is true for that park when the
  timeout is not zero. A zero timeout publishes and returns. When
  `deliver_on_worker` is false, or no callback is installed, those workers
  package each completion and `wait()` delivers it on the calling thread
  (callback there, or the returned list). That wait does not reap either.
  With a callback it parks again after the batch. The cond wait returns
  about every 100ms to check signals, including a wait with no timeout.
  `PyErr_CheckSignals()` ends the wait when it sets an exception. A
  handler that returns does not. `driver_waiting` is also the
  `note_driver_waiting` span. Join worker threads and call `stop_serving()`
  before `close()`.
- Delivery callback exceptions invoke `exception_handler` when set; handler
  failures (or no handler) propagate from `serve_completions()` and stop only
  that worker.
- ``wait()`` and ``serve_completions`` consume one kernel CQE at a time
  (``cqe_seen``, package, next-leg, callback). There is no
  harvest-then-package staging buffer. Completion workers share a CQE FIFO
  (mutex + condvar): the unique waiter waits, consumes ready CQEs, and
  either packs them (one worker) or pushes copies so other threads never
  enter the CQ. The unique waiter ``io_uring_submit``s before harvest when
  ``auto_submit`` is on. A next-leg uses ``get_sqe_try`` with
  ``flush_if_full`` on, so a full SQ publishes even when ``make_room`` is
  off. A failure fails that send-all and propagates: ``wait()`` raises, and
  that ``serve_completions`` worker stops. ``exception_handler`` stays for
  a delivery-callback exception, including a user ``prepare`` that raises
  inside the callback. The send-all completion copies its FIFO and always
  enters on a full SQ. A rejected enter is ``OSError`` and stops the
  worker. A link-timeout allocation failure on that copy leaves the
  head queued and stops the worker the same way. A next-leg timer
  failure aborts that leg. A
  filled next-leg only prepares.
  The publish after the handler submits it with the other SQEs that
  handler filled, as main or worker. With ``auto_submit`` off that publish
  still runs for a next leg and for a parked copy. Every thread tries it,
  and it does not use the waiter gates. The
  whole unpublished tail goes with it. Inline ``wait()`` does not
  hold the waiter role, so the callback publish does not run. The wait loop
  submits when ``ring_thread_publish_sqes`` moved during the burst, and,
  with ``auto_submit`` off, when this burst filled a housekeeping SQE. It then
  reparks if nothing user-visible was delivered. After a delivery
  callback returns, that service thread uses `ring_should_we_submit` and
  counts as main or worker. The decision is that count: waitable SQEs on
  a plain ring, and any SQE this thread kept under ``SQPOLL``. When the
  count moved, the whole queue is flushed. A callback that prepared
  nothing the count cares about does not enter.
  `prepare()` stays lazy.
  TAKE does not submit when the cared count did not move. On a plain ring
  it also stays queued when no waiter is held.
  ``SINGLE_ISSUER`` without ``SQPOLL``: a worker may fill a free SQE.
  The following publish is ``OSError`` (``EEXIST``) and that worker stops.
  The filled SQE stays unpublished. A full SQ with ``make_room`` on is the same error
  and does not park. A next leg that cannot take a slot fails the
  send-all. The issuer still flushes before it parks. An unbounded idle
  park can stall a direct nowait that is not parked. Inline ``wait()``
  flushes after its drain when the publish count moved.
- `IORING_SETUP_DEFER_TASKRUN` pins submit and completion reaping to one thread.
  `wait()`, `poll()`, and `serve_completions()` raise `OSError` when they
  enter from another thread. A peek that does not enter does not.
  `break_wait()` does not pre-check and does not raise. Worker
  `serve_completions()` is not rejected at entry. It fails when it enters.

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
| Conflict parks | `uring_api_park.c` |
| Send-all legs | `uring_api_send_all.c` |
| Per-fd conflict table | `uring_api_fd_table.c` |
| Completions | `uring_api_completion.c` |
| Provided buffers | `uring_api_bufgroup.c`, `uring_api_bufview.c` |
| statx buffer helper | `uring_api_statx.c` |
| host-blocked depth and idle gate | `uring_api_idle.c` |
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
- Auto-submit contract: `docs/AUTO_SUBMIT.md`
- CI workflow: `.github/workflows/uring-api-ci.yml`
- Workspace-wide rules: `../../AGENTS.md`