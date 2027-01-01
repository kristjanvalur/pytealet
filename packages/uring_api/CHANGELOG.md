# uring-api Changelog

All notable changes to the `uring-api` package will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Highlights

- ``Ring`` serialises submission-queue fill, publish, and unmap with its
  own mutex. That mutex stays held when the calling thread drops the GIL.
  On a GIL build from CPython 3.13 the previous object critical section
  was a no-op, so an SQPOLL slot wait could resume after another thread
  had already filled or unmapped the ring.
- ``wait()`` and ``poll()`` publish the unpublished submission tail.
  A zero timeout still peeks and does not drop the publish floor.
  ``poll()`` can drive the ring without a separate ``submit()``. A
  cross-thread peek that publishes a non-empty tail enters, and
  ``SINGLE_ISSUER`` or ``DEFER_TASKRUN`` rejects that enter.
- ``Ring(auto_break=True)`` latches the same leave as ``break_wait()``
  after a user-visible callback, once the copy queue is empty. A later
  silent copy can be the delivery that empties it. A callback that
  raises still counts. ``wait()`` then returns. A worker delivery
  wakes the host park. A silent-only burst does not count. The
  default stays false, so a callback that returns still leaves
  ``wait()`` parked.
- ``Ring`` publishes the unpublished tail after each SQE fill when
  ``always_submit`` is on. Omit the keyword and an SQPOLL ring turns
  it on, because that publish is a tail store. A plain ring leaves it
  off. Pass ``always_submit=False`` to keep lazy publish on SQPOLL.
  ``prepare()`` then leaves the SQE unpublished until ``submit()``,
  ``wait()``, ``poll()``, a full queue, a callback return, or a sleep
  on the floor.
- ``prepare_*`` methods take a per-completion callback.
  ``callback=False`` is skip-all: no callback runs, and the method
  still returns the ``Completion``. ``construct_*`` stays cargo-only:
  set ``Completion.callback`` or ``skip_all`` after construct and
  before ``prepare``. ``construct_*_nowait`` is gone.
  ``prepare_*_nowait`` remains the path that returns ``None``.
- The per-completion callback slot can hold a native function instead of
  a Python callable. ``completion_set_c_callback`` installs
  ``int (*)(PyObject *ring, PyObject *completion)``. Return 0, or set an
  exception and return -1. ``user_data`` stays the token. Setting either
  kind replaces the other. ``Completion.callback`` reads as ``None``
  while the native function is installed. An empty slot still falls
  through to the ring callback. MORE shells copy the function with the
  slot. The ABI version stays 1.
- A completion can carry its own ``callback``, invoked with that
  completion. ``user_data`` stays the token, even when the token is
  callable. An empty slot falls through to the ring callback: a C
  callback when one is registered, otherwise ``Ring.callback``.
  ``prepare_*`` takes the callable after ``user_data``. On recv,
  ``timeout`` stays keyword-only. ``construct_*`` stays cargo-only;
  set ``Completion.callback`` after construct and before prepare.
  The C API appends ``completion_callback`` and
  ``completion_set_callback`` (ABI version stays 1). A completion
  with neither callback raises ``RuntimeError`` when it is delivered.
  ``wait()`` and ``serve_completions()`` no longer require a ring
  callback before they start. Set the ring callback before either
  call. Changing it while the call is active is undefined: that call
  keeps the callback it read at entry, and the setter no longer
  raises while workers are running.
- Under ``IORING_SETUP_SQPOLL``, returning from a completion callback
  publishes the unpublished tail. The kernel thread can issue those
  SQEs while other threads are still awake. An empty tail does not
  enter. A plain ring still publishes from ``submit()``, ``wait()``,
  ``poll()``, a full queue, or a sleep that lands on the publish floor.
- ``Ring.wait()`` always returns ``None``. Completions are delivered through
  the callback, including a lone ``wait()`` with no service workers.
- A completion worker publishes the unpublished tail when its sleep
  lands on the publish floor. The floor starts at 1 and drops to 0
  on the first blocking ``wait()``. After that, a sleep publishes
  only when it would leave nobody awake. ``wait()`` drops the awake
  count for each sleep. With no service thread it
  is the only participant, so those sleeps publish. A zero timeout
  does not count, and a callback that is still running does not
  either. Another thread publishes later. A full submission queue
  always enters to take a slot.
  One enter submits the whole tail, including a
  nowait-only queue and a send-all next leg, and an empty queue does
  not enter on a plain ring. ``wait()`` publishes the unpublished
  tail. A blocking call publishes when it sleeps. A next leg
  enters when the queue is full. A sole ``wait()`` holds the wait
  slot, so a full-SQ next leg still enters.
- ``poll()`` is ``wait()`` that leaves when a copy is queued, without
  running a callback. The copy stays queued and the exit wakes a worker.
  A later ``wait()`` delivers it. ``poll()`` can run beside
  ``serve_completions()``. A blocking ``poll()`` may sleep in the
  kernel and stays in the awake count, so that sleep does not publish.
  One ``break_wait()`` latch covers ``wait()`` and ``poll()``. The call
  that sees it clears the latch on the way out, including a zero timeout.
- ``wait()`` competes with ``serve_completions()`` for the harvest
  and runs callbacks. With no service thread it is the sole reaper.
  ``Ring.running`` is true for the whole call, and for ``poll()``.
  It stays true while a ``serve_completions()`` thread is inside.
  A service thread may start during the call. A callback must not call ``wait()``,
  ``poll()``, or ``serve_completions()``; that re-entry raises
  ``RuntimeError``. A positive
  timeout on ``wait()`` or ``poll()`` is the longest that call may block
  waiting. Callback delivery sits outside that bound, so ``wait()`` can
  run longer than the timeout. Either call may return sooner. A zero
  timeout does not block. It peeks while the completion queue has
  entries, runs those callbacks, and returns when a peek finds none.
  ``wait()`` returns ``None`` either way. A ``break_wait()`` from the
  creating thread sets that leave flag when the thread is already inside
  ``wait()``. Before the call, and while another thread is the
  waiter, it still does nothing. A call from any other thread sets the
  same flag. ``stop_serving()`` does not end ``wait()`` or ``poll()``,
  including after a service thread has joined. Those calls leave on
  ``break_wait()`` or their deadline. The stop flag stays set until
  ``reset_serving()``.
  Blocking sleeps are 100ms
  slices, so ``SIGINT`` raises ``KeyboardInterrupt``. A handler that
  returns does not end the call.

### Removed

- ``construct_close_nowait``, ``construct_shutdown_nowait``,
  ``construct_cancel_nowait``, and ``construct_poll_remove_nowait``.
  Construct the matching op and set ``completion.skip_all``, or use
  ``prepare_*`` with ``callback=False``. ``prepare_*_nowait`` is
  unchanged.

### Changed

- ``wait()`` and ``poll()`` publish the unpublished tail. A zero
  timeout still peeks. ``poll()`` publishes including when a copy is
  already queued. A blocking ``poll()`` sleep still stays in the awake
  count and does not publish again. A zero timeout still does not drop
  the publish floor or latch ``driver_blocks``. SQEs a zero-timeout
  callback prepares stay queued until the next publish. A cross-thread
  peek that publishes a non-empty tail enters.
- ``Ring`` accepts ``auto_break`` (default false). After a delivering
  thread finishes a user-visible burst, the ring issues the
  ``break_wait()`` leave internally. ``wait()`` returns, and a worker
  delivery wakes a parked host. ``poll()`` is unchanged.
- ``Ring`` accepts ``always_submit``. Omit it, or pass ``None``, and
  the value follows SQPOLL: true when that setup bit is set, false
  otherwise. After an SQE is filled, the ring publishes the
  unpublished tail. An explicit false keeps lazy publish on SQPOLL.
  An explicit true publishes after each fill on either ring. A parked
  conflict-FIFO op is published when a later copy fills it.
  If that automatic publish fails, the fill still stands and the next
  ``submit()``, ``wait()``, or ``poll()`` reports the enter.
  ``ring.always_submit`` reads the resolved value. Assigning
  ``ring.always_submit`` raises ``AttributeError``.
- The kernel waiter peeks every completion already sitting in the
  completion queue, copies each one, and every participant then pulls
  a copy and runs the callback. A lone ``wait()`` uses that same queue.
  ``stop_serving()`` takes effect after the copies from that reap have
  been delivered, with any number of workers. ``wait_front_*`` and
  ``wait_back_*`` are gone. ``reap_events`` and ``reap_cqes`` count
  every harvest that returned a completion, whoever held the kernel
  waiter. An empty harvest is not an event. A service thread can reap
  with no ``wait()`` in the loop, so ``reap_events`` can pass
  ``wait_calls``. ``UringApiRingStats`` drops those four fields and
  adds the two. The ABI stays 1.
- ``Ring.wait()`` is the only public wait. ``wait_idle()`` is gone, and
  so is the C slot ``ring_wait_idle``. ``ring_wait`` is that wait and
  still returns ``None``. Removing the slot shifts later capsule
  pointers. The ABI stays 1. ``wait_sync()`` and the per-thread publish
  count that only that drain read are gone too.
- The publish floor starts at 1. A worker publishes when its sleep
  lands on that floor, so the last worker publishes until the host
  calls a blocking ``wait()``. That call drops the floor to 0 and
  leaves it there. A zero timeout does not drop the floor.
  ``wait()`` and ``poll()`` publish the unpublished tail.
- ``publish_threshold`` and ``publish_interval`` are gone, including
  ``URING_API_PUBLISH_THRESHOLD`` and ``URING_API_PUBLISH_INTERVAL``.
  They were stored and never read.
- ``make_room`` and ``SubmissionQueueFull`` are gone. A full submission
  queue always enters: a caller ``prepare()``, a send-all next leg, and
  a copy off a conflict FIFO. A ring that cannot hold the operation
  raises ``RuntimeError`` before that enter. A rejected enter is
  ``OSError``. A stuck poller is ``RuntimeError``. The C slot
  ``ring_make_room`` is gone. Removing it shifts later capsule
  pointers. The ABI stays 1.
- ``auto_submit`` is gone. Publishing is ``submit()``, ``wait()``,
  ``poll()``, a full submission queue, or a sleep that lands on the
  publish floor. The C slot ``ring_auto_submit`` is gone. The capsule
  ABI stays 1.
- ``wait()`` returns ``None``. ``break_wait`` and the timeout are the
  same return. A signal handler that raises still propagates.
- ``wait()`` is the service reap loop even when no worker is
  running. The caller is then the sole reaper. A
  ``serve_completions()`` thread may join during that call.
  ``Ring.running`` is true while ``wait()``, ``poll()``, or
  ``serve_completions()`` is inside. A callback must not call ``wait()``,
  ``poll()``, or ``serve_completions()``; that re-entry raises
  ``RuntimeError``. Sleeps are capped at 100ms so a signal can
  be checked between them. ``break_wait()`` from the creating thread
  sets the leave flag once that thread is inside ``wait()``.
  ``stop_serving()`` stops workers and posts a wake NOP. It does not
  set the leave flag. ``wait()`` and ``poll()`` ignore it because that
  stack slices its own sleeps and leaves on ``break_wait()`` or the
  deadline, whether or not a service thread has joined.
- The stop flag stays set until ``reset_serving()``. A
  ``serve_completions()`` that has not entered yet still sees it and
  returns, so stopping does not wait until every worker is inside.
  ``reset_serving()`` raises ``RuntimeError`` while a worker is inside.
  Join those workers before clearing the flag. ``Ring.server_count`` is
  how many ``serve_completions()`` calls are inside. ``wait()`` and
  ``poll()`` are not counted.
- ``serve_completions()`` checks pending signals when a kernel wait
  returns without a completion. On a worker thread that does nothing.
  On the main thread ``SIGINT`` raises ``KeyboardInterrupt``. A service
  thread blocks in one ``io_uring_wait_cqe``, which returns ``EINTR``.
  The host still wakes its own sleeps every 100ms.

### Added

- ``prepare_*`` methods take an optional callback after ``user_data``.
  Multishot methods keep ``base_sequence`` before that callback.
  ``callback=False`` sets ``skip_all`` on close, shutdown, cancel,
  poll_remove, and ``send_all``, and still returns the handle. Other
  kinds raise ``ValueError``. ``construct_*`` does not take a callback.
- ``bench/http_server.py`` serves one fixed HTTP/1.1 response from a
  per-completion callback on each prepare: multishot accept, a
  caller-owned recv buffer, and either ``send`` or ``send_all``. The
  ring has no fallback callback. ``--keep-alive`` (the default) reads
  the next request on the same connection. ``--no-keep-alive`` closes
  from the send completion. ``--workers`` and ``--sqpoll`` select the
  reap and publish path.
- ``ACCEPT_TCP_NODELAY`` in the ``prepare_accept`` / ``prepare_accept_multishot``
  flags word. The bit is removed before ``accept4``. On success the extension
  sets ``TCP_NODELAY`` before the accepted fd is delivered, including a
  multishot ``MORE`` leg. A ``setsockopt`` failure is ignored and the fd
  is still delivered. An ``AF_UNIX`` listener rejects the option.
- ``prepare_close``, ``construct_close``, and the nowait close helpers take
  keyword-only ``abortive=False``. ``abortive=True`` is a convenience for
  ``setsockopt(SOL_SOCKET, SO_LINGER)`` with a zero timeout, applied when
  that close is accepted onto the conflict FIFO or an SQE, so a TCP
  connection resets. The caller can set the same option and use a normal
  close. That does not mark the fd. Constructing the close does not change
  the socket. A ``setsockopt`` failure is ignored.
- ``Ring.abort_queue(completion)`` marks the per-fd pipeline that completion
  still belongs to, sets the same ``SO_LINGER`` option, and cancels the
  in-progress ``send_all``. The ring does not submit a close. The C API
  slot is ``ring_abort_queue``. The capsule ABI stays 1.
- A nowait ``send_all`` (``skip_all``) that fails marks that fd the same
  way. The mark stays until a close of that fd has its SQE taken.
  Later ``send``, ``sendmsg``, ``shutdown``, and ``send_all`` on that fd
  are submitted with SQE fd ``-1`` and complete ``-EBADF``. The stored fd
  stays the caller's. Close is not rewritten. A waitable or
  ``skip_success`` failure does not mark the fd. An idle fd does not park
  those operations.

### Fixed

- ``Ring.pending_count`` is an atomic counter. Prepare increments it and
  drain decrements it on different threads, so the count no longer takes
  ``completion_mu``. ``pending_count()`` loads it with acquire.
- ``BufGroup.leased_count`` is an atomic counter. ``create_buf_view()``
  and completion packaging increment it outside ``ring_mu``, and some
  recycle paths decrement it without that mutex. On a free-threaded
  build a plain increment could be lost, so ``in_use()`` could report
  idle while a ``BufView`` was still leased.
- ``ring_mu`` is not held across ``PyErr_SetFromErrno``. On CPython
  3.10 and 3.11 that helper can run cyclic GC, and a collected
  ``BufView`` or ``BufGroup`` takes the same non-recursive mutex.
  Init, submit, prepare, and buf-ring setup record the errno under
  the mutex and raise ``OSError`` after it is dropped.
- ``BufView`` recycle and ``BufGroup`` teardown recheck the buf-ring
  mapping after they acquire ``ring_mu``. A contended acquire drops the
  GIL, so ``Ring.close()`` or re-init can unmap that mapping during the
  wait. Recycle no longer republishes a slot, and teardown no longer
  unregisters, against an unmapped ring.
- ``BufView.close()`` and the last ``memoryview`` release recheck
  outstanding exports after they acquire ``ring_mu``. A contended
  acquire drops the GIL, so another thread can export the view during
  that wait. Recycle no longer returns the slot while that export is
  live, and ``close()`` still raises ``BufferError``.
- ``ring_mu`` is not recursive. ``create_buf_view()``,
  ``create_buf_group()``, and a send-all drain of a parked nowait
  completion no longer hold that mutex across a GC allocation or the
  last ``BufView`` / ``BufGroup`` decref. Those teardowns take the same
  mutex, so the old hold could deadlock the calling thread.
- ``Ring`` holds a pthread mutex across submission-queue fill, publish,
  and unmap. The mutex stays held when the calling thread drops the GIL.
  On a GIL build from CPython 3.13 the previous object critical section
  was a no-op, so an SQPOLL slot wait, a close drain, or ring init could
  resume after another thread had already filled or unmapped the ring.
  A free-threaded detach had the same hole. A contended acquire of that
  mutex drops the GIL, so a waiter cannot pin the interpreter while the
  holder has already released it. The lock policy is
  ``docs/RING_LOCK.md``.
- Completion bookkeeping uses a pthread mutex. The previous lock was a
  ``PyMutex`` on free-threaded builds, so a contended wait could suspend
  the ring critical section after an SQE was filled and before
  ``pending_count`` rose. The pthread mutex stays held across that
  bookkeeping and remains lockable from detached drain paths.
- ``wait(0)`` checks signals when a peek returns ``EINTR``. On the main
  thread ``SIGINT`` raises ``KeyboardInterrupt``. When that check does
  not raise, the call peeks again, and that retry does not block.
- ``wait()`` delivers ``KeyboardInterrupt`` when ``SIGINT`` interrupts
  a blocking sleep, including a wait with no timeout. A handler that
  returns does not end the call.
- Cancelling an in-flight ``send_all`` sets abandon before the cancel
  is queued. The leg completion reads that bit under the ring lock
  before it arms another send, so a cancel from another thread is not
  followed by a new leg. The drain finishes with ``-ECANCELED`` unless
  that leg already emptied the buffer. A ``send_all`` still queued, with
  no leg submitted, is filled as a NOP when the drain reaches it. That
  CQE is what ``wait()`` and a callback deliver, and abandon finishes it
  ``-ECANCELED``. The cancel follows the NOP. A full submission queue
  raises ``SubmissionQueueFull`` from ``prepare_cancel`` when
  ``make_room`` is off.
- A completion callback can ``memoryview.release()`` the buffer it
  submitted. The export drops before the callback runs, once the kernel
  is finished with those bytes. A free-threaded waiter resumes inside
  that callback; holding the export until the completion was destroyed
  raised ``BufferError``. A zero-copy send keeps the export until that
  ``Completion`` is destroyed. The ring drops its reference on the
  internal ``NOTIF``; a caller who kept the object holds the export
  after the send result. ``memoryview.release()`` can fail after the
  send has completed. Dropping the reference does not. ``bytes`` cannot
  be overwritten in that window. Mutable buffers such as ``bytearray``
  stay accepted: the caller must not store into them until the
  completion releases the buffer.
- Destroying a ``Ring`` releases a completion parked on a per-fd queue,
  and the buffer that completion owns. The ring keeps
  one reference and moves it with the completion. A second reference used
  to keep that object alive after the ring was gone.
- An abortive close sets ``SO_LINGER`` when it is accepted onto the
  conflict FIFO or an SQE. A construct that is never prepared, and a
  prepare that fails before that acceptance, leave the socket unchanged.
  A link timeout that cannot be filled rolls the close back without the
  option set. A later fill of that same close still applies it. A full
  SQ with ``make_room`` off raises ``SubmissionQueueFull`` and does not
  park the close or clear a mark that is already set.
- ``wait()`` still publishes housekeeping queued while it handles a
  burst when a completion callback raises, or when packaging that
  completion fails after a copy is already queued. The callback or
  packaging error is the one ``wait()`` raises. A flush error beside it
  is reported separately.

### Changed

- There is no fill-wait list, and no userspace check of which thread
  may enter. A thread may still fill a free SQ slot. A full SQ with
  ``make_room`` on enters. An enter the kernel rejects is ``OSError``
  with ``errno`` ``EEXIST`` (``IORING_SETUP_SINGLE_ISSUER`` from
  another task, and ``IORING_SETUP_DEFER_TASKRUN`` for an enter that
  submits or reaps). A full SQ with ``make_room`` off raises
  ``SubmissionQueueFull`` and does not enter. Do not set
  ``SINGLE_ISSUER`` without ``SQPOLL`` when a worker needs to enter,
  and do not set ``DEFER_TASKRUN`` for a worker that enters.
  ``SQPOLL`` with ``SINGLE_ISSUER`` still lets any thread publish,
  because the kernel thread is the issuer. The only handled
  submission-queue condition is a full SQ. Other errors from
  ``io_uring_submit`` raise. On the driving thread that exception
  leaves ``wait()``. A ``serve_completions`` worker stops. That
  failure is unrecoverable. The library does not finish parked work
  or wait for ``pending_count`` to reach 0. The application exits.
  A send-all next leg that cannot be submitted fails that send-all
  (``res`` is ``-EIO``, or ``-ENOMEM`` for ``MemoryError``) and the
  same exception propagates. ``exception_handler`` stays for delivery-callback
  exceptions. A user ``prepare`` that raises inside a delivery
  callback is still one of those. ``break_wait()`` does not pre-check
  the setup flags. With nobody inside ``io_uring_enter`` it returns
  without entering, and a NOP it cannot submit is dropped.
  ``Ring.stats()`` no longer has ``next_leg_park``. The C
  ``UringApiRingStats`` field of that name is gone. The C API ABI
  version stays 1.
- A send-all completion is the only conflict-FIFO drain. It copies
  until the next send-all is active or the FIFO is empty, and a full
  queue enters. ``make_room`` is not consulted. ``prepare()``,
  ``submit()``, and ``wait()`` do not walk that FIFO. If making room
  fails, ``wait()`` raises and a ``serve_completions`` worker stops.
  The head stays queued until the ring is cleared. Clearing the ring
  drops it without delivering a result.
- ``make_room`` is fixed when the ring is created and is independent of
  ``auto_submit``. Both default to true. When ``make_room`` is on,
  ``prepare()`` submits and waits until it can take a slot, on a plain
  ring and under ``SQPOLL``. An enter the kernel rejects is ``OSError``.
  When it is off, a full queue raises ``SubmissionQueueFull`` and does
  not enter. A send-all next leg, and the FIFO copy that completion
  starts, still flush to take a slot. ``Ring(auto_submit=False)`` still makes
  room. Pass ``make_room=False`` to keep a full queue for an explicit
  ``submit()``. Assigning ``ring.make_room`` raises ``AttributeError``.
  The C capsule reads it with ``ring_make_room``. ``ring_new`` leaves
  it on.
- ``auto_submit`` is fixed when the ring is created. ``Ring(auto_submit=False)``
  is the way to turn it off. Assigning ``ring.auto_submit`` raises
  ``AttributeError``. The C capsule no longer has ``ring_set_auto_submit``.
  ``ring_auto_submit`` still reads the value, and ``ring_new`` still leaves
  it on.
- ``skip_owner_break_wait`` is fixed when the ring is created. The default
  stays true, so ``break_wait()`` from the creating thread does nothing.
  ``Ring(skip_owner_break_wait=False)`` keeps that wake sticky for a later
  ``wait()`` or ``wait_idle()`` on another thread. Assigning the attribute
  raises ``AttributeError``. ``URING_API_SKIP_OWNER_BREAK_WAIT`` no longer
  overrides the constructor.
- With ``auto_submit`` off, the application calls ``submit()`` for SQEs
  it prepares. That is the normal rule, not a guarantee. Housekeeping
  is still published from every thread: a send-all next leg, and a
  copy off a per-fd queue. The publish copies the whole unpublished
  tail, so an application SQE already queued can go out with it. An
  enter the kernel rejects is ``OSError``. ``wait()`` keeps reaping
  while that publish armed another leg and nothing user-visible was
  delivered. Making room when the queue is full is the separate
  ``make_room`` flag. See ``docs/AUTO_SUBMIT.md``.
- ``Ring.close()`` with ``IORING_SETUP_SQPOLL`` waits until the kernel
  thread has consumed SQEs that ``submit()`` already published, then
  exits the ring. ``io_uring_queue_exit`` otherwise drops that tail, so
  a detached fd from a nowait close stays open. Unpublished SQEs are
  still dropped. The wait is the same few seconds as a full-SQ slot
  wait. A stuck poller raises ``RuntimeError`` and leaves the ring open.
- ``Ring()`` uses ``IORING_SETUP_SQPOLL`` when ``flags`` is omitted. Pass
  ``flags=0`` for a ring without the kernel poller. An explicit ``flags``
  value is used as given. ``probe()`` and ``is_available()`` still create
  a plain ring. The C API passes its flags integer through, so ``0`` does
  not gain the poller.
- With ``IORING_SETUP_SQPOLL``, ``IORING_SETUP_SINGLE_ISSUER`` does not
  restrict which thread may ``submit()``. The kernel polling thread is
  the issuer, so any thread may publish, including a full-SQ make-room
  when ``make_room`` is on. ``DEFER_TASKRUN`` still pins submit and
  reap to the creating thread: an enter from another thread is
  ``OSError``. The extension does not pre-check either flag.
- ``IORING_SETUP_SQPOLL`` uses the same ``wait()`` publish points as a
  plain ring: before the first reap, and again after a burst when this
  thread's publish count moved. The before-reap publish hands the kernel
  thread an unpublished tail, including a nowait-only queue, before this
  thread blocks. A full submission queue still publishes so ``prepare``
  can take a slot. ``io_uring_submit`` copies the tail; the kernel
  poller issues. A completion handler also publishes when it returns if
  it prepared any SQE, including a direct nowait close, shutdown, or
  poll_remove. The unique-waiter and host-park gates stay off for that
  handler publish.
- With ``IORING_SETUP_SQPOLL``, each publish point calls
  ``io_uring_submit``. liburing copies the tail when its userspace head
  is behind, and it does not enter when that copy published nothing.
  ``Ring.submit()`` and the ``submit_*_sqes`` counters count how far
  ``sqe_tail`` was ahead of that head. They do not count SQEs the kernel
  thread has not issued. A call that copies nothing adds nothing. A
  normal ring still counts what ``io_uring_submit`` submitted.
- ``Ring.stats()`` and ``UringApiRingStats`` no longer have
  ``submit_next_events`` or ``submit_next_sqes``. A send-all continuation
  is prepared with the other SQEs from that completion and submitted by
  the same enter.
- ``Ring.wait`` submits after handling a burst when this thread's
  publish count moved during that handling, the same per-thread count a
  service thread uses after its callback. A plain ring moves the count
  for a waitable SQE. ``SQPOLL`` also moves it for a direct nowait. The
  flush before the first reap still runs once, before the call parks:
  a queue that is already waitable is submitted, including SQEs another
  thread prepared before the call. An SQE another thread queues during
  the burst does not by itself cause that post-burst flush. When this
  thread's count did move, that SQE is submitted with the tail. It stays
  queued only when the burst did not move the count. A burst
  that prepared nothing does not enter. A blocking or timed wait that
  delivered nothing, and was not a ``break_wait``, parks again after
  that flush.
- A service thread enters after a completion callback only when that
  handling prepared a waitable SQE: a completion, a cancel that marks
  the queue waitable, or a close, shutdown, or poll_remove filled from
  a park. A direct close, shutdown, poll_remove, or other non-waitable
  stays queued. ``submit()``, a full submission queue, or a later flush
  that also carries a waitable SQE publishes it, and one already in
  that queue is submitted with the waitable SQE. A link-timeout SQE
  does not count on its own. A host that only polls, such as Qt
  ``turn()``, does not submit that non-waitable batch either:
  ``wait(0)`` flushes only a waitable queue.

### Fixed

- A completion callback submits once after it returns, when a
  completion-service waiter is already held and that handling prepared
  a waitable SQE. That waiter flushes, then blocks in
  ``io_uring_wait_cqe``. Work the callback queued afterwards — the next
  send, or a send-all's first leg — used to sit in the userspace queue.
  The host parked in ``wait_idle`` does not submit again until something
  completes, so the operation never started. Free-threaded builds hit
  this whenever a callback arms the next operation. A callback that
  drops the GIL before ``prepare()`` can hit it on a GIL build too.
  ``prepare()`` itself stays lazy, so several operations from one
  callback share that single enter. The thread counts waitable SQEs it
  committed during the handling. A callback that committed none does
  not enter, so another thread's queued SQEs stay for the harvest flush
  or for ``submit()``. Once the host has blocked in ``wait_idle`` with
  a timeout other than zero, or opened a ``note_driver_waiting(True)``
  span, that enter also requires the host to be inside the span. The
  host submits on the way into the next blocking wait, so the callback
  leaves the queue alone while the host is running. Until that first
  blocking wait the sleep check stays off. An external poller such as
  Qt never parks, so a waitable SQE prepared in the callback is still
  entered.

- Collecting a ``Completion`` that still holds a ``memoryview`` export no
  longer segfaults on CPython 3.10, 3.11, and 3.12. Those versions drop a
  memoryview's managed buffer while the export is still outstanding. The
  completion keeps that export out of cyclic GC and releases it when the
  completion itself is cleared.

### Removed

- ``BufGroup.release_callback`` and ``BufGroup.release_invoked``.
  ``close()`` unregisters the group. An idle group frees the buf ring
  immediately. An armed group stays registered until the last terminal
  CQE, and a second ``close()`` before that CQE does nothing. Hand a
  live group to a cache with that cache's own call.

## [0.1.0rc5] - 2026-10-09

### Changed
- ``Ring.wait`` and ``serve_completions`` submit prepared SQEs only when
  ``sq_waitable`` is set. A cancel sets that bit, so the next wait submits
  it, unless the cancel is nowait and its target is a ``recv_multishot``
  with ``no_deliver_multi`` set: that pair posts nothing a caller waits on.
  A direct close, shutdown, or poll_remove does not set the bit. The same
  op copied out of a park (the ``send_all`` conflict FIFO, or fill-wait)
  does, so the wait that releases that tail submits it. A direct
  non-waitable SQE stays queued until ``submit()``, a full submission
  queue, or a later flush that also carries a waitable SQE. One already
  ahead of that waitable SQE is submitted with it.
- ``Ring.wait`` parks again after a burst that delivered nothing, when this
  thread may submit and the burst was not ``break_wait``. Waitable SQEs
  prepared while handling that burst (including a send-all next leg) are
  submitted before the next park. A timed wait keeps the caller's original
  deadline and parks with the time still left, instead of restarting the
  full timeout. ``wait(0)`` still returns after one harvest. One external
  ``wait()`` is still one ``wait_calls`` count.
- ``BufGroup.close()`` does not take ``close_mu`` when ``release_callback``
  is set. The flag check and the hook call are plain loads and stores.
  Reading or writing ``release_invoked`` does not take that lock either.
  ``close_mu`` remains the hard release against the terminal completion's
  inflight drop.

### Fixed
- Replacing ``Completion.user_data`` is safe while a multishot MORE shell is
  built and while another thread reads the slot. The shell copy and the
  Python and C getters incref under the same mutex as the setter, then
  release it before allocating. A shell keeps the object it copied. The
  terminal leg still reads the armed slot when its callback loads
  ``user_data``. On a free-threaded build ``Py_NewRef`` only makes the
  refcount update atomic. The pointer load is separate, and the object can
  be freed before that update. CPython has no helper that does both.
  GC traverse still borrows the pointer: the mutex belongs to the ring, and
  a completion can be visited after that ring is gone.

### Added
- ``BufGroup.in_use()`` is true when ``inflight_count`` or ``leased_count``
  is non-zero. An armed receive counts before it selects a buffer, and a
  leased ``BufView`` still counts after that receive has completed.
- ``BufGroup.inflight_count``: armed ``recv_buf`` / ``recv_multishot``
  requests on that group. Incremented when the SQE is filled, decremented
  once on the terminal ``!MORE`` CQE (even if that CQE is not delivered).
  Not the number of leased ``BufView``s. With ``release_callback`` set,
  ``close()`` calls the hook on the calling thread and does not unregister.
  The hook is not deferred to the terminal CQE. A hard close (hook unset)
  unregisters immediately when idle, or on the last terminal CQE while a
  receive is still armed. ``close()`` returns ``None``.
- ``BufGroup.release_invoked``. With ``release_callback`` set, the first
  ``close()`` sets this and calls the hook. Later ``close()`` calls do not
  call the hook until the owner sets the flag false. Clearing the hook and
  calling ``close()`` still unregisters; that path ignores the flag.
- ``Completion.no_deliver_multi`` replaces ``no_deliver_cancel``. It only
  drops later CQEs of a ``recv_multishot`` (MORE legs, EOF, errors, and
  the terminal ``-ECANCELED``) without a callback, once the caller wants
  nothing more from the connection. Accept multishot, poll multishot, and
  oneshot completions, including ``-ECANCELED``, are still delivered. The
  flag may be set on any completion; it has no effect unless the kind is
  ``recv_multishot``. Buffers and the in-flight ref are still released.
  An omitted MORE leg does not allocate a shell ``Completion``. An omitted
  terminal leg does not allocate a ``BufView``. The flag can be set after
  ``prepare`` (unlike ``skip_success``) and is not copied onto MORE shells.
  ``construct_cancel``, ``prepare_cancel``, and the ``*_nowait`` pair take
  keyword-only ``no_deliver_multi=False`` and set the flag on the
  **target** before the cancel SQE is submitted. That does not hide the
  cancel request. Later ``recv_multishot`` CQEs are dropped even if that
  cancel never enters the kernel. If that call fails before a cancel SQE
  exists, a bit it just set is cleared. ``no_deliver_multi=False`` does not
  clear a flag already set on the target, and neither does a failed call.
- ``Ring.stats()``: cumulative counters (no reset; subtract two snapshots).
  ``sqe`` SQEs obtained, ``cqe`` CQEs consumed (including wake NOPs, nowait,
  multishot legs, and zero-copy notifications), ``sq_full`` fill attempts
  whose first peek found no free slot, ``next_leg`` send-all continuation
  sends filled. Submit traffic is split into ``submit_main_*`` (the owning
  thread: ``submit()``, the ``wait()`` flush, and the ``submit()`` before
  ``wait_idle``), ``submit_worker_*`` (the ``serve_completions`` harvest
  flush), ``submit_next_*`` (a deliberate continuation enter), and
  ``submit_sq_full_*`` (one bucket for a make-room flush on any thread).
  ``poll()`` does not submit. Each source has an event count and an SQE
  total, so
  ``sqes / events`` is the average batch. ``sqe`` is not that sum: the
  difference is still in the SQ. ``next_leg_park`` counts continuations that
  parked on fill-wait. ``wait_front_*`` / ``wait_back_*`` are harvest bursts
  from ``Ring.wait()`` and the ``serve_completions`` reaper (an event is a
  reap that returned a CQE; ``*_cqes`` is how many that drain consumed; an
  empty wait is not an event; ``poll()`` is neither). ``wait_calls`` counts
  every ``Ring.wait()`` that reached the reap, empty or not.
  ``cqe`` matches the sum
  of the two ``*_cqes`` totals. ``cq_overflow`` copies the kernel overflow
  count (``0`` after ``close()``). C API: ``ring_stats`` (appended;
  pre-release ABI stays 1).
- ``Ring.poll(timeout=None)``: same park as ``wait()`` without harvesting
  and without submitting (``io_uring_wait_cqe`` / peek, no ``cqe_seen``).
  Prepared SQEs stay queued until ``submit()`` or ``wait()``. A later
  ``wait()`` reaps.
  Same timeout, thread rules, and unique-waiter slot as ``wait()``. C API:
  ``ring_poll`` (appended; pre-release ABI stays 1).
- ``Ring(..., cq_entries=N)``: create-time ``IORING_SETUP_CQSIZE``. Must be
  greater than SQ ``entries``; omitted, liburing sizes the CQ at about 2× SQ.
- ``Completion.user_data`` is settable (and clearable with ``None`` / ``del``).
  Clients may drop the payload after delivery to break cycles with waitables;
  kernel SQE identity remains the Completion pointer. C API:
  ``completion_set_user_data`` (appended vtable slot).
- Multishot delivery: an intermediate ``IORING_CQE_F_MORE`` leg delivers a
  shell ``Completion`` with a copied ``user_data``. The terminal ``!MORE``
  leg delivers the armed submit handle.
- ``Completion.take_user_data()``: return the payload and drop the slot.
  Completion callbacks that reverse-link waitables take possession in one
  call. Assign ``None`` or ``del`` to drop without taking. Both share the
  deferred MORE-shell window (``USER_DATA_CLEAR`` while ``aux_refcount > 0``).
  C API: ``completion_take_user_data`` (appended; pre-release ABI stays 1).
- ``prepare_send_all`` / ``construct_send_all``: one waitable that drains a
  stream buffer with repeated ``IORING_OP_SEND`` legs. Partial CQEs are
  consumed internally; success ``res`` is total bytes, clamped to
  ``INT_MAX``; ``result`` holds the full unsigned count. Later legs set
  ``POLL_FIRST`` when probed. ``pending_count()`` stays non-zero until the
  drain terminals, including ``skip_success`` send-all (unlike tagged
  nowait helpers). ``prepare_cancel`` of the handle abandons further legs so a
  parked continuation completes ``-ECANCELED`` instead of flushing another
  send. ``Completion.skip_success`` skips successful delivery and completes
  the handle on error. ``Completion.skip_all`` (implies ``skip_success``)
  skips user delivery entirely; errors go to ``nowait_error_handler``.
  ``user_data`` is only a token. ``prepare_*_nowait`` sets ``skip_all``.
  C API: ``ring_construct_send_all``.
  A filled send-all next-leg is submitted when this thread may enter and a
  unique waiter is already held (may be in ``wait_cqe``); otherwise it stays
  until harvest flush or host ``submit()``
  / ``wait()``, or parks on fill-wait if there is no slot. ``submit()`` fills parked next-legs
  even when ``auto_submit`` is off (kernel-submit a full SQ rather than
  raising ``SubmissionQueueFull``). The count ``submit()`` returns includes
  those room-making flushes, not only the last enter. The next user
  ``prepare`` fills parked next-legs before taking an SQE.
  While a send-all is busy on an fd (SQE filled, in-kernel, or next-leg
  on the fill-wait list), ``prepare`` of send/close/shutdown/further
  send-all on that fd parks on a per-fd conflict FIFO instead of the
  kernel SQ. Recv and other fds stay independent. Drain (fill-wait first,
  then per-fd FIFO) runs from the next user ``prepare``, ``submit()`` /
  ``wait()``, and when the send-all terminals. A conflicting ``prepare``
  parks on the FIFO before leftover drain, so a full SQ does not raise
  ``SubmissionQueueFull`` for send/close on a busy fd. Leftover drain still
  runs for recv / other fds so parked next-legs take the next SQ slot. A
  non-empty FIFO still counts as busy even if ``active`` is already NULL.
  The fd-busy slot is allocated before the SQE is reserved; ``active`` is
  set only after fill. FIFO drain peeks until fill succeeds. CQE drain
  fills SQEs while a slot exists without ``io_uring_enter`` unless
  ``ring_can_submit()``
  (``auto_submit`` and this thread may submit). Cancel of the *active*
  send-all still fills an SQE (abandon + ``ASYNC_CANCEL``); abandon is set
  before leftover drain so a parked next-leg is a NOP rather than another
  send. Cancel of a queued op stays in the FIFO behind its target. SQ-full
  does not spill onto the conflict FIFO. Waitable ops take the in-flight
  ref (and ``pending_count()``) at SQ fill, conflict-FIFO enqueue, or
  fill-wait enqueue; ordinary nowait still does not count. A full SQ while
  draining that FIFO after a terminal send-all CQE does not fail
  ``wait()`` / ``serve_completions()``
  packaging: the completed handle is delivered and the slot stays on the
  drain list for the next issuer ``submit()`` / ``prepare()``.
- ``IORING_RECVSEND_POLL_FIRST`` and ``IORING_CQE_F_SOCK_NONEMPTY``.
  ``prepare_recv`` / ``construct_recv`` and recvmsg take ``flags`` (cargo
  then ``user_data``). ``POLL_FIRST`` is applied to SQE ``ioprio`` (not
  ``msg_flags``). Bit 0 is also ``MSG_OOB``: that value is poll-first,
  not out-of-band (send already took ``flags``, so this is a behaviour
  change for any existing ``MSG_OOB`` caller).
  ``probe()["IORING_RECVSEND_POLL_FIRST"]`` is the kernel 5.19 floor.
  C API: ``ring_construct_recv`` / ``recvmsg`` take ``flags``.
  ``POLL_FIRST`` on ``recv_multishot`` is unsupported (untested in
  liburing; can strand a ``MORE`` handle with no EOF CQE) and is not
  applied to that SQE.

### Removed
- ``Ring.experimental_send_all_submit_next`` and
  ``URING_API_SEND_ALL_SUBMIT_NEXT``. A filled next-leg is submitted when
  this thread may enter and a unique waiter is already held; otherwise the
  next harvest flush or host ``submit()`` publishes it.
- ``Completion.clear_user_data()`` and C ``completion_clear_user_data``.
  ``take_user_data()`` is the same deferred-clear and also returns the
  payload. Rebuild C clients that cached ``offsetof``.

### Changed
- Drop dead ``from_delivery_thread`` wait path (serve no longer calls
  ``wait()``). Collapse duplicate parked-SQE drain helpers; inline ``wait()``
  post-callback flush uses ``wait_flush_pending_sqes``.
- Internal SQ fill uses ``get_sqe_try`` (1 when a slot was taken, 0 when
  full with no exception, -1 on error). ``prepare()`` raises
  ``SubmissionQueueFull`` when that returns 0 and the operation is not
  parked. Next-leg, leftover drain, and non-issuer park no longer
  build-and-clear that exception as control flow.
- ``serve_completions`` consumes one CQE at a time. A lone worker packs
  immediately; extra workers take copies from a CQE FIFO (they never enter
  the CQ). TAKE does not ``io_uring_submit`` after a CQE (avoids unbatching
  the SQ). Next-leg still uses ``auto_submit`` to make SQ room when this
  thread may enter; it parks on fill-wait when it cannot. A filled next-leg
  is submitted when a unique waiter is already held and this thread may
  enter.
- ``Ring.wait()`` consumes one CQE to completion (package, next-leg /
  fill-wait, optional callback) and peeks the rest. The harvest-then-package
  staging buffer is gone; threaded workers keep a CQE FIFO only as a work
  list.
- Split ``uring_api_prepare.c``: construct factories and ``prepare_*`` sugar
  live in ``uring_api_construct.c``; fill-wait / conflict parks in
  ``uring_api_park.c``; send-all drain in ``uring_api_send_all.c``; SQE fill
  stays in ``uring_api_prepare.c``. ``skip_success_omit_delivery`` is a
  packaging filter in ``uring_api_dispatch.c``.
- Cancel / poll_remove no longer default ``user_data`` to the target handle.
  The target is ``cancel_target``. Pass a token if the ack needs one.
- Internal drain helpers are ``drain_parked`` / ``clear_parked`` (fill-wait
  then conflict FIFOs). Docs use **fill-wait** for the ring-wide park list,
  not "issuer-fill". README has a three-seat table (SQ, conflict FIFO,
  fill-wait).
- ``IORING_SETUP_SINGLE_ISSUER``: any thread may ``prepare`` if the SQ has a
  slot. When a non-issuer would have to enter to make a slot, the handle
  parks on a ring-wide fill-wait list (same circular ``Completion*`` FIFO as
  the conflict queue). Send-all next-leg parks the active handle there.
  ``submit()`` / wait auto-flush stay issuer-only. The owner is the thread
  that created the ring (not the first ``submit()``). Issuer
  ``auto_submit=False`` still raises ``SubmissionQueueFull``.
- C API / docs: ``ring_prepare`` counts conflict-FIFO and fill-wait parks as
  accepted; ``completion_prepared`` / ``Completion.prepared`` stay true only
  after an SQE fill. README / AGENTS / ROADMAP spell out leftover drain
  (fill-wait first, then per-fd FIFO), CQE fill without enter, and conflict
  FIFO vs SQ-full overflow.
- On Python 3.15+, keyword methods use ``METH_FASTCALL`` with
  ``PyArg_ParseArrayAndKeywords``. Older Pythons keep
  ``PyArg_ParseTupleAndKeywords``. ``Ring.__init__`` stays tuple+dict
  (``tp_init`` cannot switch calling convention).
- **Cargo then ``user_data``.** ``prepare_*`` / ``construct_*`` take SQE cargo
  first and ``user_data`` last. METH_FASTCALL three-arg send / accept is now
  ``(fd, data, flags)`` / ``(fd, flags)``, not a token after the fd. ``openat``
  is positional ``dfd, path, flags, mode=0, user_data=None`` (no
  ``dfd=`` keyword-only tail). C construct signatures already used this order.
- Python ``construct_*_multishot`` / ``prepare_*_multishot`` (recv, accept,
  poll) take optional last positional ``base_sequence=0`` after ``user_data``.
  That seeds ``completion.sequence`` before the SQE is filled, so
  auto_submit / SQPOLL cannot harvest a CQE still numbered 0. Existing
  positional cargo-then-``user_data`` calls stay valid. C construct stays
  cargo-only; C clients use ``completion_set_sequence`` after construct.
  Setting ``completion.sequence`` after construct (before ``Ring.prepare``)
  still works.
- C capsule appends ``completion_set_sequence`` and ``ring_wait_idle``.
  Pre-release ABI version stays 1; rebuild C clients that cache
  ``offsetof``. ``ring_wait_idle(timeout)`` parks until ``break_wait``
  (``timeout < 0`` blocks).

### Fixed
- A terminal send-all CQE always releases the fd-busy slot, even if
  ``complete()`` / result packaging fails (OOM). FIFO close/send must not wait
  on a CQE that will never come.
- Ring GC traverse visits conflict-FIFO Completions, so a parked nowait whose
  ``user_data`` points at the ring is collectable.
- Conflicting ``prepare`` (send/close/shutdown/further send-all) parks on the
  per-fd FIFO before leftover drain, so ``auto_submit=False`` plus a full SQ
  does not drop a close/send that should have queued behind a parked next-leg.
- ``prepare_cancel`` of a send-all sets ``SEND_ALL_ABANDON`` before flushing
  parked next-legs, so a continuation is filled as a NOP rather than another
  send. Previously abandon was set only when filling the cancel SQE, after
  that flush (and not at all if the flush raised ``SubmissionQueueFull``).
- Nowait cancel CQEs with ``-ENOENT`` or ``-EALREADY`` (lost race against an
  already-completed or already-completing target) do not invoke
  ``nowait_error_handler``. Waitable cancel still reports those as
  ``res < 0``. Other negative nowait cancel results still fail.
- ``Completion.take_user_data()`` (and ``user_data = None``) defers
  clearing the armed handle while ``aux_refcount > 0``. Two
  ``serve_completions`` workers could deliver ``!MORE`` and nerf
  ``user_data`` before an earlier MORE shell copied it (dropped CQE).
  The pending clear is applied after the last staged leg is packaged —
  same window as the in-flight handle ref, without a second long-lived
  pointer. Shells and idle handles still clear immediately.
- Docs: ``README.md`` / ``AGENTS.md`` describe the multishot in-flight
  ``DECREF`` (``aux_refcount`` / ``AUX_DECREF``) and the deferred
  ``USER_DATA_CLEAR`` flag. ``take_user_data()`` after ``Ring``
  deallocation is undefined (borrowed ring mutex; no per-handle lock).

### Added
- ``Ring.pending_count()``: number of waitable Completions still in flight
  (the prepare in-flight ref). Construct-only and nowait ops are not
  counted; a multishot handle counts as one until its terminal CQE is
  packaged. C API: ``ring_pending_count``.
- **Construct then prepare** for every waitable op. ``construct_*`` binds cargo
  (sidecar or ``cancel_target``) without an SQE so reverse links can be armed
  first. ``Ring.prepare(completion_or_sequence)`` fills SQEs and returns the
  count. Python ``prepare_*`` is construct+prepare sugar. Nowait
  close/shutdown/cancel/poll_remove are temporary ``Completion`` holds
  (``construct_*_nowait`` or ``completion.skip_all = True``); prepare stamps a
  tagged SQE and drops the handle. Cross-ring prepare is undefined; a failed
  batch may leave the prefix prepared. C API: ``ring_construct_*`` +
  ``ring_prepare`` (no per-op submit slots).
- ``Ring.auto_submit`` (constructor keyword and property; default ``True``) and
  ``SubmissionQueueFull``. When on, a full SQ flushes from prepare, and
  ``wait()`` / ``serve_completions()`` flush before parking. When off, prepare
  raises ``SubmissionQueueFull`` instead of flushing, and wait/serve do not
  submit — call ``Ring.submit()`` first. C API: ``ring_auto_submit`` /
  ``ring_set_auto_submit``.

### Removed
- ``Ring.pre_submit`` and C API ``ring_set_pre_submit`` / ``ring_set_c_pre_submit``.
  Arm reverse links after construct (or after prepare returns) on the thread
  that will cancel; serialise with multi-leg re-arm (see tealetio
  ``UringProactor``).
- C API per-op ``ring_submit_*`` / ``ring_submit_*_nowait``. C clients
  construct then ``ring_prepare()``; ``ring_submit`` remains the flush. Rebuild
  C clients.

### Changed
- The unique CQ waiter always ``io_uring_submit``s before harvest when this
  thread may enter. There is no ``worker_auto_submit`` switch (the
  pre-release C accessors are removed; rebuild C clients). TAKE workers
  never ``io_uring_submit``. ``auto_submit`` still gates host ``wait()`` and
  whether this thread may enter. A filled send-all next-leg is submitted
  when that waiter is already held.
- Python ``Ring.submit_*`` / ``submit_*_nowait`` renamed to ``prepare_*`` /
  ``prepare_*_nowait``. They only fill SQEs; ``Ring.submit()`` is the flush.
- **Lazy submit:** ``prepare_*`` and nowait helpers only fill SQEs. Flush with
  ``Ring.submit()``, or — when ``auto_submit`` is on — ``wait()`` / serve, a
  full SQ, or post-delivery. ``break_wait`` still submits its wake NOP.
  ``auto_submit=False`` raises ``SubmissionQueueFull`` on a full SQ. Cancel and
  poll_remove are fully lazy like other prepares. C API: ``ring_submit``.
- Some ``prepare_*`` methods are positional-only (``METH_FASTCALL``): close,
  shutdown, cancel, poll_remove, accept, poll, poll_multishot.

### Added
- ``IORING_SETUP_SQPOLL`` exported for ``Ring(..., flags=...)``. Opt-in kernel
  SQ polling; creation may fail (privileges, container policy). No special
  probe — handle ``OSError`` at ring construction. Liburing's submit path
  wakes a sleeping poller (``IORING_SQ_NEED_WAKEUP``) automatically.
- Nowait prepares (no ``Completion``, no delivery; return
  ``None``). Internal nowait SQE token; ``IOSQE_CQE_SKIP_SUCCESS`` when
  ``IORING_FEAT_CQE_SKIP`` is available; failure CQEs (``res < 0``) invoke
  ``Ring.nowait_error_handler`` when set:
  - ``prepare_close_nowait(fd)``
  - ``prepare_shutdown_nowait(fd, how)``
  - ``prepare_cancel_nowait(completion)`` — cancel ack only; target is still a
    waitable handle
  - ``prepare_poll_remove_nowait(completion)`` — remove ack only
  C clients use ``ring_construct_*`` + ``completion_set_nowait`` +
  ``ring_prepare`` (no dedicated nowait vtable slots).
- `Ring.nowait_error_handler`: optional ``hook(context)`` when a nowait
  CQE fails (``res < 0`` only). Successful nowait CQEs — which still arrive when
  ``IOSQE_CQE_SKIP_SUCCESS`` is unavailable — are dropped silently and never
  invoke the hook. Nowait cancel ``-ENOENT`` / ``-EALREADY`` are also silent
  (waitable cancel still reports them). Context keys: ``message``, ``ring``, ``res``, ``flags``,
  ``kind`` (``COMPLETION_KIND_*`` from the tagged SQE), ``fd`` (advisory int, or
  ``None`` for cancel/poll_remove; may truncate huge fds). Invoked after CQ
  drain (same GIL window as packaging/delivery; not under the drain lock). Must
  not re-enter ring wait/serve. If the hook raises, ``exception_handler`` is
  used (same shape as delivery-callback failures, with ``completion=None``);
  if that is unset or also raises, the error is written as unraisable
  and the drain continues. C API: ``ring_set_nowait_error_handler()`` (appended
  vtable slot).
- SQE ``user_data`` tagging: ``Completion*`` keeps bits 1:0 clear; specials use
  bit 0 set (wake ``…01``, nowait ``…11`` with kind+fd payload). Replaces static
  token addresses for wake/nowait.

- `Ring.wait_idle(timeout=None)`: host-side idle park separate from CQ reaping.
  Parks until `break_wait` or `close` (or timeout). Returns `True` if signalled,
  `False` on timeout.
- `Ring.break_wait()`: opens the `wait_idle` park **immediately**. When
  completion service is idle, best-effort submits **one** internal NOP CQE so a
  blocking `wait()` on an empty CQ can return; while serve workers are active the
  NOP is skipped (idle only). The NOP uses tagged wake ``user_data`` (``…01``;
  no ``Completion`` object); reaping marks it seen and discards it. Duplicate
  in-flight wake tokens are acceptable. NOP failure still succeeds after
  signalling.
- `BufGroup.release_callback` and `BufGroup.close()`: optional owner hook for
  pool reuse. When `release_callback` is set, `close()` calls
  `release_callback(group)` and leaves the provided-buffer ring intact. When it
  is unset, `close()` frees the kernel buf ring (same work as finalization).
  Dealloc still frees the group if nothing called `close()`, and does not invoke
  the callback. Owners that truly dispose a group (for example a cache drain)
  should clear `release_callback` before `close()`.
- `Ring.exception_handler`: optional callback invoked when a delivery callback
  raises (Python or C). The handler receives a context dict with `message`,
  `exception`, `ring`, and `completion` (the CQE being delivered, or `None` for
  nowait-handler failures). When it returns normally, that worker continues
  serving; when it is unset or raises, `serve_completions()` exits with the
  exception and only that worker stops. C API: `ring_set_exception_handler()`.
- `prepare_accept_multishot(..., base_sequence=0)`: optional start index for
  multishot accept leg numbering, matching `prepare_recv_multishot`. The first
  successful accept CQE uses `completion.sequence == base_sequence`, then
  increments. C API: `ring_construct_accept_multishot(..., base_sequence)`.

### Fixed
- (Historical, pre_submit era) After an SQE was reserved and linked to a
  ``Completion``, failure in the removed ``pre_submit`` path rewrote that SQE
  as a wake NOP before the caller dropped the ``Completion`` ref, avoiding a
  dangling pointer on a later successful submit. With hooks gone, prepare either
  links successfully or never reserves; that neutralize path is removed.
- `Ring.break_wait()` opens the `wait_idle` park before (and independent of) the
  internal NOP submit, so a full submission queue cannot drop scheduler wakeups.

### Changed
- Delivery callbacks (`Ring.callback` and `UringApi_CCompletionCallback`) are
  invoked **once per user-visible CQE**, not once per drain with a Python list.
  Drain still peeks extra CQEs, but uring-api iterates them in C. Typical
  waits deliver one or two CQEs; wrapping those in a list and iterating again
  in Python was wasteful and locked the C side into batching. `wait()` without
  a callback still returns a list (built lazily; internal CQEs such as
  zero-copy NOTIF never allocate one). ``break_wait`` wake NOPs are discarded
  at staging. Empty drains (timeout, internals-only) skip the callback and
  `wait` still returns `None`. Each `wait` snapshots the callback once, so a
  blocked pull-mode waiter cannot have its list discarded if another thread
  sets `Ring.callback` (`WAITING` does not lock the setter). Callback-mode
  drain returns `None`, not an empty list; finish does not re-read the
  property. An unrecovered callback error still invokes later CQEs in that
  drain (later failures are unraisable). Inline ``wait()`` callback drain
  does not drop the GIL between CQEs (that hand-off was for worker
  interleaving; workers now take one CQE from the queue with the mutex
  dropped). `exception_handler`
  context uses `completion` for the CQE that raised. Callback pointers must
  not be changed while `serve_completions()` workers are active.
  `URING_API_CAPI_ABI_VERSION` remains **1** while the package is pre-release;
  clients must check `struct_size` and null-check vtable pointers they rely on.
- ``serve_completions`` workers share a staged-CQE work queue (mutex + condvar).
  One thread is the unique kernel waiter (``wait_cqe`` + peek); it publishes
  staged CQEs and wakes the others. Each worker takes **one** CQE, drops the
  mutex, and runs the callback, then circles back. The last worker to exit
  packages leftover queued CQEs (first callback error still propagates;
  later ones are unraisable). Publish steals the harvest buffer when the
  queue is empty so a second grow cannot drop already-seen CQEs.
  Pull-mode ``wait()`` is unchanged (exclusive with workers). The old
  ``cqe_drain_lock`` is gone.
- `prepare_accept()` and `prepare_accept_multishot()` no longer pass a peer
  sockaddr buffer to the kernel. Delivered completions expose the accepted fd
  only; resolve peer addresses with `getpeername()` when needed.

## [0.1.0rc4] - 2026-07-12

### Fixed
- Release workflow: publish job checks out the repository before creating the
  GitHub release (rc3 wheels reached PyPI but the release step failed).

## [0.1.0rc3] - 2026-07-12

### Added
- `Completion.cancel_target` exposes the operation being cancelled on cancel and
  poll_remove completions.

### Changed
- `submit_cancel()` and `submit_poll_remove()` accept optional `user_data` for
  the cancel completion CQE, matching other submit helpers.

## [0.1.0rc2] - 2026-07-03

### Added
- Provided-buffer receive: `BufGroup`, `BufView`, `submit_recv_buf()`, and
  `submit_recv_multishot()` with leased `BufView` completions.
- Poll operations: `submit_poll()`, `submit_poll_multishot()`, and
  `submit_poll_remove()`.
- Positional file I/O: `submit_read()`, `submit_write()`, and `submit_openat()`.
- Async file metadata: `submit_statx()`, `submit_statx_fdsize()`, `statx_st_size()`,
  and statx layout constants.
- `CompletionKind` `IntEnum` exported from `uring_api`.
- Kernel version floor gating for named `probe()` capabilities (#38).

### Changed
- C API clients call `_impl` submit paths directly instead of bouncing through
  Python methods.
- Consolidated provided-buffer completion kinds (`RECV_BUF`, `RECV_MULTISHOT`).
- `submit_recv_multishot()` requires an explicit caller-owned `BufGroup`.
- Enforce `IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN` thread
  ownership for submit, `wait()`, `break_wait()`, and `serve_completions()`.
- Moved native extension sources into `src/_uring_api/`, matching core `tealet`'s
  `src/_tealet/` layout.
- Split the monolithic test suite into focused modules with shared `conftest.py`
  and `helpers.py` (see `tests/README.md`).
- Aligned `pyproject.toml` package-data with `setup.py` so wheels ship
  `uring_api_completion_kinds.h` alongside `uring_api_capi.h`.

### Fixed
- `BufGroup` / `BufView` lifecycle, GC traversal, and buffer recycle hardening.
- Per-ring `BufGroup` ID recycling after group release (#33).

## [0.1.0rc1] - 2026-06-29

### Notes
- First `uring-api` release candidate with ring lifecycle, socket submit/wait
  operations, callback-thread completion delivery, and the public C API capsule.

