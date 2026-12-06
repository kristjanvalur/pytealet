# Auto-submit

`Ring(auto_submit=False)` means the application calls `submit()` for the
SQEs it prepares. That is the normal rule, not a guarantee that a queued
SQE stays invisible. Housekeeping the library arms later is published on
its own, and that publish copies the whole unpublished tail, so an
application SQE already sitting there can go out with it.

`True` (the default) publishes application SQEs at a few fixed points.
It does not decide what happens when the submission queue is full. That
is `make_room`, also fixed at construction and also on by default. The
two flags are independent. `ring_new` leaves both on.

Setup flags are not stored on this policy. `IORING_SETUP_SINGLE_ISSUER`
and `IORING_SETUP_DEFER_TASKRUN` are the caller's contract with the
kernel. A thread that must not `io_uring_enter` finds out when it does:
the call raises `OSError` with `errno` `EEXIST`. A path that does not
enter does not raise. Filling a free SQ slot is not an enter.

## Application SQEs

An application SQE is one `prepare()` filled, on the driving thread or
inside a completion callback.

With `auto_submit` off:

- a lone `wait()` and `poll()` do not publish it on their own.
- a `serve_completions` thread publishes the whole tail only when its
  sleep would leave nobody awake. A blocking `wait_idle` uses that
  loop and drops the count for each sleep. With no service thread it
  is the only participant, so those sleeps publish. Workers do not
  consult `auto_submit`. A sole `wait_idle` does not either.
- otherwise the SQE stays unpublished until `Ring.submit()`, until
  `make_room` submits a tail it is already on, or until a housekeeping
  publish on a lone `wait()` copies that tail.

With `auto_submit` on, a lone `wait()` also publishes:

- before the reap, when the queue holds a waitable SQE (under `SQPOLL`,
  whenever the tail is unpublished);
- after a burst in which this thread prepared one.

A service thread uses one publish either way. It does not consult
`auto_submit`.

The ring keeps an awake count, `cqe_unblocked`, under the same mutex as
the completion condvar. It starts at 1 for the driving thread. Each
`serve_completions` thread adds one on entry and drops it on the way
out. A thread drops it while blocked in that condvar or in the kernel
reap, and puts it back when it wakes. While workers are running, a
blocking `wait_idle` is one of those threads, with or without service
threads: timeout `None` or greater than zero, and each sleep is capped
at 100ms so a signal can be checked between slices. With no service
thread that call is the only participant, so the drop publishes. A
zero timeout is a poll and does not. A thread inside a callback is
still awake.

The thread whose drop would hit zero publishes the unpublished tail
(`sqe_tail` minus liburing's userspace head) and then blocks. One enter
covers that tail, including a nowait-only queue and a send-all next
leg. An empty publish does not enter on a plain ring. While the driving
thread is outside `wait_idle`, the count stays at least 1, so a worker
leaves the tail queued. The host's `submit()`, or the sleep that would
leave nobody awake, publishes it. A callback that is still running
does the same: that sleep does not publish, and the callback's thread
publishes when it later sleeps.

A driving thread that only polls never drops its count, so workers
never publish. A later switch can take that thread out of the count.
That is the Qt case, where the host calls `poll` and never `wait_idle`.

`publish_threshold` and `publish_interval` are still accepted and
stored. The service loop does not read them, and neither does a lone
`wait()`. A lone `wait()` uses the per-thread count, skipping the enter
when this thread prepared nothing it tracks.

Omitted `publish_threshold` reads `URING_API_PUBLISH_THRESHOLD` when
that variable is set. Omitted `publish_interval` reads
`URING_API_PUBLISH_INTERVAL` the same way. An explicit argument wins,
including 0. The unit of the interval is seconds, so `1e-3` is a
millisecond and `1e-6` is a microsecond.

`Ring.submit()` publishes either way. It does not read `auto_submit`
or `make_room`. An enter the kernel rejects is `OSError` on every one
of these paths.

## Make-room

`make_room` is what `prepare()` does when the submission queue has no
free slot. It is not a signal that the kernel is behind on socket
buffers. The wait is the issuer catching up: inside `submit()` on a
plain ring, and after the publish under `SQPOLL`, until the kernel
thread has consumed a slot. Both look the same to the caller.
`prepare()` blocks until the new SQE is queued, or the stuck-queue
timeout fires.

With `make_room` on (the default):

- `prepare()` publishes the unpublished tail and waits for a slot. The
  SQE that did not fit is queued after that publish, so it starts the
  next unpublished batch. An enter the kernel rejects is `OSError`.
- A send-all next leg on a lone `wait()` uses a stricter rule. A full
  queue submits that tail and then takes a slot, even when `make_room`
  is off. There is no caller to retry the leg. That enter is `OSError`
  when the kernel rejects it, and the send-all fails. While
  `serve_completions` is running the leg follows `make_room`, the same
  as a caller `prepare()`.
- A free slot is filled with no enter, from any thread.

With `make_room` off:

- A full queue raises `SubmissionQueueFull`. That path does not enter,
  so a setup flag the kernel would reject does not show up here.
- On a lone `wait()`, a send-all next leg and the FIFO copy that
  completion starts still flush. While workers are running they do not.
  A full queue fails that leg, or leaves the FIFO head queued. Any
  other failure of that submit fails the handling.

`auto_submit=True` with `make_room=False` still publishes at the points
above and raises when `prepare()` cannot fit. `auto_submit=False` with
`make_room` left on still requires `submit()` for a normal batch, and
submits on its own when that batch has filled the queue. A linked
operation and its timeout still reserve both slots together.

## Housekeeping SQEs

Some SQEs are filled by the library, not by a `prepare()` the application
can submit at that moment:

- a send-all next leg, including one filled after the drain was abandoned;
- a copy off a per-fd conflict FIFO.

A lone `wait()` publishes those even if `auto_submit` is off. The
application is inside that wait, so it will not call `submit()` for a
leg the wait itself just armed. The publish copies the whole
unpublished tail. An enter the kernel rejects is `OSError`. A next leg
that cannot be submitted also fails the send-all.

While `serve_completions` is running those SQEs get no separate publish.
A next leg and a FIFO copy are ordinary queued SQEs. They go out when
the last awake thread is about to sleep. A full queue follows
`make_room`, so a prepare that cannot wait for that sleep still enters.
Leaving one queued does not stall `wait_idle` on its own: if every
worker is already asleep, the park publishes the tail; if a callback is
still running, that thread publishes when it later sleeps. The host
still `submit()`s the work it prepared before it parks.

On a single-threaded ring that work is mostly send-all next legs and the
per-fd queue. A lone `wait()` publishes it when the burst ends. A service
thread folds it into the same publish as every other SQE, not a separate
enter when the handler returns. Use `SQPOLL` with `SINGLE_ISSUER` when
that thread must enter.
Do not set `DEFER_TASKRUN` for a worker that enters, and do not set
`SINGLE_ISSUER` without `SQPOLL` when it must.

`io_uring_submit` publishes the whole unpublished tail. A lone-wait
housekeeping publish therefore includes any application SQE already
queued, ahead of the housekeeping SQE or behind it, including one a
callback `prepare()` added before that publish. SQEs prepared after
that publish are not included. They wait for `submit()`, or for a later
publish. An application that needs a batch to stay invisible should not
leave those SQEs queued across a completion that will arm housekeeping
on a lone `wait()`. A service thread does not publish early just
because that completion armed a next leg.

There is no separate mark for "this parked op was already covered by
`submit()`". A `prepare()` that parked because the fd was busy is
copied when that send-all completes. The copy runs until the next
send-all is active or the FIFO is empty. On a lone `wait()` a full
queue enters and `make_room` is not read. While workers are running
the copy follows `make_room`. `prepare()`, `submit()`, and `wait()` do not
walk the FIFO again.

If that copy cannot take a slot, the head stays on the FIFO. Operations
already copied in the same walk are ordinary SQEs. Nothing walks the
rest later. `wait()` raises with the submit error. A
`serve_completions` worker stops. A next leg that cannot be submitted
is a different failure: that send-all finishes with `res` `-EIO`, or
`-ENOMEM` for `MemoryError`, and the same exception propagates.

## A failed submit is not recoverable

The only submission-queue condition a caller can handle is a full queue
on their own `prepare()`, and only when `make_room` is off. That raises
`SubmissionQueueFull` and does not enter. The caller submits and tries
again.

Any other failure to submit is fatal for the ring. `io_uring_submit`
returning an error is `OSError`, including `EEXIST` when the setup flags
do not allow this thread to enter. Under `SQPOLL`, a publish that
returns success while the slot is still taken is retried for a few
seconds and then raises `RuntimeError`. On a plain ring a stuck queue
raises `RuntimeError` immediately. `MemoryError` while arming a link
timeout is the same class of failure.

The library is not designed to handle that. It does not complete the
operations still parked on a conflict FIFO, and it does not wait until
`pending_count` reaches 0. Those completions keep their in-flight
references until the ring is cleared. `close()` drops them without
delivering a result. `UringProactor.close()` does not wait for in-flight
work either.

An application that sees the exception exits. On the driving thread it
leaves `wait()`. A `serve_completions` worker stops, and the process
has to notice that and exit. Waiting for idle after this error hangs:
the parked head never completes, and a dead worker is no longer reaping
operations already in the kernel.

## No service thread

The driving thread is the only reaper. `wait()` publishes housekeeping
filled while handling that burst, then keeps reaping when the burst
delivered nothing user-visible and that publish armed another leg. A
callback that raises, or packaging that fails after a copy is already
queued, still gets that publish. The callback or packaging error is the
one `wait()` raises. A flush error beside it is reported separately.
One `wait()` can finish a multi-leg send while another thread reads the
socket. The same thread cannot `recv` during that repark. `wait(0)` does
not repark.

An application prepare made before `wait()` stays unpublished when
`auto_submit` is off, unless that wait publishes housekeeping and the
prepare is already on the tail. Otherwise the driving thread calls
`submit()`.

## Service threads

The classes are the same. Who publishes is not.

Workers ignore `auto_submit`. They publish only when the awake count
would hit zero. That count includes the driving thread until a blocking
`wait_idle`, and it includes a thread that is still inside a callback.
The thread about to wait on the condvar, or about to enter the kernel
for a reap, publishes when it is the last one awake and then sleeps. A
burst shares one enter. If the host is still outside `wait_idle`, the
worker leaves the tail queued. The host's `submit()` before the park,
or the park itself when the workers are already asleep, publishes it.
A send-all next leg filled in that handling is part of the tail. It
does not cause an enter of its own.

That publish is unconditional. An empty queue is cheap: on a plain ring
`io_uring_submit` is not called when nothing is queued. The per-thread
prepared count stays for a lone `wait()`, which still has to tell a
burst that prepared nothing from one that filled a waitable SQE.
Service threads do not read it.

`make_room` is unchanged. Off means a full queue raises
`SubmissionQueueFull` from the callback's `prepare()` and does not
enter. On means that prepare submits to take a slot. A free slot is
still filled with no enter, and the last-awake publish is what makes the
filled SQE visible.

A free slot is still filled from any thread, with no enter.
`SINGLE_ISSUER` without `SQPOLL` then fails the following publish: the
worker stops with `OSError` (`EEXIST`), and the filled SQE stays
unpublished. With `SQPOLL` the kernel thread is the issuer, so any
thread may publish. `DEFER_TASKRUN` rejects an enter from another
thread, including a blocking `wait()`, `poll()`, or
`serve_completions()`. A peek (`wait(0)` / `poll(0)`) that does not
enter does not raise. `break_wait()` does not pre-check. With nobody
inside `io_uring_enter` it returns without entering. A NOP it cannot
submit is dropped, and the call does not raise.

The housekeeping count is per thread, shared by every ring that thread
touches. On a lone `wait()`, housekeeping filled on one ring during a
handler can publish another ring's unpublished tail on the same thread.
A service thread does not read that count.

## Policy fields

`ring_submission_policy_apply` fills `UringApiSubmissionPolicy` from
`auto_submit`, `make_room`, and `IORING_SETUP_SQPOLL`. Flags that
restrict which thread may enter are not stored. The same fields apply
on every thread.

| Field | Follows |
| --- | --- |
| `auto_submit` | The constructor. On by default. `ring_policy_before_reap` for a lone `wait()`. Service threads publish when `cqe_unblocked` would hit zero, either way. |
| `make_room` | The constructor. On by default. `ring_policy_on_sq_full`. |
| `callback_submit` | Stored for the lone `wait()` flush. Off when `auto_submit` is off. `END_OF_TURN` under `SQPOLL`, so that flush also counts a direct nowait. The service loop does not read it. |

`submit()` does not read `auto_submit`. A lone `wait()` still publishes
housekeeping. A service thread publishes a next leg only with the rest
of the tail. A forbidden enter is `OSError` from the kernel.
