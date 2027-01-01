# Publishing prepared SQEs

`prepare()` fills a free submission-queue slot and does not enter. The
kernel sees that work when something publishes the unpublished tail.
When `always_submit` is on, that publish happens after each fill. The
keyword is omitted by default. An SQPOLL ring then turns it on, because
the publish is a tail store. A plain ring leaves it off, because that
publish is an enter. Pass `always_submit=False` to keep lazy publish on
SQPOLL, or `always_submit=True` to publish after each fill on either
ring. `ring.always_submit` reads the resolved value. A failed automatic
publish after a successful fill is ignored: the SQE stays filled, and
the next `submit()`, `wait()`, or `poll()` reports that enter. A
make-room enter that fails while taking a slot still fails the fill. Defaulting the
flag off on SQPOLL left an SQE filled while no callback was returning
unpublished until `submit()`, `wait()`, `poll()`, a full queue, or a
sleep. Defaulting it on for a plain ring paid an enter per fill. A
full queue always enters so the new SQE can be filled.

`Ring.submit()` publishes the unpublished tail. An enter the kernel
rejects is `OSError`.

`wait()` publishes that same tail. A blocking call publishes when a
sleep lands on the publish floor. A zero timeout still publishes; it
peeks and does not sleep. `poll()` publishes the unpublished tail as
well. `serve_completions()` publishes when a sleep lands on the
publish floor.

Setup flags are not stored on this policy. `IORING_SETUP_SINGLE_ISSUER`
and `IORING_SETUP_DEFER_TASKRUN` are the caller's contract with the
kernel. A thread that must not `io_uring_enter` finds out when it does:
the call raises `OSError` with `errno` `EEXIST`. A path that does not
enter does not raise. Filling a free SQ slot is not an enter.

## What `wait()` publishes

`wait()` is the host's entry into the same reap loop as
`serve_completions()`. It publishes the unpublished tail. A blocking
call publishes when a sleep lands on the publish floor. A zero timeout
still publishes, then peeks: it does not sleep, and it does not drop
the publish floor.

A blocking `wait()` with no service thread is the only participant, so
each of its sleeps publishes. That includes the sleep before the first
reap when the completion queue is empty. A burst that delivered nothing
user-visible, and was not a `break_wait`, parks again. A timed wait
keeps its original deadline. A zero timeout peeks while the completion
queue still has entries, and returns when a peek finds none. When
`always_submit` is off, SQEs a callback prepares during that peek stay
queued until the next `submit()`, `wait()`, `poll()`, or blocking
sleep. With the default SQPOLL `always_submit`, that fill is already
published.

While workers are running, a blocking `wait()` joins that loop. After
the floor has dropped to 0, a plain ring leaves the tail queued while
this thread is awake. Call `submit()` when that tail has to run before
the next sleep. Under `IORING_SETUP_SQPOLL` the callback return
publishes it first. With the default SQPOLL `always_submit`, the fill
itself already published. See below.

One enter copies the whole unpublished tail, so a send-all next leg or
a parked copy goes out with any application SQE already queued.

## SQPOLL publishes when the callback returns

`io_uring_submit` under `IORING_SETUP_SQPOLL` stores the submission
tail. The kernel thread issues those SQEs. Holding that store until
every counted thread is about to sleep leaves the tail invisible while
a callback, or the host, is still running.

When a callback returns, an SQPOLL ring publishes the unpublished tail
if there is one. An empty tail does not call `io_uring_submit`. A
failed package or callback skips this publish. The tail is still
published by a later callback return, `submit()`, `wait()`, `poll()`,
or a sleep on the floor. A send-all next leg filled while packaging the completion, and
an SQE the callback prepared, go out on that publish. SQEs another
thread already filled and has not published ride along: one store
covers the whole tail.

A plain ring does not do this. That enter is a syscall, so it stays on
the sleep that lands on the floor. On an SQPOLL ring the same return
publishes every SQE already in the tail, including one another thread
filled outside the callback. With the default `always_submit` on an
SQPOLL ring, an SQE filled while no callback is returning is already
published. Pass `always_submit=False` and that SQE waits for
`submit()`, `wait()`, `poll()`, a full queue, or that sleep.

## The awake count

A `serve_completions` thread publishes the unpublished tail when its
sleep lands on the publish floor. The count, `cqe_unblocked`, lives under
the same mutex as the completion condvar. It starts at 1 for the driving
thread. Each service thread adds one on entry and drops it on the way
out. A thread drops it while blocked in that condvar or in the kernel
reap, and puts it back when it wakes.

The floor, `min_sleeping`, starts at 1. The driving thread is counted,
and it is not a sleeper yet, so the last worker publishes. The first
blocking `wait()` drops the floor to 0 before that call sleeps, and
leaves it there. After that, a sleep publishes only when it would leave
nobody awake. A zero timeout does not drop the floor. `poll()` does not
either. `note_driver_waiting` does not move the floor.

While workers are running, a blocking `wait()` is one of those threads.
With no service thread that call is the only participant, so the drop
publishes. A thread inside a callback is still awake.

One enter covers that tail, including a nowait-only queue and a send-all
next leg. An empty publish does not enter on a plain ring. After the
floor has dropped, a plain-ring worker leaves the tail queued while the
driving thread is awake. The host's `submit()`, `wait()`, `poll()`,
or the sleep that lands on the floor, publishes it. An SQPOLL ring has
already published that tail when the callback returned. With the
default SQPOLL `always_submit`, the fill itself already published.

A blocking `poll()` may sleep in the kernel or on the condvar. It
stays in the awake count, so that sleep does not publish. The call
publishes the unpublished tail, including when a copy is already
queued. A driver that only polls can use that publish. With workers,
and before any blocking `wait()`, the last worker publishes. When
`always_submit` is off, SQEs the host prepares after those workers
are already asleep still wait for `submit()`, `poll()`, `wait()`, or
a later sleep. With the default SQPOLL `always_submit`, that fill is
already published.

## A full queue

A full submission queue is not a signal that the kernel is behind on
socket buffers. `prepare()` publishes the unpublished tail and waits for
a slot. The wait is the issuer catching up: inside `submit()` on a
plain ring, and after the publish under `SQPOLL`, until the kernel
thread has consumed a slot.

- `prepare()` publishes that tail and then queues the SQE that did not
  fit. An enter the kernel rejects is `OSError`.
- A send-all next leg and a copy off a conflict FIFO do the same. There
  is no caller to retry the leg.
- A free slot is filled with no enter, from any thread.
- A ring that cannot hold the operation raises `RuntimeError` before
  any enter. A stuck poller is the same error.

`wait()` and `poll()` publish the unpublished tail. A blocking `wait()`
also publishes when it sleeps onto the floor. A linked operation and
its timeout still reserve both slots together. A shortfall does not
take the first slot.

## Library SQEs

Some SQEs are filled by the library, not by a `prepare()` the application
can submit at that moment:

- a send-all next leg, including one filled after the drain was abandoned;
- a copy off a per-fd conflict FIFO.

Both go out with the publish that covers the rest of the tail:
`submit()`, a full queue, a callback return on an SQPOLL ring,
`wait()`, `poll()`, or a sleep that lands on the floor. A lone
blocking `wait()` publishes them when it sleeps, and on SQPOLL also
when the callback that armed them returns.
The application is inside that wait, so it will not call `submit()` for
a leg the wait itself just armed. On a plain ring, while
`serve_completions` is running, those SQEs go out when the last awake
thread is about to sleep. A full queue enters on that path too.

`io_uring_submit` publishes the whole unpublished tail. An application
SQE already queued, ahead of the library SQE or behind it, goes out with
it. When `always_submit` is off, SQEs prepared after that publish wait
for `submit()`, or for a later publish. With the default SQPOLL
`always_submit`, that later fill is already published.

## A failed submit is not recoverable

A full queue is not a caller error. `prepare()` enters and takes the
slot. A ring that cannot hold the operation raises `RuntimeError`
before that enter.

Any failure to submit is fatal for the ring. `io_uring_submit`
returning an error is `OSError`, including `EEXIST` when the setup flags
do not allow this thread to enter. The automatic `always_submit`
publish after a successful fill is the exception: that enter is left
for the next `submit()`, `wait()`, or `poll()`. Under `SQPOLL`, a
publish that returns success while the slot is still taken is retried
for a few seconds and then raises `RuntimeError`. On a plain ring a
stuck queue raises `RuntimeError` immediately. `MemoryError` while
arming a link timeout is the same class of failure.

The library does not complete the operations still parked on a conflict
FIFO, and it does not wait until `pending_count` reaches 0. `close()`
drops them without delivering a result.

## SQPOLL and a plain ring

`submit()` and the sleep publish both call `io_uring_submit`. Under
`SQPOLL` that call is unconditional. liburing copies the tail when its
userspace head is behind, and an empty copy does not enter. On a plain
ring an empty queue does not enter. The recorded batch is that copy
(`sqe_tail - sqe_head`), not SQEs the kernel thread has not issued.

Setup flags are not a stored policy. A forbidden enter is `OSError`
from the kernel. With `SQPOLL` any thread may publish, including the
enter that frees a full SQ.
