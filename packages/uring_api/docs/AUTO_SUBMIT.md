# Publishing prepared SQEs

`prepare()` fills a free submission-queue slot and does not enter. The
kernel sees that work when something publishes the unpublished tail.
There is no switch for that. A lone `wait()` always publishes before it
sleeps. A full queue always enters so the new SQE can be filled.

`Ring.submit()` publishes the unpublished tail. An enter the kernel
rejects is `OSError`.

Setup flags are not stored on this policy. `IORING_SETUP_SINGLE_ISSUER`
and `IORING_SETUP_DEFER_TASKRUN` are the caller's contract with the
kernel. A thread that must not `io_uring_enter` finds out when it does:
the call raises `OSError` with `errno` `EEXIST`. A path that does not
enter does not raise. Filling a free SQ slot is not an enter.

## What `wait()` publishes

A lone `wait()` publishes at two points.

Before the first reap, a plain ring publishes when the queue holds a
waitable SQE. A direct nowait stays queued until `submit()`, a full SQ,
or a later waitable flush. Under `SQPOLL` that same point publishes any
unpublished tail, including a nowait-only queue. `io_uring_submit` copies
the tail when liburing's userspace head is behind, and an empty copy does
not enter.

After a burst, it publishes when this thread's publish count moved. A
plain ring moves that count for a waitable SQE. `SQPOLL` also moves it
for a direct nowait. A burst that prepared nothing does not enter. The
publish copies the whole unpublished tail, so an application SQE already
queued goes out with a send-all next leg or a parked copy.

A blocking or timed `wait()` that delivered nothing user-visible, and was
not a `break_wait`, parks again after that flush. A peek returns. `wait()`
does not flush merely because the queue is full.

A cancel sets the waitable bit, so the next `wait()` submits it, unless
that cancel is nowait and its target is a `recv_multishot` with
`no_deliver_multi`. A direct close, shutdown, or poll_remove does not set
the bit. The same op copied out of a conflict FIFO does.

## The awake count

A `serve_completions` thread publishes the unpublished tail only when its
sleep would leave nobody awake. The count, `cqe_unblocked`, lives under
the same mutex as the completion condvar. It starts at 1 for the driving
thread. Each service thread adds one on entry and drops it on the way
out. A thread drops it while blocked in that condvar or in the kernel
reap, and puts it back when it wakes.

While workers are running, a blocking `wait_idle` is one of those
threads, with or without service threads. With no service thread that
call is the only participant, so the drop publishes. A zero timeout is a
poll and does not. A thread inside a callback is still awake.

One enter covers that tail, including a nowait-only queue and a send-all
next leg. An empty publish does not enter on a plain ring. While the
driving thread is outside `wait_idle`, the count stays at least 1, so a
worker leaves the tail queued. The host's `submit()`, or the sleep that
would leave nobody awake, publishes it.

A driving thread that only polls never drops its count, so workers never
publish. That is the Qt case, where the host calls `poll` and never
`wait_idle`. A later switch can take that thread out of the count.

`publish_threshold` and `publish_interval` are still accepted and stored.
Nothing in the service loop or a lone `wait()` reads them. Omitted
arguments read `URING_API_PUBLISH_THRESHOLD` and
`URING_API_PUBLISH_INTERVAL` when those variables are set. An explicit
argument wins, including 0. The unit of the interval is seconds.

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

`wait()` still publishes a waitable queue. A linked operation and its
timeout still reserve both slots together. A shortfall does not take
the first slot.

## Library SQEs

Some SQEs are filled by the library, not by a `prepare()` the application
can submit at that moment:

- a send-all next leg, including one filled after the drain was abandoned;
- a copy off a per-fd conflict FIFO.

Both are waitable fills, so they move the same publish count as a caller
`prepare()`. A lone `wait()` publishes them when the burst ends. The
application is inside that wait, so it will not call `submit()` for a
leg the wait itself just armed. While `serve_completions` is running
those SQEs get no separate publish. They go out when the last awake
thread is about to sleep. A full queue enters on that path too.

`io_uring_submit` publishes the whole unpublished tail. An application
SQE already queued, ahead of the library SQE or behind it, goes out with
it. SQEs prepared after that publish wait for `submit()`, or for a later
publish.

## A failed submit is not recoverable

A full queue is not a caller error. `prepare()` enters and takes the
slot. A ring that cannot hold the operation raises `RuntimeError`
before that enter.

Any failure to submit is fatal for the ring. `io_uring_submit`
returning an error is `OSError`, including `EEXIST` when the setup flags
do not allow this thread to enter. Under `SQPOLL`, a publish that
returns success while the slot is still taken is retried for a few
seconds and then raises `RuntimeError`. On a plain ring a stuck queue
raises `RuntimeError` immediately. `MemoryError` while arming a link
timeout is the same class of failure.

The library does not complete the operations still parked on a conflict
FIFO, and it does not wait until `pending_count` reaches 0. `close()`
drops them without delivering a result.

## Policy fields

`ring_submission_policy_apply` fills `UringApiSubmissionPolicy` from
`IORING_SETUP_SQPOLL`. Flags that restrict which thread may enter are
not stored. The same field applies on every thread. A full queue enters
either way.

| Field | Follows |
| --- | --- |
| `callback_submit` | `END_OF_TURN` under `SQPOLL`, so the lone `wait()` flush also counts a direct nowait. `WHEN_WAITER_HELD` on a plain ring. Nothing reads that value: the flush uses the publish count. The service loop does not read the field. |

`submit()` does not read the policy. A forbidden enter is `OSError` from
the kernel.
