# Ring mutex

`Ring` serialises submission-queue fill, publish, the conflict FIFO, and
unmap with its own pthread mutex, `ring_mu`. That mutex stays held when
the calling thread drops the GIL. Completion bookkeeping is a second
pthread mutex, `completion_mu`. The copy queue and the unique waiter use
`cqe_mu`.

The lock order is `ring_mu`, then `completion_mu`. A path that holds
`completion_mu` drops it before it takes `ring_mu`. `cqe_mu` is dropped
before a publish that takes `ring_mu`. `BufView` takes its own object
critical section first, then `ring_mu`. A contended `ring_mu` acquire
drops the GIL, so close and the last buffer release recheck
`export_count` after the mutex is held. Recycle and BufGroup teardown
recheck the buf-ring mapping after that wait as well: close can unmap
it, and a later re-init can set `initialized` again while the old
mapping is already gone. `ring_mu` is not recursive.
A hold must not allocate a GC object or drop the last reference of a
`BufView` or `BufGroup`: that teardown takes `ring_mu` again.
`PyErr_SetFromErrno` can run cyclic GC as well, so an `OSError` errno
is recorded under the mutex and raised after it is dropped.

## Why the ring lock is a pthread mutex

Prepare checks that the ring is open, that the fd is free or already
ours, and that a send-all is not abandoned, then waits for a free SQ
slot and fills it. Those checks and the fill are one exclusive hold.
`io_uring_get_sqe` advances the userspace SQ cursor, so two threads
filling without that hold race on the SQ itself. A link timeout reserves
two slots, fills the operation, then takes the second slot with a bare
`io_uring_get_sqe`. Close, re-init, and dealloc unmap the mapped ring
under the same hold. Init maps the ring under it as well.

Several of those holds drop the GIL: the SQPOLL slot wait, the SQPOLL
drain before unmap, and `io_uring_queue_init_params`. The lock has to
survive that detach.

A Python object critical section does not. On a GIL build from CPython
3.13, `Py_BEGIN_CRITICAL_SECTION` is a no-op, so the GIL was the only
serialiser and `Py_BEGIN_ALLOW_THREADS` opened the ring. On a
free-threaded build the critical section is real, and detach suspends
it. CPython 3.10 to 3.12 had no such macro, so those builds already
held a `PyThread` lock across the wait. `ring_mu` is that exclusive hold
on every supported build.

A post-wait recheck of SQ space is already what `sq_prepare_room` does.
It does not restore the earlier prepare decisions, and it does not make
the fill exclusive. After a slot wait that dropped the lock, two threads
can both see an fd idle and submit conflicting ops; a later send-all leg
can arm after `prepare_cancel` set abandon; a link-timeout pair can lose
its reserved second slot; close can unmap while prepare is waiting.
Revalidating every prepare decision after the wait would still need a
real lock around `io_uring_get_sqe`. The mutex keeps the invariant the
fill path is already written against.

## What stays held across the wait

When the SQ is full under `IORING_SETUP_SQPOLL`, prepare waits with the
GIL released and `ring_mu` still held, for up to a few seconds. Other
Python threads can run. They cannot prepare, submit, or unmap this ring
until the waiter finishes. SQ space is freed by the poller, so that wait
does not need another Python thread to take `ring_mu`.

A contended acquire of `ring_mu` drops the GIL and then waits. The
holder may already have dropped the GIL while keeping the mutex. A
waiter that blocked with the GIL held would stop that holder from
taking the GIL back.

`completion_mu` can be taken from a detached drain. A contended wait on
`completion_mu` parks. It does not drop `ring_mu`.
