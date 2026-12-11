# Tealet and asyncio coexistence

`tealetio` can sit inside an asyncio loop, and it can host an asyncio loop.
Both arrangements are implemented and covered by in-repo tests for ordinary
sockets, timers, and a cross-thread wakeup. Which one to keep depends on
running the same workloads on each pattern, including an io_uring proactor
and a Windows proactor, and keeping the one that wins on library
compatibility and on performance.

One asyncio loop per thread. A loop owns transports, timers, and task
identity for that thread. A loop per tealet task would re-enter that state.

The callable surface (`await_()`, `run_async()`, `run_asyncio_in_tealet()`,
the forwarding loops) is the [Python API reference](PYTHON_API.md). This
note is what those pieces are for, what has been exercised, and which
experiments are still worth running.

## What is already running

### Shared bridge

A tealet task waits for asyncio with `scheduler.await_()`. A coroutine is
driven with `asynkit.coro_drive`. A yielded `None` is a tealet yield. A
yielded asyncio future is waited directly, and the same driver resumes when
it completes, without an outer asyncio `Task` for that coroutine. Anything
else the coroutine yields raises. A non-coroutine awaitable is wrapped in a
task. Cancelling the waiting tealet schedules `future.cancel()` on the loop.

`Event.swait()` parks a tealet. `await event.wait()` parks an asyncio task.
`set()` wakes both. `Future.result()` is the tealet spelling; `await future`
is the asyncio spelling.

`await_()` clears tealetio's current-task marker while the coroutine runs, so
awaited async code does not observe itself as a scheduler task. It does not
install an asyncio `Task`. Timeouts, task groups, and other APIs that read
`asyncio.current_task()` stay outside this path. `get_running_loop()` has to
succeed, so the tealet must be on a thread that already has a running loop.

### Asyncio hosting tealetio

`run_in_asyncio()` / `run_async()` / `AsyncRunner` drive tealet work from an
asyncio task. `AsyncScheduler` parks on an `asyncio.Event` and returns to the
loop with `asyncio.sleep(0)` between batches. Its `sock_*` helpers and
`add_reader` / `add_writer` call the host loop, so this path uses whatever
selector that loop already has. No second selector is registered.

`AsyncProactorScheduler` is the same host with a private proactor for tealet
IO. The default `UringProactor` starts completion threads. `wait_async()`
flushes the submission queue and parks on an `EventWakeupManager`; the loop
does not reap the ring. `bind_loop()` wires that event to the loop.
`completion_threads=0` has no service thread, so `wait_async()` runs
`ring.wait()` in a thread-pool executor.

`AsyncSelectorScheduler` is hosted the same way and keeps its own selector,
a second readiness set beside the loop. The path that uses asyncio's
selector is `AsyncScheduler`, above.

### Tealetio hosting asyncio

`run_asyncio_in_tealet()` runs one asyncio entry on a temporary sync
scheduler. A background task alternates `asyncio.sleep(0)` and
`scheduler.sleep(0)` so sibling tealets still run. On Python 3.11+ the
inner `asyncio.Runner` installs SIGINT on the main thread when the handler
is still the default. Python 3.10 installs none. `handle_sigint=True`
installs the tealet handler first, and the inner Runner then leaves SIGINT
alone. An explicit `loop_factory` replaces the loop chosen below.

A selector scheduler gets `TealetSelectorEventLoop`.
`ForwardingSelector.register()` puts the fds on the scheduler selector,
including the self-pipe when the loop starts. `select()` parks the pump
tealet, and arms `call_later` when the timeout is finite. Readiness and
timers share that one wait.

A proactor scheduler gets `TealetProactorEventLoop`. `ForwardingProactor`
turns asyncio proactor calls into tealet proactor calls: `send` is
`send_all`, `accept` returns `(conn, peername)`, and `select()` is
`proactor.wait()`. `sendfile` raises `SendfileNotAvailableError`.

When that proactor is a `UringProactor`, the helper does not hand the ring to
the loop. It builds a separate `SelectorProactor` for the loop and leaves
tealet IO on the ring. The ring allows one blocking `wait()`. The helper
keeps the scheduler's wait and the loop's `select()` off the same ring.

A tealet that constructs `TealetProactorEventLoop()` itself does use the
scheduler's proactor, including a `UringProactor`. In that shape the loop
runs on the tealet, so it is the only `wait()` on the ring.

## What the tests cover

In-repo tests, not a CPython `test_asyncio` run:

- `await_()` exchanges bytes on a socket pair with the loop outside tealetio,
  and again with tealetio hosting the loop. A yielded future is resumed
  without an extra loop task. The current-task marker is clear inside the
  awaited coroutine.
- `AsyncScheduler` does `sock_recv`, `sock_recv_into`, `sock_sendall`,
  accept/connect, datagrams, and reader/writer callbacks on the host loop.
  `arun` with an explicit budget returns to asyncio. `run_async` and
  `run_in_asyncio` run an entry and restore the previous scheduler.
- `AsyncProactorScheduler` completes a tealet `sock_recv` from inside
  `asyncio.run` without blocking the loop. `wake_wait()` unparks
  `wait_async()`.
- `TealetSelectorEventLoop` runs an asyncio timer, a socket recv, and
  `call_soon_threadsafe` on a `SyncSelectorScheduler`.
- `TealetProactorEventLoop` runs a socket recv, `call_soon_threadsafe`,
  `start_server`, and an SSL echo on a `SyncProactorScheduler`. On a machine
  where `uring_api` is available that proactor is the ring, and the loop is
  the only waiter.
- `run_asyncio_in_tealet` picks the proactor loop by default, the selector
  loop for a selector scheduler, honours `loop_factory`, and lets a sibling
  tealet run before the entry finishes.

No test compares these patterns on throughput or latency. No test posts
through Windows `IocpProactor`. No test registers `ring.fd` on an asyncio
selector.

## Still open

The target is one IO manager. The inner runtime borrows the outer one's
selector or proactor, and both loops post there. The private `UringProactor`
beside a hosting asyncio loop, and the side `SelectorProactor` beside a uring
scheduler, are two managers. They stay in the comparison where a borrowed
facade cannot express the backend.

Four facades cover the borrow. The last word is what the inner runtime
sees. The word before it is the outer IO manager. Same-family pairs match
the outer's model. The cross-family pairs may not earn their keep; that is
part of what to measure. Sleep is shared by all four and is not designed yet.

### Asyncio hosting tealetio

The host loop already owns the IO manager. Tealetio should see a `Proactor`
that posts on it, so `scheduler.io` and streams use the same wait as the
loop. `AsyncScheduler.sock_*` and `add_reader` are a few helpers on the host
selector. They are not a proactor, so streams cannot sit on them.
`AsyncSelectorScheduler` still owns a second selector.

`AsyncSelectorProactor` is a tealet `Proactor` that delegates to the selector
in the hosting loop. `recv` / `send` / `accept` / `connect` register the fd
with `add_reader` / `add_writer` and finish with one non-blocking call, the
same completion shape as `SelectorProactor`, on the loop's selector.
`wait_async` parks the tealet until that registration fires. This needs a
loop that implements `add_reader`. A Windows `ProactorEventLoop` does not, so
this facade is the selector-host path.

`AsyncProactorProactor` is a tealet `Proactor` that delegates to the proactor
already inside a hosting `ProactorEventLoop`. On Windows that is
`IocpProactor`. The loop is already in that proactor's `select`, so the
facade posts the operation and parks the tealet until the loop's completion
runs. It does not call `select` itself. `AsyncProactorScheduler` would take
either facade as its proactor factory.

### Tealetio hosting asyncio

The scheduler already owns the IO manager. The asyncio loop should post
there. One same-family case already does: `ForwardingSelector` and
`TealetSelectorEventLoop` run a selector loop on the scheduler's selector.
Readiness, timers, and the self-pipe share that wait. That is the baseline.

`TealetioProactorSelector` runs a `SelectorEventLoop` inside a tealet
proactor. `register` / `select` borrow that proactor: a readiness interest
becomes a proactor poll or a oneshot recv, and the completion is reported as
a selector event. On io_uring the ring can poll, so this is a real
experiment. On a completion port such as IOCP, "readable" means a recv was
already posted, which is the proactor loop's model. This facade may not
make sense there.

`TealetioProactorProactor` runs a `ProactorEventLoop` inside a tealet
proactor. `ForwardingProactor` and `TealetProactorEventLoop` are this facade
for the operations: `send` is `send_all`, `accept` returns `(conn, peername)`.
The wait is not borrowed yet. `select()` calls `proactor.wait()`, so the
loop is a second sleeper. `run_asyncio_in_tealet` avoids that on a
`UringProactor` by building a side `SelectorProactor` for the loop. The
experiment is one proactor, with `select()` parking the pump tealet until
the outer wait reports the completion.

Borrowing in both directions at once loops. A process picks one outer
manager. `AsyncProactorProactor` on a loop that is itself a
`TealetioProactorProactor` calls tealet, which calls asyncio, which calls
tealet.

### Sleep

How each side sleeps is still open. It can be designed around one kernel
sleep, owned by the outer loop.

An inner `sleep(delay)` registers a deadline on the outer clock and parks
the inner task. `AsyncScheduler` already reads `loop.time`. An inner
`sleep(0)` yields to the outer so the other runtime can run. The hosted
pump already alternates `asyncio.sleep(0)` and `scheduler.sleep(0)`. That
is a yield. The inner `select` or `wait` parks the same way and does not
enter the kernel while the outer can wait.

Both sides also have `call_later` and their own timer heap. If those heaps
stay separate, the outer wait has to learn the inner's next deadline, and a
firing timer has to wake the runtime that registered it. That hand-off is
the piece to design before any of the four facades can block correctly.

### Native uring under an asyncio host

A private ring is the two-manager alternative to `AsyncSelectorProactor`.
The host selector cannot do uring multishot or `send_all`. Today's hosted
ring is `AsyncProactorScheduler` with the default `UringProactor`: workers
call `serve_completions()`, and the loop only waits on an
`EventWakeupManager` after `bind_loop()`. That is tested for a single recv.

The next shape of this alternative puts the harvest on the loop thread and
drops the worker. `bind_loop()` registers `loop.add_reader(ring.fd, ...)`.
`Ring.fd` is the completion port, not the sockets the ring owns. The
callback runs on the loop thread:

1. `ring.wait(0)` harvests and delivers.
2. Ready tealets run, or the hosting task is woken.

The fd is level-triggered. Skipping the harvest while it is readable makes
the loop spin. `remove_reader` on close. Do not also run
`serve_completions()` on that ring. `IORING_SETUP_DEFER_TASKRUN` does not
mark the fd readable until the owner enters, and the owner is inside the
selector's `select` rather than `io_uring_enter`, so that flag stays off
here.

A host that cannot `add_reader`, such as the unmerged uring-asyncio
experiment, can `prepare_poll(ring.fd)` on its outer ring. `Ring.poll()`
is the fallback that holds the unique waiter: it copies ready completions
onto the queue and returns without a callback. `add_reader` does not hold
that waiter while the host is in `select`.

### How to read the results

Run one echo and one small-request load on each row. On Linux first. On
Windows, `AsyncProactorProactor` over `IocpProactor` and, if it still looks
viable, `TealetioProactorSelector`. Record whether asyncio libraries see a
normal loop, whether `call_soon_threadsafe` wakes, whether SSL and
`start_server` work, and whether a second thread can enter the ring.

- `AsyncSelectorProactor` on a selector loop
- `AsyncProactorProactor` on a proactor loop, including Windows
  `IocpProactor`
- `ForwardingSelector` / `TealetSelectorEventLoop` (what runs now)
- `TealetioProactorSelector` on a uring scheduler
- `TealetioProactorProactor` on one proactor, with the loop's `select()`
  parking instead of calling `wait()`
- a private `UringProactor` under asyncio, workers first, then
  `add_reader(ring.fd)`

Keep the row that holds `call_soon_threadsafe`, SSL, and a real asyncio
`Task` where the workload needs them, at the better cost. A slower row stays
available when an application needs that embedding.
