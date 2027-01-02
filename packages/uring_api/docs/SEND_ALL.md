# Synthetic send-all

`prepare_send_all` is one waitable that drains a stream buffer with ordinary
`IORING_OP_SEND` legs. Send, shutdown, and close on that fd wait on a per-fd
conflict FIFO so they cannot pass a drain that is still in the submission
queue or in the kernel.

This note is why the queues are split. The user contract — one completion,
`prepared`, `pending_count`, cancel, skip flags — is in `README.md`.
Publishing is [Auto-submit](AUTO_SUBMIT.md). tealetio submits stream sends
through `construct_send_all`. `SendBuffer` still coalesces small writes; the
ring op does not.

`IOSQE_IO_LINK` is not a substitute: you cannot pre-build N linked sends for
one buffer, and linking send+close would close after a partial first send.
Kernel `MSG_WAITALL` is not a reliable stream send-all either. The op is
copying send. Zero-copy legs are a different CQE machine; see **Still open**.

---

## Two queues

A ring-wide userspace list in front of the submission queue was tried and
dropped. It duplicated the kernel queue and bought nothing send-all needs.
**SQ size (`Ring(entries=…)`) is the batch limit.**

The submission queue cannot serialise a drain by itself. Anything already in
it is published on the next enter, including a close sitting behind a
send-all that still has remaining legs. The one userspace queue is the
per-fd conflict FIFO. It holds `Completion`s, not SQEs. When the fd is free
again, the send-all completion copies them through
`prepare_one_constructed_ex` with `from_parked=1` (never `later_leg`).
That shared function is the same fill a normal `prepare()` uses.

| Place | What | Role |
| --- | --- | --- |
| **Kernel SQ** | liburing SQEs | Filled by `prepare()` when the fd is not send-all-busy. Next publish runs them. |
| **Conflict FIFO** | Per-fd FIFO of `Completion *` | Ops that conflict with a send-all whose SQE is already filled. `prepared` stays false. |

```text
construct_*                 cargo on Completion, caller-owned
      │
      ▼
prepare()
      │
      ├─ no conflict        get_sqe_try + prep_*  → kernel SQ
      │                     if send-all: fd becomes busy
      └─ conflicts          append that fd’s conflict FIFO
                            (except cancel of the active send-all → SQ)

publish                  always_submit fill, submit(), wait(), poll(),
                         a full SQ, or a sleep on the floor
                         (see Auto-submit)

send-all completion      busy cleared; copy that fd’s FIFO into the SQ
                         until the next send-all is active or it is empty
```

Busy is set when a send-all **SQE is filled**, not after `io_uring_submit`.
`prepare([send_all, close])` therefore serialises in one batch: the first
item fills an SQE and sets busy, the second goes to the FIFO.
`prepare(close)` then `prepare(send_all)` publishes close first. That is
caller order.

A full submission queue does not spill onto the FIFO. The FIFO is fd-busy
serialisation, not SQ backpressure. `prepare()`, `submit()`, and `wait()`
do not walk it. The send-all completion is the only drain. A copy that
cannot take a slot leaves the head queued and raises. Earlier copies in
that walk are already SQEs. The library does not complete the ones left
behind.

Storing the FIFO as copied `io_uring_sqe` structs would still need the
`Completion`: buffer views, nowait tagging, `cancel_target`, the in-flight
ref, and Python identity. The kernel SQ is already the cyclic array of
pending SQEs.

| State | Where | `prepared` |
| --- | --- | --- |
| constructed only | caller | false |
| conflict-queued | per-fd FIFO | false |
| SQE filled | liburing SQ, then the kernel | true |

### Worked example

Same fd=5 except the recv, which is full-duplex and does not conflict.

**1. `prepare(send_all A)` (1 MiB)**

```text
conflict[5]: []
kernel SQ:   [A first-leg]
busy[5]:     A
```

**2. `prepare(close-nowait C)`, `prepare(recv R)`**

```text
conflict[5]: [C]
kernel SQ:   [A first-leg, R]
busy[5]:     A
```

Close is parked. Recv joins A in the SQ.

**3. Publish**

The kernel sees the send-all first leg and the recv. Close is not an SQE,
so it is not published.

**4. Partial CQE for A** (64 KiB of 1 MiB)

Same Completion A, offset advanced. One next-leg SQE is filled into the
kernel SQ. C stays on the FIFO. Recv may complete on its own.

**5. Terminal CQE for A**

`busy[5]` clears. The completion copies the FIFO: C fills an SQE. Close
follows the finished drain.

**6. Caller order `A, B, cancel(B), close`**

After A is in the SQ, later prepares park:

```text
conflict[5]: [B, cancel(B), close]
```

A terminals, then the copy runs:

| Pop | Decision |
| --- | --- |
| B send-all | SQ, `busy[5]=B` |
| cancel(B) | cancel of the active drain: abandon, and an `ASYNC_CANCEL` SQE for B |
| close | back on conflict[5], because B is now busy |

A close prepared before B would copy first. The FIFO keeps the order the
caller prepared.

---

## What conflicts

Busy means this fd has a send-all whose current leg is in the SQ or in the
kernel. Recv, accept, poll, connect, and other fds stay independent.

`prepare()` parks these on that fd’s FIFO:

- `send` / `send_zc` / `sendmsg` / `sendmsg_zc` / a further `send_all`
- `shutdown` / `shutdown_nowait`
- `close` / `close_nowait`
- `cancel` / `cancel_nowait` of a target that is itself on this FIFO

Cancel of the active send-all, or of a send that is already prepared, fills
an SQE now. `sendmsg` is in the conflict set because on `SOCK_STREAM` it is
a scatter-gather send. `sendto` is a datagram helper and does not park.
Connect on the same fd during a drain is left non-conflicting; growing that
set needs a test.

The ring holds one reference to a parked completion. Moving it onto an SQE
does not take another. A next leg is that same completion, not a second park.

**Fd reuse.** If Python `socket.close()` bypasses the ring while a drain is
live, the table is stale and the next occupant of that fd number is
serialised by mistake. Once an fd has used send-all, later
send/shutdown/close on it go through the ring until the fd is idle. Do not
intercept libc close.

A per-fd FIFO is the right shape. A global FIFO would skip-scan busy fds on
every copy, and a long drain on one fd would stall unrelated fds. The slot
is allocated on the first send-all or the first conflict, and freed when the
fd is not busy, the FIFO is empty, and the abortive mark is clear. Identity
of the active drain is `fd_table[fd].active`, not a second hash of
completions.

### Abortive mark

The user rule is in `README.md` (`abortive=True`, a failed nowait
`send_all`, `Ring.abort_queue`). The mark lives on the fd slot because the
failed drain is already gone when the queued close runs. It stays until a
close of that fd has its SQE taken. The close does not store the mark.
`SO_LINGER` `{1, 0}` stays set. An idle abortive fd does not park: a
conflicting send, sendmsg, shutdown, or send-all is filled at once with the
SQE fd set to `-1`.

---

## Next leg

A continuing send-all is the **same** Completion, the `user_data` pointer
the kernel already has. Do not enqueue a second handle, and do not put the
next leg on the FIFO. Per-fd state is:

```text
active: Completion*     # the send-all in progress
queue:  Completion*[]   # conflicting ops, FIFO
```

On a partial send CQE (`res > 0`, bytes remain):

1. Advance the retained view offset on `active`.
2. Under `ring_mu`, if abandon is set, arm nothing. The drain completes
   `-ECANCELED`.
3. Otherwise take a slot and prep the next `IORING_OP_SEND` on that same
   pointer, with `POLL_FIRST` on later legs when the probe says the bit
   exists. The leg is ordinary unpublished tail.

A full queue enters from that fill. A failure, including a link-timeout
allocation failure, fails the drain (`-ENOMEM` for `MemoryError`, otherwise
`-EIO`) and does not leave the operation queued. There is no parked next
leg. `prepare_cancel` sets abandon before the cancel is queued, under the
same lock the leg reads, so the cancel either sees the new leg or the
completion does not create one.

A `send_all` still on the FIFO, with no leg submitted, is filled as a NOP
when the copy reaches it. That CQE is what `wait()` delivers, and abandon
finishes it `-ECANCELED`. The cancel follows the NOP.

Cancel stays in FIFO order. Do not scan the FIFO to complete a target
locally. `prepare(send)` then `prepare(cancel(send))` already lets some
bytes go out; the FIFO is that rule one stage earlier. The fd comes off the
target completion. Waitable cancel completes the cancel waitable. The
target completes from its own CQE.

---

## Copying send

Do not use `IORING_OP_SEND_ZC` for these legs, even when
`probe()["IORING_OP_SEND_ZC"]` is true. `send_zc` is two CQEs per leg
(op + `IORING_CQE_F_NOTIF`) plus a buffer lifetime until NOTIF. Oneshot
`send_zc` / `sendmsg_zc` stay as they are. Stream send-all stays a copying
send.

---

## Still open

Zero-copy legs, if we add them, stay `COMPLETION_KIND_SEND_ALL`. Choose zc
or copy at the first-leg fill. Do not add a second completion kind. It is
not a flag on the current op: it changes the CQE machine.

- **Two CQEs per partial.** One copying send CQE either re-arms or
  terminals. Zc posts an op CQE and a later `IORING_CQE_F_NOTIF`. The
  in-flight ref has to last until every leg’s NOTIF, including after a
  racing cancel.
- **`user_data` is busy until NOTIF.** Both CQEs of one zc SQE use the same
  `user_data`. That pointer must not go on a new SQE until the previous
  NOTIF has been reaped, or the two legs alias and `ASYNC_CANCEL` of the
  handle is ambiguous. Overlapping the next leg needs a per-SQE token. Both
  CQEs of that SQE share it, and cancel targets the token.
- **The kernel pins the range until NOTIF.** Re-arming the remainder of the
  same `Py_buffer` before NOTIF overlaps pins. Waiting for NOTIF before the
  next leg doubles the enter and CQE cost per partial. Either policy is
  extra state on the fd slot.
- **Cancel and close.** Abandon plus `ASYNC_CANCEL` still leaves a NOTIF to
  reap before the fd is idle. A conflict-FIFO close has to wait for that
  NOTIF, or it races the pin. An abandoned drain must not fill another zc
  SQE.
- **Fallback is common.** `IORING_NOTIF_USAGE_ZC_COPIED` means the kernel
  copied anyway, which is typical on `AF_UNIX`. A mixed policy (zc, then
  copy if the remainder is small or the last NOTIF said copied) is more
  state. Zc is also 6.0+ and still `-EOPNOTSUPP` on some fds, so a drain
  would have to fall back mid-flight.

`IORING_SETUP_SINGLE_ISSUER` for a host whose workers must enter is tracked
in `ROADMAP.md`. A worker may fill a free slot. The following publish is the
kernel’s `EEXIST`.

---

## Out of scope

- Vector / `sendmsg` scatter-gather send-all (`ROADMAP.md` item 10).
- Recv-side bundling.
- An SQ-full FIFO for every `prepare()`. Queue Pressure Notes in
  `ROADMAP.md` reject that. This FIFO is fd-busy serialisation.
- A ring-wide userspace list in front of the kernel SQ.
- Conflict entries stored as copied `io_uring_sqe` structs.
