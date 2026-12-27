/* uring_api_capi.h - public C API declarations for the _uring_api extension.
 *
 * Client extensions should import this API via PyCapsule_Import() using the
 * capsule name below, then call function pointers from the returned table.
 */

#ifndef URING_API_CAPI_H
#define URING_API_CAPI_H

#include <Python.h>

#include <stdint.h>

#include "uring_api_completion_kinds.h"

/*
 * Pre-release: ABI version stays 1 while the package is unreleased (see
 * packages/uring_api/AGENTS.md). Vtable signatures may still change — rebuild
 * every C client after pulling. Current shape:
 *   - C clients construct, then ring_prepare(). Python Ring.prepare_* is
 *     construct+prepare sugar.
 *   - ring_construct_recv_multishot / accept_multishot do not take
 *     base_sequence; set completion.sequence after construct
 *   - ring_construct_recv / recvmsg take flags (POLL_FIRST and friends)
 *   - completion_arm_link_timeout stores a link timeout before ring_prepare.
 *     prepare links it for every kind. send_all reapplies the same relative
 *     timeout on each leg; it is not a deadline for the whole drain.
 *     UringApiTimespec is tv_sec plus tv_nsec; {0, 0} is already expired
 *   - Python prepare and construct methods: cargo then user_data last.
 *     Python multishot construct/prepare also take optional base_sequence
 *     after user_data.
 *   - A C completion callback receives one Completion per call.
 *   - completion_take_user_data returns and clears user_data.
 *     completion_set_user_data(None) clears it without returning the payload.
 *   - completion_callback / completion_set_callback are the per-SQ Python
 *     callable. completion_c_callback / completion_set_c_callback are the
 *     native function in that same slot. Setting one kind replaces the
 *     other. NULL or None clears either kind. Set the slot after construct
 *     and before ring_prepare: a service thread can reap as soon as the
 *     SQE is visible. Delivery calls the native function when it is set,
 *     otherwise the Python callable, otherwise the ring callback.
 *     user_data stays the token. A callable user_data is not invoked.
 *     Completion.callback reads as None while a native function is installed.
 *   - ring_make_room is gone. A full SQ always enters. Removing that slot
 *     shifts every later pointer. ABI stays 1; rebuild in-repo clients.
 * Clients must check abi_version, struct_size, and null-check pointers they use.
 */
#define URING_API_CAPI_ABI_VERSION 1u
#define URING_API_CAPI_CAPSULE_NAME "_uring_api._C_API"

/*
 * OR into ring_construct_accept / ring_construct_accept_multishot flags.
 * Not an accept4(2) flag: the bit is removed before the SQE is filled.
 * On a successful accept the extension calls setsockopt(IPPROTO_TCP,
 * TCP_NODELAY) before the fd is delivered, including a multishot MORE
 * leg. A setsockopt failure is ignored and the fd is still delivered
 * (AF_UNIX rejects the option). Python name: ACCEPT_TCP_NODELAY.
 */
#define URING_API_ACCEPT_TCP_NODELAY (1u << 31)

/* Relative monotonic link timeout. Same two fields as a kernel timespec,
 * kept here so this header does not include liburing. tv_nsec is
 * nanoseconds in [0, 999999999]. {0, 0} is already expired, not "no
 * timeout" — omit the timer by not calling completion_arm_link_timeout. */
typedef struct UringApiTimespec {
    int64_t tv_sec;
    int64_t tv_nsec;
} UringApiTimespec;

/* Feature flags published in UringApi_CAPI.feature_flags. */
#define URING_API_CAPI_FEATURE_CORE (1ull << 0)

/*
 * Completion delivery callback invoked from serve_completions() worker threads
 * and from wait() when a callback is set. Invoked once per user-visible CQE
 * (not a list). Internal CQEs (zero-copy NOTIF, break_wait wake) are not
 * delivered. user_data is the pointer supplied to ring_set_c_callback().
 * Return 0 on success; set a Python exception and return -1 so the current
 * serving worker exits with that error (unless exception_handler recovers).
 *
 * Set ring_set_callback() and ring_set_c_callback() before wait() or
 * serve_completions(). Changing either while those calls are active is
 * undefined. The running call keeps the callback it read at entry.
 * ring_set_exception_handler() may be called at any time; delivery threads
 * read the current handler under ring_mu when reporting
 * callback failures.
 */
typedef int (*UringApi_CCompletionCallback)(PyObject *ring, PyObject *completion, void *user_data);

/*
 * Per-SQ native callback. One function for this completion, not the
 * ring-wide UringApi_CCompletionCallback. There is no user_data argument:
 * the token is completion.user_data. The ring is passed because the
 * completion does not point back at it. Return 0, or set a Python
 * exception and return -1.
 */
typedef int (*UringApi_SqCallback)(PyObject *ring, PyObject *completion);

/* Cumulative Ring.stats() / ring_stats() counters. Monotonic; no reset.
 * cqe is written by the unique waiter and may be one completion ahead of
 * the submission-side fields. */
typedef struct UringApiRingStats {
    uint64_t sqe;
    uint64_t cqe;
    uint64_t sq_full;
    uint64_t next_leg;
    /* Owning thread: submit(), and a blocking wait() sleep that publishes. */
    uint64_t submit_main_events;
    uint64_t submit_main_sqes;
    /* Non-owner publish when that sleep lands on the floor: a
     * serve_completions thread, a non-owner wait(), and a non-owner
     * break_wait NOP. A send-all continuation filled while handling
     * the completion is part of that enter. */
    uint64_t submit_worker_events;
    uint64_t submit_worker_sqes;
    /* a fill flushed because the SQ had no free slot. One bucket for every thread. */
    uint64_t submit_sq_full_events;
    uint64_t submit_sq_full_sqes;
    /* Every Ring.wait() that reached the reap, including an empty return.
     * Not poll() and not serve_completions. */
    uint64_t wait_calls;
    /* One event per reap that returned a CQE, plus how many CQEs that
     * drain consumed. The waiter may be wait() or serve_completions.
     * Empty waits are not events. poll() is neither. */
    uint64_t reap_events;
    uint64_t reap_cqes;
    /* Kernel cq.koverflow at the query. 0 after close (the mapping is gone). */
    uint64_t cq_overflow;
} UringApiRingStats;

typedef struct UringApi_CAPI {
    uint32_t abi_version;
    uint32_t struct_size;
    uint64_t feature_flags;
    uint32_t compiled_liburing_major;
    uint32_t compiled_liburing_minor;

    /* Return a new dict matching _uring_api.probe(entries, flags), including capabilities. */
    PyObject *(*probe)(unsigned int entries, unsigned int flags);

    /* Ring lifecycle. Return new references where PyObject * is returned. */
    PyObject *(*ring_new)(unsigned int entries, unsigned int flags);
    int (*ring_check)(PyObject *ring);
    int (*ring_close)(PyObject *ring);

    /* Ring metadata. */
    int (*ring_fd)(PyObject *ring);
    unsigned int (*ring_features)(PyObject *ring);
    unsigned int (*ring_sq_entries)(PyObject *ring);
    unsigned int (*ring_cq_entries)(PyObject *ring);
    int (*ring_closed)(PyObject *ring);
    /* 1 while wait(), poll(), or serve_completions() is inside. */
    int (*ring_running)(PyObject *ring);

    /*
     * Construct Completions without reserving an SQE. Returns a new Completion,
     * or NULL with an exception. Arm reverse links, then ring_prepare() to fill
     * SQEs. Dropping an unprepared handle just releases cargo.
     * Provided-buffer construct takes a Python BufGroup*; create groups from
     * Python until BufGroup lifecycle is on the capsule (see ROADMAP.md).
     */
    PyObject *(*ring_construct_recv)(PyObject *ring, int fd, PyObject *buf, unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_recv_buf)(PyObject *ring, int fd, PyObject *buf_group, unsigned int flags,
                                         PyObject *user_data);
    PyObject *(*ring_construct_recv_multishot)(PyObject *ring, int fd, PyObject *buf_group, unsigned int flags,
                                               PyObject *user_data);
    PyObject *(*ring_construct_send)(PyObject *ring, int fd, PyObject *data, unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_send_zc)(PyObject *ring, int fd, PyObject *data, unsigned int flags,
                                        unsigned int zc_flags, PyObject *user_data);
    PyObject *(*ring_construct_recvmsg)(PyObject *ring, int fd, PyObject *buf, unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_sendto)(PyObject *ring, int fd, PyObject *data, PyObject *address, unsigned int flags,
                                       PyObject *user_data);
    PyObject *(*ring_construct_sendmsg)(PyObject *ring, int fd, PyObject *data, PyObject *address, unsigned int flags,
                                        PyObject *user_data);
    PyObject *(*ring_construct_sendmsg_zc)(PyObject *ring, int fd, PyObject *data, PyObject *address,
                                           unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_accept)(PyObject *ring, int fd, unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_accept_multishot)(PyObject *ring, int fd, unsigned int flags, PyObject *user_data);
    PyObject *(*ring_construct_connect)(PyObject *ring, int fd, PyObject *address, PyObject *user_data);
    PyObject *(*ring_construct_poll)(PyObject *ring, int fd, unsigned int mask, PyObject *user_data);
    PyObject *(*ring_construct_poll_multishot)(PyObject *ring, int fd, unsigned int mask, PyObject *user_data);
    PyObject *(*ring_construct_poll_remove)(PyObject *ring, PyObject *target_completion, PyObject *user_data);
    PyObject *(*ring_construct_cancel)(PyObject *ring, PyObject *target_completion, PyObject *user_data);
    PyObject *(*ring_construct_shutdown)(PyObject *ring, int fd, int how, PyObject *user_data);
    /* Records the close. Python abortive=True is a convenience for
     * setsockopt(SO_LINGER, {1, 0}) when the close is accepted onto the
     * FIFO or an SQE. This slot does not set the option or mark the fd.
     * The caller can setsockopt and use a normal close. A nowait
     * send-all failure and ring_abort_queue set the same option and do
     * mark the fd. */
    PyObject *(*ring_construct_close)(PyObject *ring, int fd, PyObject *user_data);
    PyObject *(*ring_construct_read)(PyObject *ring, int fd, PyObject *buf, unsigned long long offset,
                                     PyObject *user_data);
    PyObject *(*ring_construct_write)(PyObject *ring, int fd, PyObject *data, unsigned long long offset,
                                      PyObject *user_data);
    PyObject *(*ring_construct_openat)(PyObject *ring, int dfd, PyObject *path, int flags, unsigned int mode,
                                       PyObject *user_data);
    PyObject *(*ring_construct_statx)(PyObject *ring, int dfd, PyObject *path, int flags, unsigned int mask,
                                      PyObject *buf, PyObject *user_data);
    PyObject *(*ring_construct_statx_fdsize)(PyObject *ring, int fd, PyObject *user_data);
    int (*statx_st_size)(PyObject *buf, unsigned long long *value);
    PyObject *(*ring_construct_socket)(PyObject *ring, int domain, int type, int protocol, unsigned int flags,
                                       PyObject *user_data);
    /*
     * Accept constructed Completions: fill SQEs, or park on a per-fd conflict FIFO
     * when that fd is send-all-busy (send/close/shutdown/further send-all).
     * A full SQ enters to take the slots. A ring that cannot hold them
     * raises RuntimeError before any enter. A free slot is still filled.
     * An enter the kernel rejects is OSError. A stuck poller is RuntimeError.
     * completions is a Completion or a sequence. On success stores the number
     * accepted in *prepared (SQE fills and conflict parks) and returns 0. On error
     * returns -1; the prefix may already be accepted (and may have been flushed).
     * skip_success: keep the Completion* and deliver only on error.
     * skip_all (implies skip_success): tagged SQE except send_all, which
     * always keeps the Completion* until the drain terminals.
     */
    int (*ring_prepare)(PyObject *ring, PyObject *completions, int *prepared);
    /* 1 after an SQE is filled. A conflict-FIFO park stays 0 until drain copies it. */
    int (*completion_prepared)(PyObject *completion, int *value);
    int (*completion_skip_success)(PyObject *completion, int *value);
    int (*completion_set_skip_success)(PyObject *completion, int value);

    int (*ring_break_wait)(PyObject *ring);
    /*
     * Host wait. Returns None. Invokes the per-SQ callback when that slot
     * is set, otherwise the C or Python ring callback, for each
     * user-visible CQE. A completion with neither raises RuntimeError at
     * delivery. timeout < 0 has no deadline.
     * timeout > 0 is the longest the call may block waiting, in seconds.
     * Callback delivery is outside that bound, so the call can run
     * longer. It may also return sooner. timeout == 0 does not block:
     * it peeks while the CQ has entries and returns when a peek finds
     * none. A peek that returns EINTR checks signals and peeks again.
     * That retry does not block. SIGINT on the main thread raises
     * KeyboardInterrupt. A blocking call publishes when its sleep lands on the
     * publish floor. A peek publishes the unpublished tail on entry.
     * break_wait and the timeout
     * both return
     * None. Returns NULL with an exception set on error.
     */
    PyObject *(*ring_wait)(PyObject *ring, double timeout);

    /* Completion service control. C callback is preferred over Python callback when both are set. */
    int (*ring_set_callback)(PyObject *ring, PyObject *callback);
    int (*ring_set_exception_handler)(PyObject *ring, PyObject *handler);
    int (*ring_set_c_callback)(PyObject *ring, UringApi_CCompletionCallback callback, void *user_data);
    int (*ring_serve_completions)(PyObject *ring);
    int (*ring_stop_serving)(PyObject *ring);
    int (*ring_reset_serving)(PyObject *ring);

    /* Completion helpers. Return borrowed scalars via output pointers and new references for PyObject *. */
    int (*completion_check)(PyObject *completion);
    PyObject *(*completion_user_data)(PyObject *completion);
    int (*completion_res)(PyObject *completion, int *value);
    int (*completion_flags)(PyObject *completion, unsigned int *value);
    int (*completion_sequence)(PyObject *completion, unsigned long long *value);
    PyObject *(*completion_result)(PyObject *completion);
    int (*completion_kind)(PyObject *completion, int *value);
    int (*completion_set_user_data)(PyObject *completion, PyObject *value);

    /* Same callable as Ring.nowait_error_handler. */
    int (*ring_set_nowait_error_handler)(PyObject *ring, PyObject *handler);

    /*
     * Flush prepared SQEs to the kernel. Same as Ring.submit(). On success
     * stores the number submitted in *submitted (may be 0) and returns 0.
     */
    int (*ring_submit)(PyObject *ring, int *submitted);

    /* Waitable Completions still in flight, plus one per link-timeout CQE
     * not yet consumed (same as Ring.pending_count()). Includes waitable
     * conflict-FIFO parks and nowait send_all until terminal.
     * Ordinary nowait is excluded unless it has a link timeout. */
    int (*ring_pending_count)(PyObject *ring, unsigned int *value);

    /* Seed completion.sequence (first multishot leg). Same as Completion.sequence = n. */
    int (*completion_set_sequence)(PyObject *completion, unsigned long long value);
    /* Synthetic drain: kernel sees IORING_OP_SEND legs. Later prepare of
     * send/close/shutdown/send_all on the same fd parks on the conflict FIFO. */
    PyObject *(*ring_construct_send_all)(PyObject *ring, int fd, PyObject *data, unsigned int flags,
                                         PyObject *user_data);
    /* Return and deferred-clear user_data (same as Completion.take_user_data()). */
    PyObject *(*completion_take_user_data)(PyObject *completion);
    /* skip_all implies skip_success. prepare_*_nowait sets this. */
    int (*completion_skip_all)(PyObject *completion, int *value);
    int (*completion_set_skip_all)(PyObject *completion, int value);
    /*
     * wait() that leaves when a copy is queued, without running a
     * callback. Same timeouts as ring_wait. The copy stays queued and
     * the exit wakes a worker. A later ring_wait delivers it. Publishes
     * the unpublished tail on entry. Stores 1 when a copy was left
     * queued, and 0 otherwise. Uses the same reap loop as ring_wait, so
     * the two cannot run together. It can run beside serve_completions.
     * A peek that publishes a non-empty tail enters. An empty plain-ring
     * tail does not enter, and that peek does not fail a setup flag. An
     * enter the kernel rejects is an OSError.
     */
    int (*ring_poll)(PyObject *ring, double timeout, int *ready);
    /* Same counters as Ring.stats(). Monotonic; no reset. cqe may be one
     * completion ahead of the submission-side fields. */
    int (*ring_stats)(PyObject *ring, UringApiRingStats *out);
    /* Before ring_prepare, any completion. Copies *timeout onto it.
     * prepare links a timeout SQE. Returns 0, or -1 with an exception. */
    int (*completion_arm_link_timeout)(PyObject *completion, const UringApiTimespec *timeout);
    /* Mark the pipeline this completion belongs to and set SO_LINGER
     * {1, 0}. Then cancel the in-progress send_all. Stores 1 in
     * *cancelled when that cancel was posted, 0 when the completion was
     * found but no send_all is in progress, or on a miss. A found slot
     * stays abortive. Returns 0, or -1 with an exception. The ring does
     * not submit a close. */
    int (*ring_abort_queue)(PyObject *ring, PyObject *completion, int *cancelled);
    /* New reference to the Python callable, or None when the slot is empty
     * or holds a native function. */
    PyObject *(*completion_callback)(PyObject *completion);
    /* NULL or None clears either kind. A non-callable sets TypeError and
     * returns -1. Replaces a native function. Set before ring_prepare. */
    int (*completion_set_callback)(PyObject *completion, PyObject *value);
    /* The native function, or NULL when the slot is empty or holds a
     * Python callable. NULL with an exception means completion was not a
     * Completion. */
    UringApi_SqCallback (*completion_c_callback)(PyObject *completion);
    /* NULL clears either kind. Replaces a Python callable. Set before
     * ring_prepare. Returns 0, or -1 with an exception. */
    int (*completion_set_c_callback)(PyObject *completion, UringApi_SqCallback callback);
} UringApi_CAPI;

/* Import helper for clients. Returns NULL and sets exception on failure. */
static inline const UringApi_CAPI *UringApi_Import(void) {
    return (const UringApi_CAPI *)PyCapsule_Import(URING_API_CAPI_CAPSULE_NAME, 0);
}

#endif
