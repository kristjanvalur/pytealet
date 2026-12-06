#ifndef URING_API_CORE_H
#define URING_API_CORE_H

/* private implementation header; not part of the public C API. */

#include "uring_api_common.h"

#include "uring_api_capi.h"

/*
 * SQE/CQE user_data tagging (io_uring user_data is always u64).
 *
 * PyObject* / Completion* values are at least 4-byte aligned, so bits 1:0 are 0.
 * Bit 0 set ⇒ special (not a Completion*). Bit 1 selects the special class:
 *
 *   bits 1:0 == 00  → Completion* (waitable path)
 *   bits 1:0 == 01  → wake NOP (break_wait / neutralize / stop_serving)
 *   bits 1:0 == 10  → link-timeout CQE. bits 63:2 are a timespec* this SQE owns.
 *                     freed when the CQE is consumed. not a Completion, not delivered.
 *   bits 1:0 == 11  → nowait (no Completion; optional CQE_SKIP_SUCCESS)
 *
 * Nowait payload (bits 63:2):
 *   bits 7:2   kind  — COMPLETION_KIND_* (fits in 6 bits today)
 *   bits 39:8  fd    — advisory uint32 (masked; may roll over; no-fd = all ones)
 *   bits 63:40 reserved (0)
 */
#define URING_API_UD_TAG_MASK 0x3ull
#define URING_API_UD_TAG_COMPLETION 0x0ull
#define URING_API_UD_TAG_WAKE 0x1ull
#define URING_API_UD_TAG_LINK_TIMEOUT 0x2ull
#define URING_API_UD_TAG_NOWAIT 0x3ull

#define URING_API_WAKE_USER_DATA URING_API_UD_TAG_WAKE

#define URING_API_NOWAIT_KIND_SHIFT 2
#define URING_API_NOWAIT_KIND_MASK 0x3full
#define URING_API_NOWAIT_FD_SHIFT 8
#define URING_API_NOWAIT_FD_BITS 32
#define URING_API_NOWAIT_FD_MASK 0xffffffffull
/* advisory: no associated fd (cancel / poll_remove acks) */
#define URING_API_NOWAIT_FD_NONE ((unsigned int)0xffffffffu)

/* any non-zero low tag is not a Completion* */
static inline int uring_api_ud_is_special(unsigned long long user_data) {
    return (user_data & URING_API_UD_TAG_MASK) != URING_API_UD_TAG_COMPLETION;
}

/* timer CQE. bits 63:2 are the timespec* the SQE owns. */
static inline int uring_api_ud_is_link_timeout(unsigned long long user_data) {
    return (user_data & URING_API_UD_TAG_MASK) == URING_API_UD_TAG_LINK_TIMEOUT;
}

static inline unsigned long long uring_api_link_timeout_user_data(const void *ts) {
    uintptr_t ptr = (uintptr_t)ts;

    assert((ptr & (uintptr_t)URING_API_UD_TAG_MASK) == 0);
    return (unsigned long long)ptr | URING_API_UD_TAG_LINK_TIMEOUT;
}

static inline struct __kernel_timespec *uring_api_ud_link_timeout_timespec(unsigned long long user_data) {
    return (struct __kernel_timespec *)(uintptr_t)(user_data & ~URING_API_UD_TAG_MASK);
}

static inline int uring_api_ud_is_wake(unsigned long long user_data) {
    return (user_data & URING_API_UD_TAG_MASK) == URING_API_UD_TAG_WAKE;
}

static inline int uring_api_ud_is_nowait(unsigned long long user_data) {
    return (user_data & URING_API_UD_TAG_MASK) == URING_API_UD_TAG_NOWAIT;
}

/* kind is COMPLETION_KIND_*; fd is advisory (masked to NOWAIT_FD_BITS). */
static inline unsigned long long uring_api_make_nowait_user_data(unsigned int kind, int fd) {
    unsigned long long k = (unsigned long long)(kind & (unsigned int)URING_API_NOWAIT_KIND_MASK);
    unsigned long long f;

    if (fd < 0) {
        f = URING_API_NOWAIT_FD_NONE;
    } else {
        /* advisory: high bits may be lost if fd is huge */
        f = ((unsigned long long)(unsigned int)fd) & URING_API_NOWAIT_FD_MASK;
    }
    return URING_API_UD_TAG_NOWAIT | (k << URING_API_NOWAIT_KIND_SHIFT) | (f << URING_API_NOWAIT_FD_SHIFT);
}

static inline unsigned int uring_api_nowait_kind(unsigned long long user_data) {
    return (unsigned int)((user_data >> URING_API_NOWAIT_KIND_SHIFT) & URING_API_NOWAIT_KIND_MASK);
}

/* returns 1 and sets *fd_out when an fd was stored; 0 when FD_NONE / absent */
static inline int uring_api_nowait_fd(unsigned long long user_data, int *fd_out) {
    unsigned int raw = (unsigned int)((user_data >> URING_API_NOWAIT_FD_SHIFT) & URING_API_NOWAIT_FD_MASK);

    if (raw == URING_API_NOWAIT_FD_NONE) {
        return 0;
    }
    *fd_out = (int)raw;
    return 1;
}

int ring_type_check(PyObject *ring);
int normalize_ret_errno(int ret);
PyObject *liburing_version_string(void);
PyObject *liburing_version_info(void);
int module_add_uint64_constant(PyObject *module, const char *name, unsigned long long value);
int module_add_setup_flag_constants(PyObject *module);
int module_add_cqe_flag_constants(PyObject *module);
int module_add_recvsend_flag_constants(PyObject *module);
int module_add_completion_kind_constants(PyObject *module);
int module_add_statx_constants(PyObject *module);
void sqe_set_completion(UringApiRing *self, struct io_uring_sqe *sqe, PyObject *completion);
/* One SQE this thread prepared that the publish rule cares about.
 * waitable is a Completion* fill, a cancel that sets sq_waitable, or a
 * parked close, shutdown, or poll_remove. A plain ring ignores a direct
 * nowait. SQPOLL counts it too: publishing that tail is cheap. Not a
 * link-timeout SQE, not a wake NOP, and not a slot that was rolled back.
 * Monotonic for the life of the thread. Shared by every ring the thread
 * touches. */
void ring_note_publish_sqe(UringApiRing *self, int waitable);
/* One housekeeping SQE this thread filled: a send-all next leg, or a
 * copy off a per-fd FIFO (the leg notes itself). A direct
 * prepare() does not move this count. The lone wait() post-burst
 * flush reads it and publishes the whole unpublished tail, so an
 * application SQE already queued can ride along. A service thread
 * does not: that SQE waits for the idle, threshold, or interval
 * publish. Monotonic for the life of the thread. Shared by every
 * ring the thread touches. */
void ring_note_housekeeping_sqe(void);
uint64_t ring_thread_housekeeping_sqes(void);
uint64_t ring_thread_publish_sqes(void);
UringApiCompletion *cqe_get_completion(UringApiRing *self, struct io_uring_cqe *cqe);
unsigned int ring_sq_entries(UringApiRing *self);
unsigned int ring_cq_entries(UringApiRing *self);

int parse_entries_flags(URING_API_PARSE_ARGS, unsigned int default_entries, unsigned int *entries, unsigned int *flags);
int parse_numeric_sockaddr(int fd, PyObject *address, struct sockaddr_storage *storage, socklen_t *addrlen);
void ring_pending_inc(UringApiRing *self);
void ring_pending_dec(UringApiRing *self);
unsigned int ring_pending_count(UringApiRing *self);
int ring_check_open(UringApiRing *self);
/* Fill submission_policy from auto_submit, make_room, and SQPOLL.
 * Called from init. The same flags apply on every thread. auto_submit
 * and make_room are independent. SINGLE_ISSUER and DEFER_TASKRUN are
 * not stored: io_uring_enter reports a forbidden enter as OSError. */
void ring_submission_policy_apply(UringApiRing *self, int auto_submit, int make_room);
/* 1 when that automatic enter is enabled. Same answer on every thread.
 * Quiet: never sets an exception. Explicit submit() does not use these.
 * on_sq_full follows make_room. before_reap follows auto_submit and is
 * the lone wait() flush. Service threads do not read it: they publish
 * when cqe_unblocked would hit zero. A next leg or
 * a parked copy on the lone wait() path is always published; that
 * enter is not one of these flags. On the service path both follow
 * make_room. */
int ring_policy_on_sq_full(UringApiRing *self);
int ring_policy_before_reap(UringApiRing *self);
/* Flush pending SQEs. Allows zero submitted. Returns 0 or -1 with exception.
 * When submitted_out is non-NULL, adds the batch. A normal ring adds
 * io_uring_submit's return (unsubmitted SQEs). SQPOLL always calls
 * io_uring_submit and adds how far sqe_tail was ahead of liburing's
 * userspace head. A call that copies nothing adds nothing. */
int ring_flush_pending(UringApiRing *self, int *submitted_out);
/* SQEs liburing will copy on the next submit (sqe_tail - sqe_head).
 * Does not read ktail or khead. Caller holds the ring CS. */
unsigned ring_sq_to_publish(UringApiRing *self);
/* SQPOLL: wait until the kernel thread has consumed the tail liburing
 * already published. does not call io_uring_submit, so an unpublished
 * tail is left for queue_exit to drop. caller holds the ring CS.
 * non-SQPOLL returns 0. 0 when the published tail is consumed. -1 with
 * an exception if the clock fails or the poller does not catch up. */
int ring_sqpoll_drain_published(UringApiRing *self);
/* Copy Ring.stats() counters. cqe may be a completion ahead of the rest. */
void ring_read_stats(UringApiRing *self, UringApiRingStats *out);
int receive_wait_begin(UringApiRing *self);
void receive_wait_end(UringApiRing *self);
/* Caller holds the ring CS. Publish when this handler filled a housekeeping
 * SQE (ring_note_housekeeping_sqe since internal_at). The lone wait()
 * drain calls this. A service thread does not. Ignores auto_submit and
 * the waiter gates. The publish copies the whole unpublished tail,
 * including an application SQE already queued. A direct prepare does not
 * move the count. 0 if nothing was required, -1 on submit error
 * (including a setup flag the kernel rejects). */
int ring_flush_internal_since(UringApiRing *self, uint64_t internal_at);
/* Caller holds the ring CS. 1 when this housekeeping fill may enter on a
 * full SQ even if make_room is off: a lone wait(), or no service running.
 * 0 while serve_completions is running. The fill then follows make_room,
 * and the service publish submits the SQE. */
int ring_housekeeping_flush_if_full(UringApiRing *self);
bool delivery_is_running_locked(UringApiRing *self);
int delivery_check_not_running(UringApiRing *self);
void delivery_mark_exited(UringApiRing *self);
/* 0 if the ring has at least need submission entries. -1 with RuntimeError
 * when it does not: flushing cannot create a slot the queue lacks. Does not
 * enter or wait. */
int sq_check_need(UringApiRing *self, unsigned int need);
/* Make room for need free SQ slots. Caller holds the ring CS and has already
 * decided to enter. Does not take a slot. 1 if
 * io_uring_sq_space_left >= need. -1 with the too-small-ring RuntimeError,
 * the stuck RuntimeError, a flush OSError, or the SQPOLL wait error.
 * SubmissionQueueFull is not raised here: that means the caller chose not
 * to enter. io_uring_sqring_wait runs only when the SQ is completely
 * full. A partly full queue sleeps until need slots are free. */
int sq_ensure_space(UringApiRing *self, unsigned int need, int *submitted_out);
/* How sq_prepare_room may enter. policy: enter when make_room is on.
 * always: enter even if make_room is off (a send-all next leg or a
 * FIFO copy on the lone wait() path, submit, and the wait flush).
 * A service-thread next leg uses policy. A forbidden enter is OSError
 * from the kernel. */
enum { URING_API_SQ_ENTER_POLICY = 1, URING_API_SQ_ENTER_ALWAYS = 2 };
/* Room for need free SQ slots. Does not take one, so a two-slot op cannot
 * be left holding the first. 1: the slots are free. 0: make_room is off
 * and this call must not enter (no exception). -1: error. A full SQ
 * enters unless that 0 case applies. Caller holds the ring CS. */
int sq_prepare_room(UringApiRing *self, unsigned int need, int enter, int *submitted_out);
/* Room for one slot, then io_uring_get_sqe. flush_if_full selects always;
 * otherwise policy. Does not raise SubmissionQueueFull.
 * 1: *sqe_out set. 0: make_room is off and this call must not enter.
 * -1: error, including OSError from an enter the kernel rejected. */
int get_sqe_try(UringApiRing *self, int flush_if_full, int *submitted_out, struct io_uring_sqe **sqe_out);

#endif
