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
UringApiCompletion *cqe_get_completion(UringApiRing *self, struct io_uring_cqe *cqe);
unsigned int ring_sq_entries(UringApiRing *self);
unsigned int ring_cq_entries(UringApiRing *self);

int parse_entries_flags(URING_API_PARSE_ARGS, unsigned int default_entries, unsigned int *entries, unsigned int *flags);
int parse_numeric_sockaddr(int fd, PyObject *address, struct sockaddr_storage *storage, socklen_t *addrlen);
void ring_pending_inc(UringApiRing *self);
void ring_pending_dec(UringApiRing *self);
unsigned int ring_pending_count(UringApiRing *self);
int ring_check_open(UringApiRing *self);
/* Record an OSError errno while ring_mu is held. PyErr_SetFromErrno can
 * run cyclic GC, and a collected BufView or BufGroup takes ring_mu again.
 * Raise or clear the recorded errno after dropping the mutex. */
void ring_note_oserror(int errnum);
int ring_raise_oserror(void);
void ring_clear_oserror(void);
int ring_oserror_pending(void);
/* Flush pending SQEs. Allows zero submitted. Returns 0 or -1.
 * An OSError errno is recorded for the caller to raise after ring_mu
 * is dropped. Other failures set the exception under the mutex.
 * When submitted_out is non-NULL, adds the batch. A normal ring adds
 * io_uring_submit's return (unsubmitted SQEs). SQPOLL always calls
 * io_uring_submit and adds how far sqe_tail was ahead of liburing's
 * userspace head. A call that copies nothing adds nothing. */
int ring_flush_pending(UringApiRing *self, int *submitted_out);
/* After an SQE is filled, publish if always_submit is on. An empty tail
 * skips the flush. A submit errno already recorded skips the flush too
 * and stays pending for the caller. A failed automatic publish is
 * cleared: the fill stands, and the next submit, wait, or poll reports
 * that enter. Caller holds ring_mu. Always 0. */
int ring_flush_if_always_submit(UringApiRing *self, int *submitted_out);
/* SQEs liburing will copy on the next submit (sqe_tail - sqe_head).
 * Does not read ktail or khead. Caller holds ring_mu. */
unsigned ring_sq_to_publish(UringApiRing *self);
/* SQPOLL: wait until the kernel thread has consumed the tail liburing
 * already published. does not call io_uring_submit, so an unpublished
 * tail is left for queue_exit to drop. caller holds ring_mu.
 * non-SQPOLL returns 0. 0 when the published tail is consumed. -1 if
 * the clock fails or the poller does not catch up. A clock OSError is
 * recorded for the caller to raise after ring_mu is dropped. */
int ring_sqpoll_drain_published(UringApiRing *self);
/* Copy Ring.stats() counters. cqe may be a completion ahead of the rest. */
void ring_read_stats(UringApiRing *self, UringApiRingStats *out);
void delivery_mark_exited(UringApiRing *self);
/* 0 if the ring has at least need submission entries. -1 with RuntimeError
 * when it does not: flushing cannot create a slot the queue lacks. Does not
 * enter or wait. */
int sq_check_need(UringApiRing *self, unsigned int need);
/* The promised slot was missing. Sets the stuck-poller RuntimeError. */
void ring_set_sqe_slot_stuck_error(void);
/* Room for need free SQ slots. Does not take one, so a two-slot op cannot
 * be left holding the first. 1: the slots are free. -1: the too-small-ring
 * RuntimeError, the stuck RuntimeError, a flush OSError, or the SQPOLL
 * wait error. An OSError errno is recorded for the caller to raise after
 * ring_mu is dropped. A full SQ enters. io_uring_sqring_wait runs only
 * when the SQ is completely full. A partly full queue sleeps until need
 * slots are free. Caller holds ring_mu. */
int sq_prepare_room(UringApiRing *self, unsigned int need, int *submitted_out);
/* Room for one slot, then io_uring_get_sqe. A full SQ enters.
 * 1: *sqe_out set. -1: error, including a recorded OSError from an enter
 * the kernel rejected, and the stuck RuntimeError. */
int get_sqe_try(UringApiRing *self, int *submitted_out, struct io_uring_sqe **sqe_out);

#endif
