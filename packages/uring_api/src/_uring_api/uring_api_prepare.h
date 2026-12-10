#ifndef URING_API_PREPARE_H
#define URING_API_PREPARE_H

/* private: SQE fill and send-all re-arm. Parks are uring_api_park.h; construct is uring_api_construct.h. */

#include "uring_api_common.h"

#ifndef IORING_RECVSEND_POLL_FIRST
#define IORING_RECVSEND_POLL_FIRST (1U << 0)
#endif

/* POLL_FIRST is sqe->ioprio, not MSG_* msg_flags.
 * Bit 0 is also MSG_OOB: that value is poll-first, not OOB. */
static inline unsigned int recvsend_msg_flags(unsigned int flags) {
    return flags & ~(unsigned int)IORING_RECVSEND_POLL_FIRST;
}

static inline void recvsend_apply_ioprio(struct io_uring_sqe *sqe, unsigned int flags) {
    if (flags & IORING_RECVSEND_POLL_FIRST) {
        sqe->ioprio |= IORING_RECVSEND_POLL_FIRST;
    }
}

int nowait_advisory_fd(UringApiCompletion *completion);
/* Prepare constructed completions (get_sqe_try + fill). On error the prefix
 * of *completions* is already prepared (and may have been flushed). */
int UringApiRing_prepare_impl(UringApiRing *self, PyObject *completions, int *prepared_out);
/* Fill one constructed handle (caller holds the ring CS). */
int prepare_one_constructed(UringApiRing *self, UringApiCompletion *completion);
/* 0 filled or parked. 1: a later leg saw abandon and armed nothing.
 * -1 error. A full SQ enters. A parked copy does too, so a shortfall
 * there is an error and the head stays queued. later_leg re-arms an
 * in-flight send_all and is not combined with from_parked. */
int prepare_one_constructed_ex(UringApiRing *self, UringApiCompletion *completion, int from_parked, int later_leg,
                               int *submitted_out);
void take_in_flight_ref(UringApiRing *self, UringApiCompletion *completion);
/* The list owned the ring's one reference. Drop it, and the pending count
 * when this op took one. Not for a move onto an SQE. */
void drop_parked_ring_ref(UringApiRing *self, UringApiCompletion *completion);
/* op SQE is already filled and the timeout slot was reserved. ORs
 * IOSQE_IO_LINK and fills the timeout SQE. That SQE owns a timespec copy
 * freed when its CQE is consumed. 0, or -1 after rolling the op slot back.
 * Caller holds the ring CS. */
int fill_link_timeout(UringApiRing *self, UringApiCompletion *completion, struct io_uring_sqe *op_sqe);
/* 1: two SQ slots are free, or this call made them free. -1: error,
 * including OSError from an enter the kernel rejected. Does not take a
 * slot. A full SQ enters. sqring_wait runs only when the SQ is
 * completely full. */
int reserve_link_timeout_sqes(UringApiRing *self, int *submitted_out);
int completion_counts_pending(const UringApiCompletion *completion);
/* 1 = nowait SQE posted, no Completion. 0 = caller allocates one and prepares
 * it (conflict FIFO). -1 = error. A full SQ enters instead of deferring. */
int try_direct_cancel_nowait(UringApiRing *self, UringApiCompletion *target);
int try_direct_poll_remove_nowait(UringApiRing *self, UringApiCompletion *target);
int try_direct_close_nowait(UringApiRing *self, int fd, int abortive);
int try_direct_shutdown_nowait(UringApiRing *self, int fd, int how);
/* Best-effort SO_LINGER {1, 0}. A non-socket rejects it. Does not drop
 * the GIL: the caller holds the ring critical section. */
void fd_arm_abortive(int fd);
/* abortive=True close. Sets SO_LINGER and clears that flag. Other kinds,
 * and a close without the flag, are a no-op. */
void completion_arm_abortive_close(UringApiCompletion *completion);

#endif
