#ifndef URING_API_IDLE_H
#define URING_API_IDLE_H

/* Host wait counters for the _uring_api extension.
 *
 * waiting_depth counts the host inside wait() and a note_driver_waiting
 * span. blocks latches after a blocking wait() or note_driver_waiting(True).
 * poll() leaves both alone.
 *
 * driver_waiting and driver_blocks read these counters. wait() sleeps on
 * cqe_cv and on io_uring_enter. break_wait wakes those sleeps.
 *
 * Include after atomic_int is available (via uring_api_common.h).
 */

typedef struct UringApiIdlePark {
    /* Nested count. Non-zero while the host is inside wait(), or across
     * the span note_driver_waiting covers. */
    atomic_int waiting_depth;
    /* Sticky. 1 after a blocking wait (timeout other than zero) or
     * note_driver_waiting(True). A poll does not set it. */
    atomic_int blocks;
} UringApiIdlePark;

/* Zero both counters. */
void UringApiIdlePark_init(UringApiIdlePark *park);

/* +1 on enter, -1 on leave. -1 and sets no exception when a leave underflows;
 * the caller raises. */
int UringApiIdlePark_waiting_add(UringApiIdlePark *park, int delta);
/* 1 when waiting_depth is non-zero. */
int UringApiIdlePark_is_waiting(UringApiIdlePark *park);
/* Remember that this host blocks in its loop. Sticky. */
void UringApiIdlePark_latch_blocks(UringApiIdlePark *park);
/* 1 once latch_blocks has run. */
int UringApiIdlePark_has_blocked(UringApiIdlePark *park);

#endif
