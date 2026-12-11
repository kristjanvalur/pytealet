#ifndef URING_API_HOST_WAIT_H
#define URING_API_HOST_WAIT_H

/* Host wait counters for the _uring_api extension.
 *
 * waiting_depth counts the host inside wait() and a note_driver_waiting
 * span. blocks latches after a blocking wait() or note_driver_waiting(True).
 * poll() leaves both alone.
 *
 * driver_waiting and driver_blocks read these counters. The publish path
 * does not. break_wait wakes with the leave flag, not through this latch.
 *
 * Include after atomic_int is available (via uring_api_common.h).
 */

typedef struct UringApiHostWait {
    /* Nested count. Non-zero while the host is inside wait(), or across
     * the span note_driver_waiting covers. */
    atomic_int waiting_depth;
    /* Sticky. 1 after a blocking wait (timeout other than zero) or
     * note_driver_waiting(True). A poll does not set it. */
    atomic_int blocks;
} UringApiHostWait;

/* Zero both counters. */
void UringApiHostWait_init(UringApiHostWait *counters);

/* +1 on enter, -1 on leave. -1 and sets no exception when a leave underflows;
 * the caller raises. */
int UringApiHostWait_waiting_add(UringApiHostWait *counters, int delta);
/* 1 when waiting_depth is non-zero. */
int UringApiHostWait_is_waiting(UringApiHostWait *counters);
/* Remember that this host blocks in its loop. Sticky. */
void UringApiHostWait_latch_blocks(UringApiHostWait *counters);
/* 1 once latch_blocks has run. */
int UringApiHostWait_has_blocked(UringApiHostWait *counters);

#endif
