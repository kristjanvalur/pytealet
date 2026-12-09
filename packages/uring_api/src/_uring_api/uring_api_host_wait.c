/*
 * Host wait counters: nested waiting depth and a sticky blocks latch.
 */

#include "uring_api_common.h"

#include <string.h>

void UringApiHostWait_init(UringApiHostWait *counters) { memset(counters, 0, sizeof(*counters)); }

int UringApiHostWait_waiting_add(UringApiHostWait *counters, int delta) {
    int previous;

    previous = atomic_fetch_add_explicit(&counters->waiting_depth, delta, memory_order_acq_rel);
    if (delta < 0 && previous <= 0) {
        atomic_fetch_add_explicit(&counters->waiting_depth, 1, memory_order_acq_rel);
        return -1;
    }
    return 0;
}

int UringApiHostWait_is_waiting(UringApiHostWait *counters) {
    return atomic_load_explicit(&counters->waiting_depth, memory_order_acquire) > 0;
}

void UringApiHostWait_latch_blocks(UringApiHostWait *counters) {
    atomic_store_explicit(&counters->blocks, 1, memory_order_release);
}

int UringApiHostWait_has_blocked(UringApiHostWait *counters) {
    return atomic_load_explicit(&counters->blocks, memory_order_acquire) != 0;
}
