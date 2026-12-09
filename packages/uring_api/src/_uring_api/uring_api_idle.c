/*
 * Host wait counters: nested waiting depth and a sticky blocks latch.
 */

#include "uring_api_common.h"

#include <string.h>

void UringApiIdlePark_init(UringApiIdlePark *park) { memset(park, 0, sizeof(*park)); }

int UringApiIdlePark_waiting_add(UringApiIdlePark *park, int delta) {
    int previous;

    previous = atomic_fetch_add_explicit(&park->waiting_depth, delta, memory_order_acq_rel);
    if (delta < 0 && previous <= 0) {
        atomic_fetch_add_explicit(&park->waiting_depth, 1, memory_order_acq_rel);
        return -1;
    }
    return 0;
}

int UringApiIdlePark_is_waiting(UringApiIdlePark *park) {
    return atomic_load_explicit(&park->waiting_depth, memory_order_acquire) > 0;
}

void UringApiIdlePark_latch_blocks(UringApiIdlePark *park) {
    atomic_store_explicit(&park->blocks, 1, memory_order_release);
}

int UringApiIdlePark_has_blocked(UringApiIdlePark *park) {
    return atomic_load_explicit(&park->blocks, memory_order_acquire) != 0;
}
