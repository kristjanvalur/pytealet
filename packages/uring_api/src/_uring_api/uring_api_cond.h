#ifndef URING_API_COND_H
#define URING_API_COND_H

/* Ring-agnostic condvar wait. The caller holds mutex and does not hold
 * the GIL, on entry and on every return.
 *
 * deadline is an absolute CLOCK_MONOTONIC time. NULL waits forever.
 * The condvar must use that clock.
 * predicate runs with the mutex held and the GIL released. 0 means the
 * condition is not met. Any other value ends the wait and is returned.
 * The predicate must not return -1.
 *
 * 0: the deadline elapsed. -1: a signal handler set an exception.
 * check_signals slices the sleep so PyErr_CheckSignals runs between
 * wakes. The mutex is released around that check. The caller treats
 * the whole call as one sleep. */

#include <pthread.h>
#include <time.h>

int uring_api_cond_wait_for(pthread_cond_t *cond, pthread_mutex_t *mutex, int (*predicate)(void *userdata),
                            void *userdata, const struct timespec *deadline, int check_signals);

#endif
