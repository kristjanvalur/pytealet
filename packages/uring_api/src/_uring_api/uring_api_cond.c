/*
 * One condvar wait: predicate, deadline, and optional signal slices.
 * The caller decides what one sleep means for its own counters.
 */

#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "uring_api_cond.h"

#include <assert.h>

/* pthread_cond_wait does not surface EINTR. The host slices so a
 * signal can be checked. The kernel reap uses the same interval. */
#define URING_API_COND_SIGNAL_SLICE_NS 100000000L

static int deadline_reached(const struct timespec *deadline) {
    struct timespec now;

    assert(deadline != NULL);
    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec > deadline->tv_sec || (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec);
}

/* 1 when the deadline is already due. Otherwise *abstime is now plus
 * one signal slice on CLOCK_MONOTONIC, clamped to deadline. */
static int cond_slice_abstime(struct timespec *abstime, const struct timespec *deadline) {
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    if (deadline != NULL &&
        (now.tv_sec > deadline->tv_sec || (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec))) {
        return 1;
    }
    abstime->tv_sec = now.tv_sec;
    abstime->tv_nsec = now.tv_nsec + URING_API_COND_SIGNAL_SLICE_NS;
    if (abstime->tv_nsec >= 1000000000L) {
        abstime->tv_sec++;
        abstime->tv_nsec -= 1000000000L;
    }
    if (deadline != NULL && (abstime->tv_sec > deadline->tv_sec ||
                             (abstime->tv_sec == deadline->tv_sec && abstime->tv_nsec > deadline->tv_nsec))) {
        *abstime = *deadline;
    }
    return 0;
}

/* Mutex held, GIL not held. Releases the mutex so a waker can take it,
 * checks signals with the GIL, then locks again. -1 when a handler set
 * an exception. */
static int cond_check_signals(pthread_mutex_t *mutex) {
    PyGILState_STATE gstate;
    int sig;

    pthread_mutex_unlock(mutex);
    gstate = PyGILState_Ensure();
    sig = PyErr_CheckSignals();
    PyGILState_Release(gstate);
    pthread_mutex_lock(mutex);
    return sig;
}

int uring_api_cond_wait_for(pthread_cond_t *cond, pthread_mutex_t *mutex, int (*predicate)(void *userdata),
                            void *userdata, const struct timespec *deadline, int check_signals) {
    for (;;) {
        int ready = predicate(userdata);

        assert(ready != -1);
        if (ready != 0) {
            return ready;
        }
        if (deadline != NULL && deadline_reached(deadline)) {
            return 0;
        }
        if (!check_signals) {
            if (deadline == NULL) {
                pthread_cond_wait(cond, mutex);
            } else {
                pthread_cond_timedwait(cond, mutex, deadline);
            }
            continue;
        } else {
            struct timespec slice;

            if (cond_slice_abstime(&slice, deadline)) {
                return 0;
            }
            pthread_cond_timedwait(cond, mutex, &slice);
        }
        if (cond_check_signals(mutex) < 0) {
            return -1;
        }
    }
}
