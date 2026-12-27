#ifndef URING_API_DISPATCH_H
#define URING_API_DISPATCH_H

/* private implementation header; not part of the public C API. */

#include "uring_api_common.h"

enum {
    URING_API_WAIT_BLOCKING = 0,
    URING_API_WAIT_TIMEOUT = 1,
    URING_API_WAIT_PEEK = 2,
};

/* negative seconds block. 0 peeks. a positive value fills *timeout. */
int uring_api_timeout_kind_from_seconds(double seconds, struct __kernel_timespec *timeout);

/*
 * Sets the leave flag and broadcasts. Submits a wake NOP when
 * wait_in_enter is set. wait() and poll() share that mark. A service
 * worker is not NOP'd. A blocking poll() clears the flag on return so
 * it does not stick for a later wait(). The owner skip returns before
 * the latch. stop_serving always posts its own NOP and does not set
 * the latch.
 * Returns 0 or -1 with exception set.
 */
int UringApiRing_break_wait_impl(UringApiRing *self);
PyObject *UringApiRing_break_wait(UringApiRing *self, PyObject *ignored);
PyObject *UringApiRing_wait(UringApiRing *self, URING_API_PARSE_ARGS);
/* wait() entry. Same reap loop with or without service threads.
 * With none, this thread is the sole reaper. timeout is set only for
 * URING_API_WAIT_TIMEOUT. A positive timeout is the longest the call
 * may block waiting. Callback delivery is outside that bound. A zero
 * timeout does not block: it publishes the unpublished tail, peeks
 * while the CQ has entries, and returns when a peek finds none. A peek
 * that returns EINTR checks signals and peeks again. That retry does
 * not block. Returns 0, or -1 on error. break_wait and the timeout
 * both return 0. */
int UringApiRing_wait_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout);
PyObject *UringApiRing_note_driver_waiting(UringApiRing *self, PyObject *arg);
PyObject *UringApiRing_get_driver_waiting(UringApiRing *self, void *closure);
PyObject *UringApiRing_get_driver_blocks(UringApiRing *self, void *closure);
int UringApiRing_stop_delivery(UringApiRing *self);
PyObject *UringApiRing_stop_serving(UringApiRing *self, PyObject *ignored);
PyObject *UringApiRing_reset_serving(UringApiRing *self, PyObject *ignored);
void cqe_fifo_clear(UringApiCqeFifo *fifo);
PyObject *UringApiRing_serve_completions(UringApiRing *self, PyObject *ignored);
int UringApiRing_set_c_callback_impl(UringApiRing *self, UringApiCompletionCallback callback, void *user_data);
/* wait() that leaves when a copy is queued. Does not run a callback.
 * Publishes the unpublished tail on entry. *ready is 1 when a copy was
 * left queued. 0 success, -1 exception. */
int UringApiRing_poll_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout, int *ready);
PyObject *UringApiRing_poll(UringApiRing *self, URING_API_PARSE_ARGS);
/* 1 skip wait()/callback (skip_all: report nowait_error_handler when res < 0;
 * skip_success: skip only when res >= 0), 0 deliver the handle. */
int skip_success_omit_delivery(UringApiRing *self, UringApiCompletion *completion, int res, unsigned int flags);

#endif
