#ifndef URING_API_DISPATCH_H
#define URING_API_DISPATCH_H

/* private implementation header; not part of the public C API. */

#include "uring_api_common.h"

enum {
    URING_API_WAIT_BLOCKING = 0,
    URING_API_WAIT_TIMEOUT = 1,
    URING_API_WAIT_PEEK = 2,
};

/*
 * Opens wait_idle immediately. Sets the wait() leave flag and broadcasts.
 * Submits a wake NOP when force_nop is set, or when wait() or poll() is
 * inside io_uring_enter. A service worker is not NOP'd. The owner skip
 * returns before the park.
 * Returns 0 or -1 with exception set.
 */
int UringApiRing_break_wait_impl(UringApiRing *self, int force_nop);
PyObject *UringApiRing_break_wait(UringApiRing *self, PyObject *ignored);
PyObject *UringApiRing_wait_idle(UringApiRing *self, URING_API_PARSE_ARGS);
/* Blocking wait_idle with no service thread. Drops the driving thread
 * out of cqe_unblocked for the park and publishes first when that would
 * leave nobody awake. A zero timeout does not. Returns the idle-park result. */
int UringApiRing_host_park(UringApiRing *self, const double *timeout_ptr);
/* wait_idle entry. While serve_completions is running, join that reap
 * loop (break_wait, the timeout, and 100ms signal slices). Otherwise the
 * idle park. Returns 1 if break_wait signalled, 0 on timeout, -1 on error. */
int UringApiRing_wait_idle_impl(UringApiRing *self, const double *timeout_ptr);
PyObject *UringApiRing_note_driver_waiting(UringApiRing *self, PyObject *arg);
PyObject *UringApiRing_get_driver_waiting(UringApiRing *self, void *closure);
PyObject *UringApiRing_get_driver_blocks(UringApiRing *self, void *closure);
int UringApiRing_stop_delivery(UringApiRing *self);
PyObject *UringApiRing_stop_serving(UringApiRing *self, PyObject *ignored);
PyObject *UringApiRing_reset_serving(UringApiRing *self, PyObject *ignored);
PyObject *UringApiRing_wait_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout);
void cqe_fifo_clear(UringApiCqeFifo *fifo);
PyObject *UringApiRing_serve_completions(UringApiRing *self, PyObject *ignored);
int UringApiRing_set_c_callback_impl(UringApiRing *self, UringApiCompletionCallback callback, void *user_data);
PyObject *UringApiRing_wait(UringApiRing *self, URING_API_PARSE_ARGS);
/* Same park as wait() without harvest (no cqe_seen). 0 success (*ready is 1 if
 * the CQ has an entry, 0 on timeout/empty), -1 exception. */
int UringApiRing_poll_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout, int *ready);
PyObject *UringApiRing_poll(UringApiRing *self, URING_API_PARSE_ARGS);
/* 1 skip wait()/callback (skip_all: report nowait_error_handler when res < 0;
 * skip_success: skip only when res >= 0), 0 deliver the handle. */
int skip_success_omit_delivery(UringApiRing *self, UringApiCompletion *completion, int res, unsigned int flags);

#endif
