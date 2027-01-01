/*
 * Completion dispatch and delivery service for the _uring_api extension.
 */

#include "uring_api_dispatch.h"
#include "uring_api_bufgroup.h"
#include "uring_api_completion.h"
#include "uring_api_cond.h"
#include "uring_api_core.h"
#include "uring_api_prepare.h"
#include "uring_api_send_all.h"

#include <assert.h>
#include <errno.h>
#include <netinet/tcp.h>
#include <string.h>
#include <time.h>

static bool delivery_should_stop(UringApiRing *self);
static bool delivery_snapshot(UringApiRing *self, UringApiCompletionCallback *c_callback, void **c_callback_user_data,
                              PyObject **py_callback);
static void report_nowait_error(UringApiRing *self, int res, unsigned int flags, unsigned int kind, int has_fd, int fd);

static int delivery_invoke_one(UringApiRing *self, PyObject *completion, UringApiCompletionCallback c_callback,
                               void *c_callback_user_data, PyObject *py_callback);
static int participant_service_loop(UringApiRing *self, int as_wait, int reap_only, int timeout_kind,
                                    struct __kernel_timespec *timeout, UringApiCompletionCallback c_callback,
                                    void *c_callback_user_data, PyObject *py_callback);
static int service_publish(UringApiRing *self);
static int publish_sqpoll_after_callback(UringApiRing *self);
static int deadline_passed(const struct timespec *deadline);
static int wait_leave_set(UringApiRing *self);
static int parse_py_timeout(URING_API_PARSE_ARGS, struct __kernel_timespec *timeout);

/* Host kernel sleeps wake at least this often so PyErr_CheckSignals
 * runs even when io_uring_wait_cqe does not return EINTR. The condvar
 * helper slices on its own copy of this interval. A worker's enter
 * returns EINTR, and every participant checks signals then. */
#define URING_API_HOST_SIGNAL_SLICE_NS 100000000L

/* 1 while this thread is inside wait, poll, or serve_completions.
 * a callback that calls one of those would nest the non-recursive
 * condvar. one load on entry. any of those calls from that callback
 * is refused, on any ring. */
static _Thread_local int reap_tls_active;

static int reap_tls_enter(void) {
    if (reap_tls_active) {
        PyErr_SetString(PyExc_RuntimeError, "cannot re-enter the ring from a callback");
        return -1;
    }
    reap_tls_active = 1;
    return 0;
}

static void reap_tls_leave(void) { reap_tls_active = 0; }

static int break_wait_from_owner_thread(UringApiRing *self) {
    unsigned long long owner = self->owner_thread_id;

    return owner != 0 && owner == (unsigned long long)PyThread_get_thread_ident();
}

static int reap_one_cqe(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout,
                        struct io_uring_cqe **cqe_out) {
    if (timeout_kind == URING_API_WAIT_BLOCKING) {
        return io_uring_wait_cqe(&self->ring, cqe_out);
    }
    if (timeout_kind == URING_API_WAIT_TIMEOUT) {
        return io_uring_wait_cqe_timeout(&self->ring, cqe_out, timeout);
    }
    if (timeout_kind == URING_API_WAIT_PEEK) {
        return io_uring_peek_cqe(&self->ring, cqe_out);
    }
    errno = EINVAL;
    return -EINVAL;
}

int skip_success_omit_delivery(UringApiRing *self, UringApiCompletion *completion, int res, unsigned int flags) {
    int fd;

    if (completion_has_bit(completion, URING_API_C_SKIP_ALL)) {
        if (res < 0) {
            fd = nowait_advisory_fd(completion);
            report_nowait_error(self, res, flags, (unsigned int)completion->kind, fd >= 0, fd);
        }
        return 1;
    }
    if (!completion_has_bit(completion, URING_API_C_SKIP_SUCCESS)) {
        return 0;
    }
    /* skip_success: success stays silent; failure delivers this handle. */
    return res >= 0;
}

static PyObject *build_completion_result(UringApiRing *ring, UringApiCompletion *completion, int res,
                                         unsigned int flags, unsigned long long leg_index);

/* Package one staged CQE. *out is a new delivery ref, or NULL when the CQE was
 * internal (NOTIF) or on error. Always finishes the in-flight/aux bookkeeping
 * so a later callback failure cannot strand refs. */
static int package_ready_completion(UringApiRing *ring, UringApiCompletion *completion, int res, unsigned int flags,
                                    unsigned long long leg_index, PyObject **out) {
    PyObject *result;
    bool drop_in_flight_ref;

    /* build first so MORE shells copy live user_data while aux still counts
     * this CQE; finish then applies a pending user_data clear if aux hits 0. */
    result = build_completion_result(ring, completion, res, flags, leg_index);
    drop_in_flight_ref = completion_finish_in_flight_ref(ring, completion);
    /* result is always a delivery ref owned here, separate from the in-flight ref on completion. */
    if (!result) {
        if (drop_in_flight_ref) {
            ring_pending_dec(ring);
            Py_DECREF(completion);
        }
        *out = NULL;
        return -1;
    }
    if (drop_in_flight_ref) {
        ring_pending_dec(ring);
        Py_DECREF(completion);
    }
    /* zero-copy NOTIF (and similar): complete() returned internal; never delivered.
     * break_wait wake NOPs are discarded in consume_cqe (never packaged). */
    if (result == Py_None) {
        Py_DECREF(result);
        *out = NULL;
        return 0;
    }
    *out = result;
    return 0;
}

enum {
    CQE_TAKE_READY = 1,
    CQE_TAKE_SKIP = 2,
    /* break_wait NOP. Distinct from a nowait ack so a wait can park again
     * after a silent CQE but still return on a wakeup. */
    CQE_TAKE_WAKE = 3,
};

static int nowait_cancel_cqe_is_lost_race(unsigned int kind, int res) {
    return kind == (unsigned int)URING_API_PENDING_CANCEL && (res == -ENOENT || res == -EALREADY);
}

static int cqe_fifo_grow(UringApiCqeFifo *fifo) {
    size_t new_cap = fifo->cap ? fifo->cap * 2 : 4;
    UringApiStagedCQE *items = PyMem_Malloc(new_cap * sizeof(*items));
    size_t i;

    if (!items) {
        return -1;
    }
    for (i = 0; i < fifo->count; i++) {
        items[i] = fifo->items[(fifo->head + i) % fifo->cap];
    }
    PyMem_Free(fifo->items);
    fifo->items = items;
    fifo->head = 0;
    fifo->cap = new_cap;
    return 0;
}

static int cqe_fifo_ensure(UringApiCqeFifo *fifo) {
    if (fifo->count < fifo->cap) {
        return 0;
    }
    return cqe_fifo_grow(fifo);
}

static int cqe_fifo_push(UringApiCqeFifo *fifo, const UringApiStagedCQE *item) {
    if (cqe_fifo_ensure(fifo) < 0) {
        return -1;
    }
    fifo->items[(fifo->head + fifo->count) % fifo->cap] = *item;
    fifo->count++;
    return 0;
}

static int cqe_fifo_pop(UringApiCqeFifo *fifo, UringApiStagedCQE *out) {
    if (fifo->count == 0) {
        return 0;
    }
    *out = fifo->items[fifo->head];
    fifo->head = (fifo->head + 1) % fifo->cap;
    fifo->count--;
    return 1;
}

void cqe_fifo_clear(UringApiCqeFifo *fifo) {
    PyMem_Free(fifo->items);
    fifo->items = NULL;
    fifo->head = 0;
    fifo->count = 0;
    fifo->cap = 0;
}

/* GIL held. cqe_seen. nowait failures invoke the handler here. */
static int consume_cqe(UringApiRing *self, struct io_uring_cqe *cqe, UringApiStagedCQE *out) {
    UringApiCompletion *completion;
    unsigned long long user_data;

    user_data = io_uring_cqe_get_data64(cqe);
    if (uring_api_ud_is_special(user_data)) {
        if (uring_api_ud_is_wake(user_data)) {
            ring_note_cqe(self);
            io_uring_cqe_seen(&self->ring, cqe);
            return CQE_TAKE_WAKE;
        }
        if (uring_api_ud_is_nowait(user_data)) {
            int res = cqe->res;
            unsigned int flags = cqe->flags;
            unsigned int kind = uring_api_nowait_kind(user_data);
            int fd = 0;
            int has_fd = uring_api_nowait_fd(user_data, &fd);

            if (res < 0 && !nowait_cancel_cqe_is_lost_race(kind, res)) {
                report_nowait_error(self, res, flags, kind, has_fd, fd);
            }
            ring_note_cqe(self);
            io_uring_cqe_seen(&self->ring, cqe);
            return CQE_TAKE_SKIP;
        }
        if (uring_api_ud_is_link_timeout(user_data)) {
            /* the SQE owned this copy. not a Completion. the fill counted it. */
            PyMem_Free(uring_api_ud_link_timeout_timespec(user_data));
            ring_pending_dec(self);
            ring_note_cqe(self);
            io_uring_cqe_seen(&self->ring, cqe);
            return CQE_TAKE_SKIP;
        }
        ring_note_cqe(self);
        io_uring_cqe_seen(&self->ring, cqe);
        return CQE_TAKE_SKIP;
    }

    completion = (UringApiCompletion *)(uintptr_t)user_data;
    assert(completion != NULL);
    out->res = cqe->res;
    out->flags = cqe->flags;
    out->completion = completion;
    out->leg_index = 0;
    if (completion_has_bit(completion, URING_API_C_MULTISHOT)) {
        out->leg_index = completion->sequence;
        completion->sequence++;
    }
    completion_prep_in_flight_ref(self, completion, cqe->res, cqe->flags);
    ring_note_cqe(self);
    io_uring_cqe_seen(&self->ring, cqe);
    return CQE_TAKE_READY;
}

/* Best-effort internal NOP. No Completion: tagged wake user_data.
 * Does not set wait_leave. SQ full and submit errors are ignored:
 * a real CQE arrives soon enough. an owner NOP counts with
 * submit()/wait(); a worker NOP does not. */
static void submit_wake_nop(UringApiRing *self) {
    struct io_uring_sqe *sqe;
    int from_owner;
    unsigned char saved_kind = 0;

    /* closed or never initialised: nothing to wake. do not enter, and
     * do not clear an exception already set. */
    if (!self->initialized) {
        return;
    }

    from_owner = break_wait_from_owner_thread(self);
    URING_API_BEGIN_RING_LOCK(self);
    if (ring_check_open(self) < 0) {
        PyErr_Clear();
    } else {
        if (!from_owner) {
            saved_kind = ring_submit_kind_push(self, URING_API_SUBMIT_WORKER);
        }
        /* a full SQ enters to take the slot. a shortfall or a
         * submit error skips the NOP. */
        if (get_sqe_try(self, NULL, &sqe) != 1) {
            ring_clear_oserror();
            PyErr_Clear();
        } else {
            io_uring_prep_nop(sqe);
            io_uring_sqe_set_data64(sqe, URING_API_WAKE_USER_DATA);
            if (ring_flush_pending(self, NULL) < 0) {
                ring_clear_oserror();
                PyErr_Clear();
            }
        }
        if (!from_owner) {
            ring_submit_kind_pop(self, saved_kind);
        }
    }
    URING_API_END_RING_LOCK();
}

/*
 * Wake entry point for break_wait:
 * - one sticky leave for wait() or poll(), plus a broadcast for anyone
 *   blocked on the copy queue. the flag sticks if that call has not
 *   entered the loop yet
 * - best-effort internal NOP when that call is inside io_uring_enter
 *
 * A service worker blocked in the kernel is not NOP'd: the host leaves
 * via the flag and the broadcast. wait() and poll() share the enter
 * mark and the one latch. the call that sees it clears the latch on
 * the way out, including a zero timeout, so it does not stick for a
 * later call. When the SQ is full, NOP failure is ignored: a real CQE
 * will arrive soon enough. The owner skip returns before the latch,
 * unless that thread is already inside wait() or poll().
 * stop_serving does not come through here. it always posts this NOP
 * and does not set this latch.
 *
 * Latch wait_leave, broadcast, and NOP when the host is inside
 * io_uring_enter. Does not apply skip_owner_break_wait: the caller
 * has already decided the latch should stick. */
static void latch_wait_leave(UringApiRing *self) {
    int need_nop;

    pthread_mutex_lock(&self->cqe_mu);
    self->wait_leave = 1;
    need_nop = self->wait_in_enter;
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    if (need_nop) {
        submit_wake_nop(self);
    }
}

/* Remember a user-visible callback, then latch when auto_break is on
 * and the copy queue is empty. A silent copy can be the delivery that
 * empties the queue after that callback. A silent-only burst leaves
 * auto_break_seen clear and does not latch. */
static void auto_break_after_delivery(UringApiRing *self, int delivered) {
    int latch;

    if (!self->auto_break) {
        return;
    }
    pthread_mutex_lock(&self->cqe_mu);
    if (delivered) {
        self->auto_break_seen = 1;
    }
    latch = self->auto_break_seen && self->cqe_queue.count == 0;
    pthread_mutex_unlock(&self->cqe_mu);
    if (latch) {
        latch_wait_leave(self);
    }
}

int UringApiRing_break_wait_impl(UringApiRing *self) {
    int skip_owner;

    if (ring_check_open(self) < 0) {
        return -1;
    }
    skip_owner = self->skip_owner_break_wait;

    /* the owning thread inspects queued work before it parks, so a
     * break_wait from that thread before the call, or while another
     * thread is the waiter, would only force an empty return.
     * skip_owner_break_wait is fixed at init. when it is off, this call
     * must still latch if no waiter is inside yet: a later wait on
     * another thread has to see it. while the owner is already inside
     * wait(), the same call sets the leave flag: that thread is
     * the waiter, and the flag is what ends this call. */
    if (skip_owner && break_wait_from_owner_thread(self) && !self->owner_in_wait) {
        return 0;
    }

    /* NOP when wait_in_enter is set. wait() and poll() share that
     * mark. a service worker is not. the leave flag makes the next
     * wait() return, and the broadcast wakes a participant waiting
     * on a copy. */
    latch_wait_leave(self);
    return 0;
}

PyObject *UringApiRing_break_wait(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    if (UringApiRing_break_wait_impl(self) < 0) {
        return NULL;
    }
    Py_RETURN_NONE;
}

/*
 * Same reap loop as serve_completions. With workers running, compete.
 * With none, this thread is the sole reaper until it returns.
 * timeout: None = forever, float/int seconds (0 = poll). Returns None.
 */
PyObject *UringApiRing_wait(UringApiRing *self, URING_API_PARSE_ARGS) {
    struct __kernel_timespec timeout;
    int timeout_kind;

    timeout_kind = parse_py_timeout(URING_API_PARSE_PASS, &timeout);
    if (timeout_kind < 0) {
        return NULL;
    }
    if (UringApiRing_wait_impl(self, timeout_kind, timeout_kind == URING_API_WAIT_TIMEOUT ? &timeout : NULL) < 0) {
        return NULL;
    }
    Py_RETURN_NONE;
}

/* Host spans its blocking wait. True increments, False decrements.
 * wait() nests its own count around the reap loop. */
PyObject *UringApiRing_note_driver_waiting(UringApiRing *self, PyObject *arg) {
    int delta;

    if (!PyBool_Check(arg)) {
        PyErr_SetString(PyExc_TypeError, "note_driver_waiting() argument must be True or False");
        return NULL;
    }
    delta = (arg == Py_True) ? 1 : -1;
    if (UringApiHostWait_waiting_add(&self->host_wait, delta) < 0) {
        PyErr_SetString(PyExc_ValueError, "note_driver_waiting(False) without a matching True");
        return NULL;
    }
    /* depth first, then the sticky bit, so a worker that observes the
     * bit also observes the sleep flag. False does not clear the bit. */
    if (delta > 0) {
        UringApiHostWait_latch_blocks(&self->host_wait);
    }
    Py_RETURN_NONE;
}

PyObject *UringApiRing_get_driver_waiting(UringApiRing *self, void *Py_UNUSED(closure)) {
    if (UringApiHostWait_is_waiting(&self->host_wait)) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

PyObject *UringApiRing_get_driver_blocks(UringApiRing *self, void *Py_UNUSED(closure)) {
    if (UringApiHostWait_has_blocked(&self->host_wait)) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

int UringApiRing_stop_delivery(UringApiRing *self) {
    URING_API_BEGIN_RING_LOCK(self);
    self->delivery_stop_requested = true;
    URING_API_END_RING_LOCK();

    Py_BEGIN_ALLOW_THREADS;
    pthread_mutex_lock(&self->cqe_mu);
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    Py_END_ALLOW_THREADS;

    submit_wake_nop(self);
    return 0;
}

PyObject *UringApiRing_stop_serving(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    if (UringApiRing_stop_delivery(self) < 0) {
        return NULL;
    }
    Py_RETURN_NONE;
}

/* Clear the sticky stop flag once the workers from that stop have
 * returned. A worker still inside keeps the flag: clearing it under
 * that worker would let a thread that has not entered yet stay. */
PyObject *UringApiRing_reset_serving(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    int active = 0;

    URING_API_BEGIN_RING_LOCK(self);
    if (self->delivery_active_workers > 0) {
        active = 1;
    } else {
        self->delivery_stop_requested = false;
    }
    URING_API_END_RING_LOCK();
    if (active) {
        PyErr_SetString(PyExc_RuntimeError, "completion service is active");
        return NULL;
    }
    Py_RETURN_NONE;
}

/* negative seconds block. 0 peeks. a positive value fills *timeout. */
int uring_api_timeout_kind_from_seconds(double seconds, struct __kernel_timespec *timeout) {
    if (seconds < 0.0) {
        return URING_API_WAIT_BLOCKING;
    }
    if (seconds == 0.0) {
        return URING_API_WAIT_PEEK;
    }
    timeout->tv_sec = (long long)seconds;
    timeout->tv_nsec = (long long)((seconds - (double)timeout->tv_sec) * 1000000000.0);
    if (timeout->tv_nsec < 0) {
        timeout->tv_nsec = 0;
    }
    if (timeout->tv_nsec > 999999999) {
        timeout->tv_nsec = 999999999;
    }
    return URING_API_WAIT_TIMEOUT;
}

/* Python timeout for wait() and poll(). None blocks, 0 peeks, a positive
 * int or float is seconds. A negative value is ValueError. Returns the
 * wait kind, or -1. */
static int parse_py_timeout(URING_API_PARSE_ARGS, struct __kernel_timespec *timeout) {
    static char *keywords[] = {"timeout", NULL};
    PyObject *timeout_obj = Py_None;
    double seconds;

    if (!URING_API_PARSE_KEYWORDS("|O", keywords, &timeout_obj)) {
        return -1;
    }
    if (timeout_obj == NULL || timeout_obj == Py_None) {
        return URING_API_WAIT_BLOCKING;
    }
    if (PyLong_Check(timeout_obj)) {
        long value = PyLong_AsLong(timeout_obj);
        if (value == -1 && PyErr_Occurred()) {
            return -1;
        }
        seconds = (double)value;
    } else {
        seconds = PyFloat_AsDouble(timeout_obj);
        if (PyErr_Occurred()) {
            return -1;
        }
    }
    if (seconds < 0.0) {
        PyErr_SetString(PyExc_ValueError, "timeout must be non-negative or None");
        return -1;
    }
    return uring_api_timeout_kind_from_seconds(seconds, timeout);
}

/* recv_multishot only. MORE shells do not copy this bit; the MORE path
 * reads the armed parent. accept and poll multishot stay delivered: those
 * CQEs carry an fd or a readiness event. a oneshot is delivered even if
 * the bit is set. */
static int omit_no_deliver_multi(UringApiCompletion *completion) {
    return completion->kind == URING_API_PENDING_RECV_MULTISHOT &&
           completion_has_bit(completion, URING_API_C_NO_DELIVER_MULTI);
}

/* terminal CQE of a provided-buffer recv. MORE shells must not call this:
 * they copy kind and would drop the count once per data leg. */
static void note_buf_group_request_done(UringApiCompletion *completion) {
    UringApiCompletionBufGroupState *state;

    if (completion->kind != URING_API_PENDING_RECV_BUF && completion->kind != URING_API_PENDING_RECV_MULTISHOT) {
        return;
    }
    state = UringApiCompletion_get_buf_group_state(completion);
    assert(state != NULL && state->buf_group != NULL);
    UringApiBufGroup_note_request_done((UringApiBufGroup *)state->buf_group);
}

/* best-effort. AF_UNIX and other non-TCP fds reject TCP_NODELAY.
 * the accepted fd is still delivered. */
static void accept_set_tcp_nodelay(int fd) {
    int on = 1;

    Py_BEGIN_ALLOW_THREADS;
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
    Py_END_ALLOW_THREADS;
}

/* Armed handle only. A MORE shell does not copy scalar state, so the
 * option is applied before that shell is built. */
static void accept_apply_tcp_nodelay(UringApiCompletion *armed, int *res) {
    UringApiCompletionScalarState *scalar;

    if (armed->kind != URING_API_PENDING_ACCEPT || *res < 0) {
        return;
    }
    scalar = UringApiCompletion_get_scalar_state(armed);
    assert(scalar != NULL);
    if ((scalar->flags & URING_API_ACCEPT_TCP_NODELAY) == 0) {
        return;
    }
    accept_set_tcp_nodelay(*res);
}

static PyObject *build_completion_result(UringApiRing *ring, UringApiCompletion *completion, int res,
                                         unsigned int flags, unsigned long long leg_index) {
    PyObject *delivered;
    int completion_result;

    accept_apply_tcp_nodelay(completion, &res);

    /*
     * Multishot delivery contract (public API):
     *   - MORE: fresh shell Completion that copies user_data; armed handle
     *     stays pending for later legs (shells do not re-arm reverse links).
     *     Client take_user_data() on the armed handle defers while aux > 0.
     *     no_deliver_multi does not allocate that shell.
     *   - !MORE (terminal, including cancel / poll_remove): deliver the armed
     *     handle itself so taking user_data breaks reverse-linked waitables.
     *     no_deliver_multi on recv_multishot still records res/flags and
     *     does not allocate a BufView, including a zero-length eof.
     *     accept and poll multishot are delivered either way.
     */
    if (completion_has_bit(completion, URING_API_C_MULTISHOT) && (flags & IORING_CQE_F_MORE)) {
        /* parent bit. a shell would only hold a view so its destructor could
         * republish. do that from the cqe instead, and leave parent res for !MORE. */
        if (omit_no_deliver_multi(completion)) {
            if (UringApiCompletion_discard_provided_buffer(completion, res, flags) < 0) {
                return NULL;
            }
            Py_RETURN_NONE;
        }
        delivered = UringApiCompletion_new_multishot_delivered_shell(completion, leg_index);
        if (!delivered) {
            return NULL;
        }
        completion_result = UringApiCompletion_complete((UringApiCompletion *)delivered, res, flags);
        if (completion_result < 0) {
            Py_DECREF(delivered);
            return NULL;
        }
        if (completion_result > 0) {
            Py_DECREF(delivered);
            Py_RETURN_NONE;
        }
        return delivered;
    }
    /* terminal multishot: armed handle; sequence was bumped when this CQE
     * was consumed, so restore the leg index for Python. */
    if (completion_has_bit(completion, URING_API_C_MULTISHOT)) {
        completion->sequence = leg_index;
    }
    /* CQE is already consumed. drop the count even if complete() fails or
     * delivery is skipped. */
    note_buf_group_request_done(completion);
    if (completion->kind == URING_API_PENDING_SEND_ALL) {
        completion_result = send_all_on_cqe(ring, completion, res, flags);
        if (completion_result < 0) {
            return NULL;
        }
        if (completion_result > 0) {
            /* a later leg was armed. this CQE is not a user delivery. */
            Py_RETURN_NONE;
        }
        /* completion->res is the drain result. a partial success that
         * was abandoned is -ECANCELED, not the kernel res. send_all is
         * not recv_multishot, so no_deliver_multi does not apply. */
        if (skip_success_omit_delivery(ring, completion, completion->res, flags)) {
            Py_RETURN_NONE;
        }
        return Py_NewRef((PyObject *)completion);
    }
    completion_result = UringApiCompletion_complete(completion, res, flags);
    /* negative means we failed while converting the CQE into Python-visible completion state. */
    if (completion_result < 0) {
        return NULL;
    }
    /* positive means the CQE was handled internally (e.g. zero-copy NOTIF). */
    if (completion_result > 0) {
        Py_RETURN_NONE;
    }
    if (skip_success_omit_delivery(ring, completion, res, flags)) {
        Py_RETURN_NONE;
    }
    if (omit_no_deliver_multi(completion)) {
        Py_RETURN_NONE;
    }

    return Py_NewRef((PyObject *)completion);
}

/* 0: a CQE or a clean return. 1: idle (timeout, empty, or EINTR) so
 * the caller can check signals and park again. -1: OSError set. */
static int handle_reap_ret(int reap_ret) {
    int errnum;

    if (reap_ret >= 0) {
        return 0;
    }
    errnum = normalize_ret_errno(reap_ret);
    if (errnum == EAGAIN || errnum == ETIME || errnum == ETIMEDOUT || errnum == EINTR) {
        return 1;
    }
    errno = errnum;
    PyErr_SetFromErrno(PyExc_OSError);
    return -1;
}

/* The kernel timeout is relative and is not written back. Remember the
 * caller's deadline and, before parking again, store only the time left. */
static void wait_deadline_from_timeout(struct timespec *deadline, const struct __kernel_timespec *timeout) {
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    deadline->tv_sec = now.tv_sec + (time_t)timeout->tv_sec;
    deadline->tv_nsec = now.tv_nsec + (long)timeout->tv_nsec;
    if (deadline->tv_nsec >= 1000000000L) {
        deadline->tv_sec++;
        deadline->tv_nsec -= 1000000000L;
    }
}

/* 1 and *timeout rewritten to the remainder. 0 if the deadline has passed. */
static int wait_timeout_remaining(struct __kernel_timespec *timeout, const struct timespec *deadline) {
    struct timespec now;
    time_t sec;
    long nsec;

    clock_gettime(CLOCK_MONOTONIC, &now);
    sec = deadline->tv_sec - now.tv_sec;
    nsec = deadline->tv_nsec - now.tv_nsec;
    if (nsec < 0) {
        sec--;
        nsec += 1000000000L;
    }
    if (sec < 0 || (sec == 0 && nsec <= 0)) {
        return 0;
    }
    timeout->tv_sec = (long long)sec;
    timeout->tv_nsec = (long long)nsec;
    return 1;
}

/* Caller holds ring_mu. Marks this thread as the
 * host participant. The creating thread is marked so its break_wait
 * sets the leave flag. */
static void wait_loop_mark(UringApiRing *self) {
    self->wait_in_loop = 1;
    if (break_wait_from_owner_thread(self)) {
        self->owner_in_wait = 1;
    }
}

/* Drop the sticky leave from this wait() or poll(), and clear
 * wait_in_loop. */
static void wait_participant_end(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    self->wait_leave = 0;
    self->auto_break_seen = 0;
    pthread_mutex_unlock(&self->cqe_mu);
    URING_API_BEGIN_RING_LOCK(self);
    self->wait_in_loop = 0;
    self->owner_in_wait = 0;
    URING_API_END_RING_LOCK();
}

/* close and re-init clear the stop flag and initialized under one ring_mu
 * hold. a split load can see the flag already clear and the ring still open. */
static bool delivery_should_stop(UringApiRing *self) {
    bool stop;

    URING_API_BEGIN_RING_LOCK(self);
    stop = self->delivery_stop_requested || !self->initialized;
    URING_API_END_RING_LOCK();
    return stop;
}

static bool delivery_snapshot(UringApiRing *self, UringApiCompletionCallback *c_callback, void **c_callback_user_data,
                              PyObject **py_callback) {
    URING_API_BEGIN_RING_LOCK(self);
    *c_callback = self->c_delivery_callback;
    *c_callback_user_data = self->c_delivery_callback_user_data;
    if (*c_callback) {
        *py_callback = NULL;
    } else {
        *py_callback = Py_XNewRef(self->delivery_callback);
    }
    URING_API_END_RING_LOCK();
    return *c_callback != NULL || *py_callback != NULL;
}

static int delivery_report_callback_error(UringApiRing *self, PyObject *completion) {
    PyObject *handler = NULL;
    PyObject *context = NULL;
    PyObject *call_result = NULL;
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;

    PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    PyErr_NormalizeException(&exc_type, &exc_value, &exc_tb);

    URING_API_BEGIN_RING_LOCK(self);
    handler = self->delivery_exception_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    URING_API_END_RING_LOCK();

    if (!handler) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }

    context = PyDict_New();
    if (!context) {
        goto handler_failed;
    }
    {
        PyObject *message = PyUnicode_FromString("Exception in delivery callback");
        if (!message) {
            goto handler_failed;
        }
        if (PyDict_SetItemString(context, "message", message) < 0) {
            Py_DECREF(message);
            goto handler_failed;
        }
        Py_DECREF(message);
    }
    if (PyDict_SetItemString(context, "exception", exc_value ? exc_value : Py_None) < 0) {
        goto handler_failed;
    }
    if (PyDict_SetItemString(context, "ring", (PyObject *)self) < 0) {
        goto handler_failed;
    }
    if (PyDict_SetItemString(context, "completion", completion) < 0) {
        goto handler_failed;
    }

    call_result = PyObject_CallOneArg(handler, context);
    Py_DECREF(handler);
    handler = NULL;
    Py_DECREF(context);
    context = NULL;
    Py_XDECREF(exc_type);
    Py_XDECREF(exc_value);
    Py_XDECREF(exc_tb);
    if (!call_result) {
        return -1;
    }
    Py_DECREF(call_result);
    return 0;

handler_failed:
    Py_XDECREF(handler);
    Py_XDECREF(context);
    if (!PyErr_Occurred()) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
    } else {
        Py_XDECREF(exc_type);
        Py_XDECREF(exc_value);
        Py_XDECREF(exc_tb);
    }
    return -1;
}

static int call_py_delivery(UringApiRing *self, PyObject *completion, PyObject *callback) {
    PyObject *call_result;

    call_result = PyObject_CallOneArg(callback, completion);
    if (!call_result) {
        if (delivery_report_callback_error(self, completion) < 0) {
            return -1;
        }
        return 0;
    }
    Py_DECREF(call_result);
    return 0;
}

static int delivery_invoke_one(UringApiRing *self, PyObject *completion, UringApiCompletionCallback c_callback,
                               void *c_callback_user_data, PyObject *py_callback) {
    UringApiCompletion *op = (UringApiCompletion *)completion;
    UringApiCallbackView sq;

    /* before the callback: a free-threaded waiter resumes inside it and
     * releases the memoryview while this delivery ref is still live. */
    UringApiCompletion_release_buffer_before_callback(op);
    /* per-SQ callback wins when set. native function first, then the
     * python callable. an empty slot falls through to the ring callback.
     * a callable user_data is still only a token. */
    sq = UringApiCompletion_read_callback(op);
    if (sq.c != NULL) {
        int callback_ret = sq.c((PyObject *)self, completion);
        if (callback_ret < 0) {
            if (delivery_report_callback_error(self, completion) < 0) {
                return -1;
            }
            return 0;
        }
        return 0;
    }
    if (sq.py != NULL) {
        int ret = call_py_delivery(self, completion, sq.py);
        Py_DECREF(sq.py);
        return ret;
    }
    if (c_callback) {
        int callback_ret = c_callback((PyObject *)self, completion, c_callback_user_data);
        if (callback_ret < 0) {
            if (delivery_report_callback_error(self, completion) < 0) {
                return -1;
            }
            return 0;
        }
        return 0;
    }
    if (py_callback == NULL) {
        PyErr_SetString(PyExc_RuntimeError, "no callback for completion");
        return -1;
    }
    return call_py_delivery(self, completion, py_callback);
}

static void report_via_exception_handler(UringApiRing *self, const char *message) {
    PyObject *handler = NULL;
    PyObject *context = NULL;
    PyObject *call_result = NULL;
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    PyObject *msg_obj = NULL;

    PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    PyErr_NormalizeException(&exc_type, &exc_value, &exc_tb);

    URING_API_BEGIN_RING_LOCK(self);
    handler = self->delivery_exception_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    URING_API_END_RING_LOCK();

    if (!handler) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        PyErr_WriteUnraisable((PyObject *)self);
        return;
    }

    context = PyDict_New();
    if (!context) {
        goto fail;
    }
    msg_obj = PyUnicode_FromString(message);
    if (!msg_obj) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "message", msg_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(msg_obj);
    if (PyDict_SetItemString(context, "exception", exc_value ? exc_value : Py_None) < 0) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "ring", (PyObject *)self) < 0) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "completion", Py_None) < 0) {
        goto fail;
    }

    call_result = PyObject_CallOneArg(handler, context);
    Py_DECREF(handler);
    handler = NULL;
    Py_DECREF(context);
    context = NULL;
    Py_XDECREF(exc_type);
    Py_XDECREF(exc_value);
    Py_XDECREF(exc_tb);
    if (!call_result) {
        PyErr_WriteUnraisable((PyObject *)self);
        return;
    }
    Py_DECREF(call_result);
    return;

fail:
    Py_XDECREF(handler);
    Py_XDECREF(context);
    Py_XDECREF(msg_obj);
    if (!PyErr_Occurred()) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
    } else {
        Py_XDECREF(exc_type);
        Py_XDECREF(exc_value);
        Py_XDECREF(exc_tb);
    }
    PyErr_WriteUnraisable((PyObject *)self);
}

static void report_nowait_error(UringApiRing *self, int res, unsigned int flags, unsigned int kind, int has_fd,
                                int fd) {
    PyObject *handler = NULL;
    PyObject *context = NULL;
    PyObject *call_result = NULL;
    PyObject *res_obj = NULL;
    PyObject *flags_obj = NULL;
    PyObject *kind_obj = NULL;
    PyObject *fd_obj = NULL;
    PyObject *msg_obj = NULL;

    URING_API_BEGIN_RING_LOCK(self);
    handler = self->nowait_error_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    URING_API_END_RING_LOCK();

    if (!handler) {
        return;
    }

    context = PyDict_New();
    if (!context) {
        goto fail;
    }
    msg_obj = PyUnicode_FromString("Nowait operation failed");
    if (!msg_obj) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "message", msg_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(msg_obj);
    if (PyDict_SetItemString(context, "ring", (PyObject *)self) < 0) {
        goto fail;
    }
    res_obj = PyLong_FromLong(res);
    if (!res_obj) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "res", res_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(res_obj);
    flags_obj = PyLong_FromUnsignedLong(flags);
    if (!flags_obj) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "flags", flags_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(flags_obj);
    kind_obj = PyLong_FromUnsignedLong(kind);
    if (!kind_obj) {
        goto fail;
    }
    if (PyDict_SetItemString(context, "kind", kind_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(kind_obj);
    if (has_fd) {
        fd_obj = PyLong_FromLong(fd);
        if (!fd_obj) {
            goto fail;
        }
    } else {
        fd_obj = Py_NewRef(Py_None);
    }
    if (PyDict_SetItemString(context, "fd", fd_obj) < 0) {
        goto fail;
    }
    Py_CLEAR(fd_obj);

    call_result = PyObject_CallOneArg(handler, context);
    Py_DECREF(handler);
    handler = NULL;
    Py_DECREF(context);
    context = NULL;
    if (!call_result) {
        report_via_exception_handler(self, "Exception in nowait_error_handler");
        return;
    }
    Py_DECREF(call_result);
    return;

fail:
    Py_XDECREF(handler);
    Py_XDECREF(context);
    Py_XDECREF(msg_obj);
    Py_XDECREF(res_obj);
    Py_XDECREF(flags_obj);
    Py_XDECREF(kind_obj);
    Py_XDECREF(fd_obj);
    if (PyErr_Occurred()) {
        report_via_exception_handler(self, "Exception building nowait_error_handler context");
    }
}

enum {
    CQE_CLAIM_TAKE = 1,
    CQE_CLAIM_WAIT = 2,
    CQE_CLAIM_STOP = 3,
    CQE_CLAIM_LEAVE = 4,
    CQE_CLAIM_FAIL = 5,
    /* poll(): the queue has a copy. leave it there. */
    CQE_CLAIM_READY = 6,
};

/* What the cond wait is waiting for. The host and a service thread
 * share claim_is_ready; as_wait selects leave/deadline/peek versus stop. */
struct cqe_claim_view {
    int as_wait;
    int peek;
    int reap_only;
    const struct timespec *deadline;
};

/* Mutex held, GIL not held. 0 means sleep. A positive claim code means
 * the waiter is done. Does not pop the FIFO and does not take the reaper
 * slot: the caller does that once, still holding the mutex. */
static int claim_is_ready(UringApiRing *self, const struct cqe_claim_view *view) {
    if (self->cqe_queue.count > 0) {
        /* poll leaves the copy for a worker or a later wait(). */
        if (view->reap_only) {
            return CQE_CLAIM_READY;
        }
        return CQE_CLAIM_TAKE;
    }
    if (view->as_wait) {
        if (self->wait_leave || (!view->peek && deadline_passed(view->deadline))) {
            return CQE_CLAIM_LEAVE;
        }
    } else if (self->delivery_stop_requested) {
        return CQE_CLAIM_STOP;
    }
    if (!self->cqe_waiting) {
        return CQE_CLAIM_WAIT;
    }
    if (view->as_wait && view->peek) {
        return CQE_CLAIM_LEAVE;
    }
    return 0;
}

/* Mutex is held. Drop this thread out of cqe_unblocked and, when that
 * lands on min_sleeping, publish before the cond_wait. 0: caller waits,
 * count stays down. 1: caller loops, count restored, predicate changed
 * during the publish. -1: publish failed, count restored, mutex still
 * held, an exception is set. The GIL is not held on entry. */
static int claim_prepare_sleep(UringApiRing *self, const struct cqe_claim_view *view) {
    int publish;
    PyGILState_STATE gstate;
    int rc;

    assert(self->cqe_unblocked > self->min_sleeping);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == self->min_sleeping;
    if (!publish) {
        return 0;
    }
    pthread_mutex_unlock(&self->cqe_mu);
    gstate = PyGILState_Ensure();
    rc = service_publish(self);
    PyGILState_Release(gstate);
    pthread_mutex_lock(&self->cqe_mu);
    if (rc < 0) {
        self->cqe_unblocked++;
        return -1;
    }
    /* a push, a stop, or a leave during the publish has to win over the sleep. */
    if (claim_is_ready(self, view) != 0) {
        self->cqe_unblocked++;
        return 1;
    }
    return 0;
}

/* One staged CQE: package, then the callback. The send_all completion
 * copies its FIFO inside package. SQPOLL publishes any unpublished tail
 * on the way out, so the kernel thread can issue it while other threads
 * still run. A plain ring still waits for a sleep on min_sleeping. */
static int deliver_staged_one(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback,
                              int *delivered) {
    PyObject *result = NULL;
    int failed = 0;

    if (delivered != NULL) {
        *delivered = 0;
    }
    if (package_ready_completion(self, staged->completion, staged->res, staged->flags, staged->leg_index, &result) <
        0) {
        failed = 1;
    } else if (result != NULL) {
        if (delivered != NULL) {
            *delivered = 1;
        }
        if (delivery_invoke_one(self, result, c_callback, c_callback_user_data, py_callback) < 0) {
            failed = 1;
        }
        Py_DECREF(result);
    }
    /* a next leg filled in package, or an SQE the callback prepared,
     * is still unpublished here. skip that after a failure: the tail
     * waits for a later callback return, submit(), or a sleep on the
     * floor, and a submit error would replace the one already set. */
    if (failed == 0 && publish_sqpoll_after_callback(self) < 0) {
        failed = 1;
    }
    return failed ? -1 : 0;
}

static int deadline_passed(const struct timespec *deadline) {
    struct __kernel_timespec left;

    if (deadline == NULL) {
        return 0;
    }
    return !wait_timeout_remaining(&left, deadline);
}

static int wait_leave_set(UringApiRing *self) {
    int leave;

    pthread_mutex_lock(&self->cqe_mu);
    leave = self->wait_leave;
    pthread_mutex_unlock(&self->cqe_mu);
    return leave;
}

struct cqe_wait_pred {
    UringApiRing *self;
    const struct cqe_claim_view *view;
};

static int claim_predicate(void *userdata) {
    struct cqe_wait_pred *pred = userdata;

    return claim_is_ready(pred->self, pred->view);
}

/* cqe_mu held, GIL not held, both on return including -1.
 * claim_is_ready runs before the count drops, so a condition that is
 * already true does not publish. The drop then covers the whole
 * cond_wait_for, including its signal slices. poll() stays in the
 * awake count and does not publish on that sleep. A worker passes check_signals 0
 * and blocks in one pthread_cond_wait. The predicate's claim code is
 * returned as-is. A deadline the predicate did not report is LEAVE.
 * -1 means a publish or a signal handler set an exception. */
static int cqe_cond_wait_for(UringApiRing *self, const struct cqe_claim_view *view, int check_signals) {
    struct cqe_wait_pred pred;
    int result;

    pred.self = self;
    pred.view = view;
    for (;;) {
        int ready = claim_is_ready(self, view);
        int prepared;

        if (ready > 0) {
            return ready;
        }
        /* poll sleeps here without dropping cqe_unblocked. */
        if (view->reap_only) {
            result = uring_api_cond_wait_for(&self->cqe_cv, &self->cqe_mu, claim_predicate, &pred, view->deadline,
                                             check_signals);
            if (result == 0) {
                return CQE_CLAIM_LEAVE;
            }
            return result;
        }
        prepared = claim_prepare_sleep(self, view);
        if (prepared < 0) {
            return -1;
        }
        if (prepared > 0) {
            continue;
        }
        result = uring_api_cond_wait_for(&self->cqe_cv, &self->cqe_mu, claim_predicate, &pred, view->deadline,
                                         check_signals);
        self->cqe_unblocked++;
        if (result == 0) {
            return CQE_CLAIM_LEAVE;
        }
        return result;
    }
}

/* GIL released. TAKE fills *item. WAIT means this thread is the unique
 * kernel waiter. STOP is a service thread leaving. LEAVE is the host:
 * sticky leave, peek with another reaper already held, or the deadline.
 * as_wait is also check_signals: only that participant slices. */
static int cqe_queue_claim(UringApiRing *self, UringApiStagedCQE *item, int as_wait, const struct timespec *deadline,
                           int peek, int reap_only) {
    struct cqe_claim_view view;
    int result;
    int popped;

    view.as_wait = as_wait;
    view.peek = peek;
    view.reap_only = reap_only;
    view.deadline = deadline;

    pthread_mutex_lock(&self->cqe_mu);
    result = cqe_cond_wait_for(self, &view, as_wait);
    if (result == CQE_CLAIM_TAKE) {
        popped = cqe_fifo_pop(&self->cqe_queue, item);
        assert(popped);
        (void)popped;
    } else if (result == CQE_CLAIM_WAIT) {
        assert(self->cqe_waiting == 0);
        self->cqe_waiting = 1;
    }
    pthread_mutex_unlock(&self->cqe_mu);
    if (result < 0) {
        return CQE_CLAIM_FAIL;
    }
    return result;
}

static int cqe_queue_reserve(UringApiRing *self) {
    int failed = 0;

    pthread_mutex_lock(&self->cqe_mu);
    if (cqe_fifo_ensure(&self->cqe_queue) < 0) {
        failed = 1;
    }
    pthread_mutex_unlock(&self->cqe_mu);
    return failed ? -1 : 0;
}

static int cqe_queue_push(UringApiRing *self, const UringApiStagedCQE *item) {
    int failed = 0;

    pthread_mutex_lock(&self->cqe_mu);
    if (cqe_fifo_push(&self->cqe_queue, item) < 0) {
        failed = 1;
    } else {
        pthread_cond_broadcast(&self->cqe_cv);
    }
    pthread_mutex_unlock(&self->cqe_mu);
    return failed ? -1 : 0;
}

static void cqe_waiter_release(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_waiting = 0;
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
}

static void cqe_queue_wake(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
}

static void cqe_queue_take_all(UringApiRing *self, UringApiCqeFifo *dst) {
    pthread_mutex_lock(&self->cqe_mu);
    *dst = self->cqe_queue;
    memset(&self->cqe_queue, 0, sizeof(self->cqe_queue));
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
}

/* Service workers plus the wait() participant, when it is in the loop.
 * The last participant drains copies the others will not pick up.
 * one snapshot: a split sum can count this thread as last while the
 * other participant is still inside. */
static unsigned reap_participant_count(UringApiRing *self) {
    unsigned count;

    URING_API_BEGIN_RING_LOCK(self);
    count = self->delivery_active_workers + (self->wait_in_loop ? 1u : 0u);
    URING_API_END_RING_LOCK();
    return count;
}

static int finish_leftover_cqes(UringApiRing *self, UringApiCqeFifo *fifo, UringApiCompletionCallback c_callback,
                                void *c_callback_user_data, PyObject *py_callback, int already_failed) {
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    UringApiStagedCQE item;
    int first_fail = 0;

    if (already_failed) {
        PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    }
    while (cqe_fifo_pop(fifo, &item)) {
        int delivered = 0;

        if (deliver_staged_one(self, &item, c_callback, c_callback_user_data, py_callback, &delivered) < 0) {
            if (already_failed || first_fail) {
                PyErr_WriteUnraisable(py_callback != NULL ? py_callback : (PyObject *)self);
            } else {
                first_fail = 1;
                PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
            }
        }
        /* a raising callback still ran. latch even when delivery fails,
         * so a host wait() is not left parked after that burst. */
        auto_break_after_delivery(self, delivered);
    }
    cqe_fifo_clear(fifo);
    if (already_failed) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return 0;
    }
    if (first_fail) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }
    return 0;
}

/* Peek every ready CQE and copy it. Callbacks run later, from the claim
 * loop, on whichever participant pulls the copy. One participant pulls
 * against itself. */
static int waiter_consume_burst(UringApiRing *self, struct io_uring_cqe *first, int *join_take) {
    int first_cqe = 1;
    int pushed = 0;
    struct io_uring_cqe *cqe = first;
    uint64_t harvested = 0;

    *join_take = 0;
    for (;;) {
        UringApiStagedCQE staged;
        int take;

        if (cqe_queue_reserve(self) < 0) {
            ring_note_wait_burst(&self->stats.reap_events, &self->stats.reap_cqes, harvested);
            PyErr_NoMemory();
            return -1;
        }
        if (!first_cqe) {
            int peek_ret = io_uring_peek_cqe(&self->ring, &cqe);
            if (peek_ret != 0 || !cqe) {
                break;
            }
        }
        take = consume_cqe(self, cqe, &staged);
        harvested++;
        first_cqe = 0;
        if (take != CQE_TAKE_READY) {
            continue;
        }
        if (cqe_queue_push(self, &staged) < 0) {
            ring_note_wait_burst(&self->stats.reap_events, &self->stats.reap_cqes, harvested);
            PyErr_NoMemory();
            return -1;
        }
        pushed = 1;
    }
    ring_note_wait_burst(&self->stats.reap_events, &self->stats.reap_cqes, harvested);
    if (pushed) {
        *join_take = 1;
    }
    return 0;
}

/* Owning thread counts as main. Any other service thread is a worker. */
static unsigned char service_submit_kind(UringApiRing *self) {
    if (break_wait_from_owner_thread(self)) {
        return URING_API_SUBMIT_MAIN;
    }
    return URING_API_SUBMIT_WORKER;
}

/* One publish of the unpublished tail. A plain ring with an empty
 * SQ does not enter. Caller does not hold cqe_mu. A full SQ is a
 * separate enter at prepare time. */
static int service_publish(UringApiRing *self) {
    unsigned char saved_kind;
    int ret = 0;

    URING_API_BEGIN_RING_LOCK(self);
    saved_kind = ring_submit_kind_push(self, service_submit_kind(self));
    if (ring_check_open(self) < 0) {
        ret = -1;
    } else if (ring_flush_pending(self, NULL) < 0) {
        ret = -1;
    }
    ring_submit_kind_pop(self, saved_kind);
    URING_API_END_RING_LOCK();
    if (ret < 0) {
        (void)ring_raise_oserror();
    }
    return ret;
}

/* SQPOLL stores the tail in io_uring_submit and the kernel thread
 * issues it. Doing that when the callback returns lets the poller run
 * while another callback, or the host, is still awake. Waiting for the
 * last sleeper leaves the tail invisible for that whole stretch.
 * An empty tail does not call io_uring_submit: there is nothing new
 * for the poller, and liburing would not enter. A plain ring does not
 * use this path. That enter is a syscall, so it stays on the sleep.
 * Caller holds the GIL and does not hold cqe_mu, and calls this only
 * when package and the callback succeeded. */
static int publish_sqpoll_after_callback(UringApiRing *self) {
    unsigned char saved_kind;
    int ret = 0;

    if ((self->setup_flags & IORING_SETUP_SQPOLL) == 0) {
        return 0;
    }
    URING_API_BEGIN_RING_LOCK(self);
    saved_kind = ring_submit_kind_push(self, service_submit_kind(self));
    if (ring_sq_to_publish(self) > 0 && ring_flush_pending(self, NULL) < 0) {
        ret = -1;
    }
    ring_submit_kind_pop(self, saved_kind);
    URING_API_END_RING_LOCK();
    if (ret < 0) {
        (void)ring_raise_oserror();
    }
    return ret;
}

/* Drop this thread out of cqe_unblocked. When that lands on
 * min_sleeping, publish before the caller blocks. -1 restores the count
 * and sets an exception. Caller holds the GIL and does not hold cqe_mu. */
static int begin_service_sleep(UringApiRing *self) {
    int publish;

    pthread_mutex_lock(&self->cqe_mu);
    assert(self->cqe_unblocked > self->min_sleeping);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == self->min_sleeping;
    pthread_mutex_unlock(&self->cqe_mu);
    if (!publish) {
        return 0;
    }
    if (service_publish(self) < 0) {
        pthread_mutex_lock(&self->cqe_mu);
        self->cqe_unblocked++;
        pthread_mutex_unlock(&self->cqe_mu);
        return -1;
    }
    return 0;
}

static void end_service_sleep(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_unblocked++;
    pthread_mutex_unlock(&self->cqe_mu);
}

/* Publish, keeping an exception that is already set. A flush error beside
 * that exception is unraisable. Returns -1 when an exception is set on
 * return. */
static int service_publish_keeping_error(UringApiRing *self) {
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    int had;
    int ret;

    had = PyErr_Occurred() != NULL;
    if (had) {
        PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    }
    ret = service_publish(self);
    if (had) {
        if (ret < 0) {
            /* a flush error of the type already stored is that error.
             * a different failure beside it is unraisable. */
            if (PyErr_ExceptionMatches(exc_type)) {
                PyErr_Clear();
            } else {
                PyErr_WriteUnraisable((PyObject *)self);
            }
        }
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }
    return ret;
}

/* Drop a serve_completions thread out of cqe_unblocked. Publish when
 * that lands on min_sleeping. wait() is not a service thread and does
 * not call this. */
static int service_depart(UringApiRing *self) {
    int publish;

    pthread_mutex_lock(&self->cqe_mu);
    assert(self->cqe_unblocked > self->min_sleeping);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == self->min_sleeping;
    pthread_mutex_unlock(&self->cqe_mu);
    if (!publish) {
        return 0;
    }
    return service_publish_keeping_error(self);
}

/* 1 and *slice is at most 100ms, shorter when the caller deadline is.
 * *sliced is 1 when that cap is below the caller deadline, or when there
 * is no deadline. 0 if the caller deadline has already passed. */
static int host_kernel_slice(struct __kernel_timespec *slice, const struct timespec *deadline, int *sliced) {
    struct __kernel_timespec left;

    slice->tv_sec = 0;
    slice->tv_nsec = URING_API_HOST_SIGNAL_SLICE_NS;
    *sliced = 1;
    if (deadline == NULL) {
        return 1;
    }
    if (!wait_timeout_remaining(&left, deadline)) {
        return 0;
    }
    if (left.tv_sec == 0 && left.tv_nsec <= URING_API_HOST_SIGNAL_SLICE_NS) {
        *slice = left;
        *sliced = 0;
    }
    return 1;
}

/* 1: do not enter the kernel. The host hit its deadline or its leave
 * flag, or a worker was asked to stop. 0: *kind is ready. *armed is 1
 * when wait_in_enter was set, so break_wait can NOP this sleep.
 * Caller holds the GIL and does not hold cqe_mu. */
static int reaper_prepare_wait(UringApiRing *self, int as_wait, int peek, const struct timespec *deadline, int *kind,
                               struct __kernel_timespec *slice, struct __kernel_timespec **slice_ptr, int *sliced,
                               int *armed) {
    *slice_ptr = NULL;
    *sliced = 0;
    *armed = 0;
    if (!as_wait) {
        if (delivery_should_stop(self)) {
            return 1;
        }
        *kind = URING_API_WAIT_BLOCKING;
        return 0;
    }
    if (peek) {
        *kind = URING_API_WAIT_PEEK;
        return 0;
    }
    if (!host_kernel_slice(slice, deadline, sliced)) {
        return 1;
    }
    *kind = URING_API_WAIT_TIMEOUT;
    *slice_ptr = slice;
    pthread_mutex_lock(&self->cqe_mu);
    if (self->wait_leave || (deadline != NULL && deadline_passed(deadline))) {
        pthread_mutex_unlock(&self->cqe_mu);
        return 1;
    }
    /* arm before the publish inside begin_service_sleep. a break_wait
     * during that publish still sees the flag and submits the wake NOP.
     * a peek does not enter. */
    self->wait_in_enter = 1;
    pthread_mutex_unlock(&self->cqe_mu);
    *armed = 1;
    return 0;
}

static void reaper_clear_enter(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    self->wait_in_enter = 0;
    pthread_mutex_unlock(&self->cqe_mu);
}

/* 1: the kernel wait came back without a CQE and this reaper should
 * park again. The caller has already run PyErr_CheckSignals. */
static int reaper_idle_again(UringApiRing *self, int as_wait, int sliced, int kernel_intr,
                             const struct timespec *deadline) {
    if (as_wait) {
        return (sliced || kernel_intr) && !deadline_passed(deadline) && !wait_leave_set(self);
    }
    return !delivery_should_stop(self);
}

/* Shared reap loop for serve_completions(), wait(), and poll().
 * as_wait is that host participant. reap_only is poll(): leave when a
 * copy is queued, without a callback. poll() publishes the unpublished
 * tail. That sleep stays in the awake count and does not publish again.
 * It leaves on its deadline or on the sticky leave flag. stop_serving
 * does not set that flag: this stack ignores it, the same way it
 * slices. With no service thread it is the only participant. Its
 * condvar wait is one sleep.
 * Signal checks slice that sleep to 100ms and the awake count stays down
 * across the slices. Its kernel sleeps are 100ms too, so a handler runs
 * even when the enter does not return EINTR. A worker blocks in
 * io_uring_wait_cqe; that call returns EINTR, and the same signal check
 * runs for both. A peek rarely returns EINTR. When it does, that
 * check runs and the retry peeks again without blocking. The unique
 * reaper peeks the ready CQ and pushes a copy of each completion.
 * Every participant then pulls one copy and runs the callback,
 * including a lone reaper. A thread publishes when its cond_wait or its
 * kernel reap lands on min_sleeping. Before the first blocking wait()
 * that floor is 1, so the last worker publishes. After it drops to 0, a
 * callback still running or a driving thread outside this loop keeps
 * the tail queued.
 * Returns 0, or 1 when poll() left a copy queued, or -1 with an
 * exception set. */
static int participant_service_loop(UringApiRing *self, int as_wait, int reap_only, int timeout_kind,
                                    struct __kernel_timespec *timeout, UringApiCompletionCallback c_callback,
                                    void *c_callback_user_data, PyObject *py_callback) {
    int failed = 0;
    int saw_ready = 0;
    struct timespec deadline_storage;
    const struct timespec *deadline = NULL;
    int peek = 0;

    /* poll() is this loop and does not count as wait(). */
    if (as_wait && !reap_only) {
        ring_note_relaxed(&self->stats.wait_calls, 1);
    }
    if (as_wait) {
        if (timeout_kind == URING_API_WAIT_PEEK) {
            peek = 1;
        } else if (timeout_kind == URING_API_WAIT_TIMEOUT && timeout != NULL) {
            wait_deadline_from_timeout(&deadline_storage, timeout);
            deadline = &deadline_storage;
        }
    }

    while (!failed) {
        UringApiStagedCQE item;
        int claim;
        int leave_reaper = 0;

        Py_BEGIN_ALLOW_THREADS;
        claim = cqe_queue_claim(self, &item, as_wait, deadline, peek, reap_only);
        Py_END_ALLOW_THREADS;

        if (claim == CQE_CLAIM_FAIL) {
            failed = 1;
            break;
        }
        if (claim == CQE_CLAIM_READY) {
            saw_ready = 1;
            break;
        }
        if (claim == CQE_CLAIM_STOP || claim == CQE_CLAIM_LEAVE) {
            break;
        }
        if (claim == CQE_CLAIM_TAKE) {
            int delivered = 0;

            if (deliver_staged_one(self, &item, c_callback, c_callback_user_data, py_callback, &delivered) < 0) {
                PyObject *exc_type = NULL;
                PyObject *exc_value = NULL;
                PyObject *exc_tb = NULL;

                /* latch_wait_leave may post a wake NOP and clear a
                 * submit error. keep the callback exception. */
                failed = 1;
                PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
                auto_break_after_delivery(self, delivered);
                PyErr_Restore(exc_type, exc_value, exc_tb);
                break;
            }
            /* remaining copies still deliver first. latch once a
             * user-visible callback has run and the queue is empty,
             * including when this copy was silent. */
            auto_break_after_delivery(self, delivered);
            continue;
        }

        for (;;) {
            struct io_uring_cqe *cqe = NULL;
            int reap_ret = 0;
            int join_take = 0;
            int reap_idle;
            int reap_kind = URING_API_WAIT_BLOCKING;
            struct __kernel_timespec reap_ts;
            struct __kernel_timespec *reap_ptr = NULL;
            int slept = 0;
            int sliced = 0;
            int armed = 0;
            int kernel_intr = 0;

            /* stop and leave before the sleep, so those breaks do not
             * drop cqe_unblocked. a peek does not block. publish only
             * when this kernel wait would land on min_sleeping.
             * poll() waits here and does not publish on that sleep. */
            if (reaper_prepare_wait(self, as_wait, peek, deadline, &reap_kind, &reap_ts, &reap_ptr, &sliced, &armed)) {
                leave_reaper = as_wait;
                break;
            }
            if (!reap_only && reap_kind != URING_API_WAIT_PEEK) {
                if (begin_service_sleep(self) < 0) {
                    failed = 1;
                    if (armed) {
                        reaper_clear_enter(self);
                    }
                    break;
                }
                slept = 1;
            }
            Py_BEGIN_ALLOW_THREADS;
            reap_ret = reap_one_cqe(self, reap_kind, reap_ptr, &cqe);
            Py_END_ALLOW_THREADS;
            if (slept) {
                end_service_sleep(self);
            }
            if (armed) {
                reaper_clear_enter(self);
            }
            kernel_intr = reap_ret < 0 && normalize_ret_errno(reap_ret) == EINTR;
            /* EINTR is a retry after the signal check. liburing returns
             * it. On a worker the check does nothing. On the main thread
             * it raises KeyboardInterrupt instead of OSError. A peek
             * rarely returns EINTR. When it does, the retry peeks again
             * and does not block. */
            reap_idle = handle_reap_ret(reap_ret);
            if (reap_idle < 0) {
                failed = 1;
                break;
            }
            if (reap_idle || !cqe) {
                if (PyErr_CheckSignals() < 0) {
                    failed = 1;
                    break;
                }
                if (reaper_idle_again(self, as_wait, sliced, kernel_intr, deadline)) {
                    continue;
                }
                leave_reaper = as_wait;
                break;
            }
            if (waiter_consume_burst(self, cqe, &join_take) < 0) {
                failed = 1;
                break;
            }
            if (join_take) {
                break;
            }
        }
        Py_BEGIN_ALLOW_THREADS;
        cqe_waiter_release(self);
        Py_END_ALLOW_THREADS;
        if (failed || leave_reaper) {
            break;
        }
    }

    Py_BEGIN_ALLOW_THREADS;
    cqe_queue_wake(self);
    Py_END_ALLOW_THREADS;
    /* this thread is still counted. the last participant drains copies
     * the others will not pick up. poll() leaves its copies queued. */
    if (!reap_only && reap_participant_count(self) <= 1) {
        UringApiCqeFifo leftover = {NULL, 0, 0, 0};

        Py_BEGIN_ALLOW_THREADS;
        cqe_queue_take_all(self, &leftover);
        Py_END_ALLOW_THREADS;
        if (finish_leftover_cqes(self, &leftover, c_callback, c_callback_user_data, py_callback, failed) < 0) {
            failed = 1;
        }
    }
    if (failed) {
        return -1;
    }
    return saw_ready;
}

/* 0: this thread is in the reap loop. -1: exception set.
 * A running service is joined. A second host caller is refused.
 * A missing callback is reported when that completion is delivered. */
static int host_reap_enter(UringApiRing *self) {
    int failed = 0;

    URING_API_BEGIN_RING_LOCK(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = 1;
    } else if (self->wait_in_loop) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = 1;
    } else {
        /* workers may already be in the loop. this host joins them.
         * wait_in_loop refuses a second host. same-thread re-entry is
         * reap_tls_enter. */
        wait_loop_mark(self);
    }
    URING_API_END_RING_LOCK();
    return failed ? -1 : 0;
}

/* Host joins the reap loop. While workers are running it competes.
 * With no service thread it is the sole reaper. A serve_completions
 * on another thread may join this loop. The driving-thread slot is the initial cqe_unblocked and is not
 * added again. A blocking call drops min_sleeping to 0 before the
 * first sleep. A zero timeout does not. Sleeps inside the loop
 * publish when they land on that floor. wait() publishes the
 * unpublished tail. A zero timeout still publishes, then peeks. A
 * positive timeout is the longest the call may block waiting.
 * Callback delivery is outside that bound. A zero timeout does not
 * block: it peeks while the CQ has entries and returns when a peek
 * finds none. Returns 0, or -1 with an exception. break_wait and the
 * timeout are the same return. */
int UringApiRing_wait_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    int loop_ret = 0;
    int blocking = timeout_kind != URING_API_WAIT_PEEK;

    if (reap_tls_enter() < 0) {
        return -1;
    }
    if (host_reap_enter(self) < 0) {
        reap_tls_leave();
        return -1;
    }

    (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);
    if (UringApiHostWait_waiting_add(&self->host_wait, 1) < 0) {
        assert(0);
    }
    if (blocking) {
        /* before this call's first sleep. a worker that sleeps in the
         * same window then lands on 0 and leaves the publish to us, or
         * it already published while the floor was still 1. */
        pthread_mutex_lock(&self->cqe_mu);
        self->min_sleeping = 0;
        pthread_mutex_unlock(&self->cqe_mu);
        UringApiHostWait_latch_blocks(&self->host_wait);
    } else if (service_publish(self) < 0) {
        /* a peek does not park, so publish the tail before looking at the CQ. */
        loop_ret = -1;
    }
    if (loop_ret == 0) {
        loop_ret =
            participant_service_loop(self, 1, 0, timeout_kind, timeout, c_callback, c_callback_user_data, py_callback);
    }
    Py_XDECREF(py_callback);
    wait_participant_end(self);
    if (UringApiHostWait_waiting_add(&self->host_wait, -1) < 0) {
        assert(0);
    }
    reap_tls_leave();
    if (loop_ret < 0) {
        return -1;
    }
    return 0;
}

PyObject *UringApiRing_serve_completions(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    bool failed = false;
    bool wait_failed = false;

    if (reap_tls_enter() < 0) {
        return NULL;
    }
    if (ring_check_open(self) < 0) {
        reap_tls_leave();
        return NULL;
    }

    URING_API_BEGIN_RING_LOCK(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = true;
    } else {
        /* a host park may already be in the loop. this worker joins it. */
        self->delivery_active_workers++;
    }
    URING_API_END_RING_LOCK();

    if (failed) {
        reap_tls_leave();
        return NULL;
    }

    /* this worker can still publish. the driving thread's slot is the
     * initial 1 and is not added again. wait() does not enter here.
     * min_sleeping stays 1 until a blocking wait(). */
    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_unblocked++;
    pthread_mutex_unlock(&self->cqe_mu);

    (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);

    if (participant_service_loop(self, 0, 0, URING_API_WAIT_BLOCKING, NULL, c_callback, c_callback_user_data,
                                 py_callback) < 0) {
        wait_failed = true;
    }
    /* leaving drops the slot. publish when that leaves nobody awake,
     * including when the loop already set an exception. */
    if (service_depart(self) < 0) {
        wait_failed = true;
    }

    Py_XDECREF(py_callback);
    delivery_mark_exited(self);
    reap_tls_leave();
    if (wait_failed) {
        return NULL;
    }
    Py_RETURN_NONE;
}

int UringApiRing_set_c_callback_impl(UringApiRing *self, UringApiCompletionCallback callback, void *user_data) {
    /* the running wait() or serve_completions() keeps its entry snapshot.
     * a change while that call is active is undefined. */
    URING_API_BEGIN_RING_LOCK(self);
    self->c_delivery_callback = callback;
    self->c_delivery_callback_user_data = callback ? user_data : NULL;
    URING_API_END_RING_LOCK();
    return 0;
}

/* wait() that leaves when a copy is queued. Does not run a callback.
 * Publishes the unpublished tail, including when a copy is already
 * queued and the call will not sleep. The exit broadcast wakes a
 * worker. A later wait() delivers the copy. Returns 0, or -1 with an
 * exception. */
int UringApiRing_poll_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout, int *ready) {
    int loop_ret;

    if (reap_tls_enter() < 0) {
        return -1;
    }
    if (host_reap_enter(self) < 0) {
        reap_tls_leave();
        return -1;
    }
    if (service_publish(self) < 0) {
        loop_ret = -1;
    } else {
        loop_ret = participant_service_loop(self, 1, 1, timeout_kind, timeout, NULL, NULL, NULL);
    }
    wait_participant_end(self);
    reap_tls_leave();
    if (loop_ret < 0) {
        return -1;
    }
    *ready = loop_ret > 0;
    return 0;
}

PyObject *UringApiRing_poll(UringApiRing *self, URING_API_PARSE_ARGS) {
    struct __kernel_timespec timeout;
    int timeout_kind;
    int ready = 0;

    timeout_kind = parse_py_timeout(URING_API_PARSE_PASS, &timeout);
    if (timeout_kind < 0) {
        return NULL;
    }
    if (UringApiRing_poll_impl(self, timeout_kind, timeout_kind == URING_API_WAIT_TIMEOUT ? &timeout : NULL, &ready) <
        0) {
        return NULL;
    }
    if (ready) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}
