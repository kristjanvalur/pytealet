/*
 * Completion dispatch and delivery service for the _uring_api extension.
 */

#include "uring_api_dispatch.h"
#include "uring_api_bufgroup.h"
#include "uring_api_completion.h"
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

static int publish_after_callback(UringApiRing *self, uint64_t prepared_at_entry, uint64_t internal_at);
static int deliver_staged_one(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback);
static int process_staged_cqe(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback,
                              int invoke_on_worker);
static int delivery_invoke_one(UringApiRing *self, PyObject *completion, UringApiCompletionCallback c_callback,
                               void *c_callback_user_data, PyObject *py_callback);

static PyObject *drain_empty_result(bool deliver) {
    if (deliver) {
        Py_RETURN_NONE;
    }
    return PyList_New(0);
}

static int break_wait_from_owner_thread(UringApiRing *self) {
    unsigned long long owner = self->owner_thread_id;

    return owner != 0 && owner == (unsigned long long)PyThread_get_thread_ident();
}

/* Only the creating thread. A waiter on another thread already latches
 * through the normal break_wait path. Depth is same-thread with the
 * callback, so it needs no lock. */
static void owner_callback_enter(UringApiRing *self) {
    if (break_wait_from_owner_thread(self)) {
        self->owner_callback_depth++;
    }
}

static void owner_callback_leave(UringApiRing *self) {
    if (break_wait_from_owner_thread(self)) {
        assert(self->owner_callback_depth > 0);
        self->owner_callback_depth--;
    }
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

/* Host ring.wait/poll only. serve_completions must not consume the latch:
 * its waiter is woken by the idle park, and a sticky skip would spin.
 * from_sticky, when non-NULL, is 1 if this reap honoured a break_wait latch
 * instead of parking. An empty sticky peek still returns -EAGAIN. */
static int reap_host_cqe(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout,
                         struct io_uring_cqe **cqe_out, int *from_sticky) {
    int skip;
    int ret;

    if (from_sticky != NULL) {
        *from_sticky = 0;
    }
    if (timeout_kind == URING_API_WAIT_PEEK) {
        return reap_one_cqe(self, timeout_kind, timeout, cqe_out);
    }

    pthread_mutex_lock(&self->cqe_mu);
    if (self->cqe_wake_sticky) {
        self->cqe_wake_sticky = 0;
        skip = 1;
    } else {
        self->cqe_waiter_in_enter = 1;
        skip = 0;
    }
    pthread_mutex_unlock(&self->cqe_mu);

    if (skip) {
        if (from_sticky != NULL) {
            *from_sticky = 1;
        }
        ret = io_uring_peek_cqe(&self->ring, cqe_out);
        if (ret == 0 && cqe_out != NULL && *cqe_out != NULL) {
            return 0;
        }
        if (cqe_out != NULL) {
            *cqe_out = NULL;
        }
        return -EAGAIN;
    }

    ret = reap_one_cqe(self, timeout_kind, timeout, cqe_out);

    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_waiter_in_enter = 0;
    pthread_mutex_unlock(&self->cqe_mu);
    return ret;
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

static int append_ready_completion(UringApiRing *ring, UringApiCompletion *completion, int res, unsigned int flags,
                                   unsigned long long leg_index, PyObject **ready) {
    PyObject *result;

    if (package_ready_completion(ring, completion, res, flags, leg_index, &result) < 0) {
        return -1;
    }
    if (!result) {
        return 0;
    }
    /* lazy list: allocate only when the first user-visible completion is ready. */
    if (*ready == NULL) {
        *ready = PyList_New(1);
        if (!*ready) {
            Py_DECREF(result);
            return -1;
        }
        PyList_SET_ITEM(*ready, 0, result);
    } else if (PyList_Append(*ready, result) < 0) {
        Py_DECREF(result);
        return -1;
    } else {
        Py_DECREF(result);
    }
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

/*
 * Wake entry point:
 * - open the host idle park for wait() immediately
 * - best-effort internal NOP when a wait() reaper may be blocked on an empty CQ
 *
 * While completion service workers are active they own CQ reaping, so the NOP is
 * skipped (idle park only) unless force_nop is set — stop_serving needs a NOP to
 * interrupt workers blocked in the kernel wait. When the SQ is full, NOP failure
 * is ignored: a real CQE will arrive soon enough. The idle park never waits on
 * the NOP path. The owner skip returns before the park.
 */
int UringApiRing_break_wait_impl(UringApiRing *self, int force_nop) {
    struct io_uring_sqe *sqe;
    int fatal = 0;
    int want_nop = force_nop;
    int skip_owner = 0;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (ring_check_open(self) < 0) {
        fatal = 1;
    } else {
        skip_owner = self->skip_owner_break_wait;
        if (!force_nop) {
            /* workers already reap; the host parks inside wait() */
            want_nop = !delivery_is_running_locked(self);
        }
    }
    Py_END_CRITICAL_SECTION();

    if (fatal) {
        return -1;
    }

    /* the creating thread is inside its own wait() callback. it is not
     * parked, so the latch below would not end this call. remember the
     * break and let the batch finish. */
    if (!force_nop && break_wait_from_owner_thread(self) && self->owner_callback_depth > 0) {
        self->callback_break = 1;
        return 0;
    }

    /* the owning thread inspects queued work before it parks, so a
     * break_wait from that thread would only force an extra empty wait.
     * skip_owner_break_wait is fixed at init. when it is off, this call
     * must still latch if no waiter is inside yet: a later wait on
     * another thread has to see it. */
    if (!force_nop && skip_owner && break_wait_from_owner_thread(self)) {
        return 0;
    }

    /* host park first: independent of SQ capacity and of the NOP */
    UringApiIdlePark_signal(&self->idle);

    if (!want_nop) {
        /* workers own the kernel queue. wait() sleeps on cqe_cv whether
         * those workers call the callback or package for this thread.
         * the latch sticks if that wait has not parked yet. */
        pthread_mutex_lock(&self->cqe_mu);
        self->marshal_wake = 1;
        pthread_cond_broadcast(&self->cqe_cv);
        pthread_mutex_unlock(&self->cqe_mu);
        return 0;
    }

    /* stop_serving (force_nop) must kick a worker blocked in wait_cqe.
     * a normal sync break_wait only NOPs when the host is already inside
     * io_uring_enter. otherwise the latch makes the next wait/poll return. */
    if (!force_nop) {
        int need_nop;

        pthread_mutex_lock(&self->cqe_mu);
        self->cqe_wake_sticky = 1;
        need_nop = self->cqe_waiter_in_enter;
        pthread_mutex_unlock(&self->cqe_mu);
        if (!need_nop) {
            return 0;
        }
    }

    /* best-effort NOP for wait() reapers; no Completion — tagged wake user_data (…01).
     * SQ full / submit errors ignored (a real CQE will arrive soon enough).
     * an owner NOP counts with submit()/wait(); a worker NOP does not. */
    {
        int from_owner = break_wait_from_owner_thread(self);
        unsigned char saved_kind = 0;

        Py_BEGIN_CRITICAL_SECTION(self);
        if (ring_check_open(self) < 0) {
            PyErr_Clear();
        } else {
            if (!from_owner) {
                saved_kind = ring_submit_kind_push(self, URING_API_SUBMIT_WORKER);
            }
            /* flush_if_full off: make_room decides whether a full SQ
             * enters. a shortfall or a submit error skips the NOP. */
            if (get_sqe_try(self, 0, NULL, &sqe) != 1) {
                PyErr_Clear();
            } else {
                io_uring_prep_nop(sqe);
                io_uring_sqe_set_data64(sqe, URING_API_WAKE_USER_DATA);
                if (ring_flush_pending(self, NULL) < 0) {
                    PyErr_Clear();
                }
            }
            if (!from_owner) {
                ring_submit_kind_pop(self, saved_kind);
            }
        }
        Py_END_CRITICAL_SECTION();
    }

    return 0;
}

PyObject *UringApiRing_break_wait(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    if (UringApiRing_break_wait_impl(self, 0) < 0) {
        return NULL;
    }
    Py_RETURN_NONE;
}

/* Host spans a park that is not inside wait(). True increments,
 * False decrements. wait() nests its own count while workers call the callback. */
PyObject *UringApiRing_note_driver_waiting(UringApiRing *self, PyObject *arg) {
    int delta;

    if (!PyBool_Check(arg)) {
        PyErr_SetString(PyExc_TypeError, "note_driver_waiting() argument must be True or False");
        return NULL;
    }
    delta = (arg == Py_True) ? 1 : -1;
    if (UringApiIdlePark_waiting_add(&self->idle, delta) < 0) {
        PyErr_SetString(PyExc_ValueError, "note_driver_waiting(False) without a matching True");
        return NULL;
    }
    /* depth first, then the sticky bit, so a worker that observes the
     * bit also observes the sleep flag. False does not clear the bit. */
    if (delta > 0) {
        UringApiIdlePark_latch_blocks(&self->idle);
    }
    Py_RETURN_NONE;
}

PyObject *UringApiRing_get_driver_waiting(UringApiRing *self, void *Py_UNUSED(closure)) {
    if (UringApiIdlePark_is_waiting(&self->idle)) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

PyObject *UringApiRing_get_driver_blocks(UringApiRing *self, void *Py_UNUSED(closure)) {
    if (UringApiIdlePark_has_blocked(&self->idle)) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

int UringApiRing_stop_delivery(UringApiRing *self) {
    bool running;

    Py_BEGIN_CRITICAL_SECTION(self);
    running = delivery_is_running_locked(self);
    self->delivery_stop_requested = true;
    Py_END_CRITICAL_SECTION();

    Py_BEGIN_ALLOW_THREADS;
    pthread_mutex_lock(&self->cqe_mu);
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    Py_END_ALLOW_THREADS;

    if (!running) {
        return 0;
    }

    /* force NOP: the unique kernel waiter may be blocked in io_uring_wait_cqe */
    if (UringApiRing_break_wait_impl(self, 1) < 0) {
        return -1;
    }
    return 0;
}

PyObject *UringApiRing_stop_serving(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    if (UringApiRing_stop_delivery(self) < 0) {
        return NULL;
    }
    Py_RETURN_NONE;
}

PyObject *UringApiRing_reset_serving(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    int failed = 0;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (delivery_is_running_locked(self)) {
        PyErr_SetString(PyExc_RuntimeError, "completion service is active");
        failed = 1;
    } else {
        self->delivery_stop_requested = false;
    }
    Py_END_CRITICAL_SECTION();

    if (failed) {
        return NULL;
    }
    Py_RETURN_NONE;
}

static int parse_timeout(PyObject *timeout_obj, struct __kernel_timespec *timeout) {
    double seconds;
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
            Py_RETURN_NONE;
        }
        /* send_all may synthesise -ECANCELED after a partial success CQE.
         * it is not recv_multishot, so no_deliver_multi does not apply. */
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

static int handle_reap_ret(int reap_ret, int eintr_ok) {
    int errnum;

    if (reap_ret >= 0) {
        return 0;
    }
    errnum = normalize_ret_errno(reap_ret);
    if (errnum == EAGAIN || errnum == ETIME || errnum == ETIMEDOUT || (eintr_ok && errnum == EINTR)) {
        return 1;
    }
    errno = errnum;
    PyErr_SetFromErrno(PyExc_OSError);
    return -1;
}

/* 1 = a callback ran or a pull-mode list grew. 0 = nothing user-visible. -1 = error. */
static int apply_ready_cqe(UringApiRing *self, const UringApiStagedCQE *staged, bool deliver,
                           UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback,
                           PyObject **ready_list, int *callback_failed, PyObject **exc_type, PyObject **exc_value,
                           PyObject **exc_tb) {
    int saw = 0;

    if (deliver) {
        PyObject *result = NULL;
        /* snapshot before package. the next-leg fill and the FIFO copy
         * run inside package_ready_completion. the publish below
         * compares against these counts so it sees those SQEs. */
        uint64_t prepared_at_entry = ring_thread_publish_sqes();
        uint64_t internal_at = ring_thread_housekeeping_sqes();

        if (package_ready_completion(self, staged->completion, staged->res, staged->flags, staged->leg_index, &result) <
            0) {
            return -1;
        }
        if (result) {
            saw = 1;
            if (delivery_invoke_one(self, result, c_callback, c_callback_user_data, py_callback) < 0) {
                if (!*callback_failed) {
                    *callback_failed = 1;
                    PyErr_Fetch(exc_type, exc_value, exc_tb);
                } else {
                    PyErr_WriteUnraisable(result);
                }
            }
            Py_DECREF(result);
        }
        /* the send_all completion already copied its FIFO. on a service
         * thread, publish is the one enter. host wait() is not
         * DELIVERING, so publish does not enter. the burst flush after
         * the loop is that enter. */
        if (publish_after_callback(self, prepared_at_entry, internal_at) < 0) {
            if (*callback_failed) {
                PyErr_WriteUnraisable((PyObject *)self);
                return 0;
            }
            return -1;
        }
        return saw;
    }
    {
        Py_ssize_t before = (ready_list != NULL && *ready_list != NULL) ? PyList_GET_SIZE(*ready_list) : 0;

        if (append_ready_completion(self, staged->completion, staged->res, staged->flags, staged->leg_index,
                                    ready_list) < 0) {
            return -1;
        }
        if (ready_list != NULL && *ready_list != NULL && PyList_GET_SIZE(*ready_list) > before) {
            return 1;
        }
    }
    return 0;
}

static int wait_flush_pending_sqes(UringApiRing *self, unsigned char kind);
static int driver_flush_if_prepared(UringApiRing *self, uint64_t prepared_at, uint64_t internal_at);
static int wait_flush_keeping_error(UringApiRing *self, uint64_t prepared_at, uint64_t internal_at);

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

static PyObject *drain_ready_completions(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout,
                                         bool deliver, UringApiCompletionCallback c_callback,
                                         void *c_callback_user_data, PyObject *py_callback) {
    struct io_uring_cqe *cqe = NULL;
    int reap_ret = 0;
    int first = 1;
    int delivered = 0;
    int callback_failed = 0;
    uint64_t harvested = 0;
    PyObject *ready_list = NULL;
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    struct timespec deadline;
    int have_deadline = 0;
    uint64_t prepared_at = 0;
    uint64_t internal_at = 0;

    /* every Ring.wait() that reaches the reap, including an empty return.
     * an internal retry is the same call: it does not count again. */
    ring_note_relaxed(&self->stats.wait_calls, 1);
    self->callback_break = 0;
    if (timeout_kind == URING_API_WAIT_TIMEOUT && timeout != NULL) {
        wait_deadline_from_timeout(&deadline, timeout);
        have_deadline = 1;
    }

    for (;;) {
        int saw_wake = 0;
        int from_sticky = 0;

        delivered = 0;
        callback_failed = 0;
        harvested = 0;
        first = 1;
        cqe = NULL;
        reap_ret = 0;

        Py_BEGIN_ALLOW_THREADS;
        reap_ret = reap_host_cqe(self, timeout_kind, timeout, &cqe, &from_sticky);
        Py_END_ALLOW_THREADS;

        if (handle_reap_ret(reap_ret, 0) < 0) {
            Py_XDECREF(ready_list);
            return NULL;
        }
        if (reap_ret != 0 || !cqe) {
            /* idle, timeout, or a sticky break_wait with nothing queued.
             * not a silent burst: return. retrying would swallow the wake. */
            Py_XDECREF(ready_list);
            return drain_empty_result(deliver);
        }

        /* this burst's handling: callbacks, a send-all leg, a parked fill.
         * the count is the same signal a service thread uses. internal_at
         * is the caller's blind spot: a next leg, or a parked copy. */
        prepared_at = ring_thread_publish_sqes();
        internal_at = ring_thread_housekeeping_sqes();
        if (deliver) {
            owner_callback_enter(self);
        }

        for (;;) {
            UringApiStagedCQE staged;
            int take;

            if (!first) {
                int peek_ret = io_uring_peek_cqe(&self->ring, &cqe);
                if (peek_ret != 0 || !cqe) {
                    break;
                }
            }
            take = consume_cqe(self, cqe, &staged);
            harvested++;
            first = 0;
            if (take == CQE_TAKE_WAKE) {
                saw_wake = 1;
                continue;
            }
            if (take == CQE_TAKE_SKIP) {
                continue;
            }
            {
                int saw = apply_ready_cqe(self, &staged, deliver, c_callback, c_callback_user_data, py_callback,
                                          &ready_list, &callback_failed, &exc_type, &exc_value, &exc_tb);

                if (saw < 0) {
                    /* packaging can queue a copy and then fail. that copy
                     * still belongs to this burst's flush. */
                    if (deliver) {
                        owner_callback_leave(self);
                    }
                    self->callback_break = 0;
                    ring_note_wait_burst(&self->stats.wait_front_events, &self->stats.wait_front_cqes, harvested);
                    (void)wait_flush_keeping_error(self, prepared_at, internal_at);
                    Py_XDECREF(ready_list);
                    Py_XDECREF(exc_type);
                    Py_XDECREF(exc_value);
                    Py_XDECREF(exc_tb);
                    return NULL;
                }
                if (saw > 0) {
                    delivered++;
                }
            }
        }
        if (deliver) {
            owner_callback_leave(self);
        }
        ring_note_wait_burst(&self->stats.wait_front_events, &self->stats.wait_front_cqes, harvested);

        if (callback_failed) {
            /* same flush as the success path. the callback error stays
             * the one wait() raises. */
            self->callback_break = 0;
            Py_XDECREF(ready_list);
            PyErr_Restore(exc_type, exc_value, exc_tb);
            (void)wait_flush_keeping_error(self, prepared_at, internal_at);
            return NULL;
        }
        /* submit what this burst filled. the send-all completion already
         * copied its FIFO. the publish count is the gate: a plain ring moves it for a
         * waitable SQE, SQPOLL also for a direct nowait. a burst that
         * prepared nothing does not enter. peek returns after this, so a
         * leg filled here is not left for the next wait(). */
        if (driver_flush_if_prepared(self, prepared_at, internal_at) < 0) {
            self->callback_break = 0;
            Py_XDECREF(ready_list);
            return NULL;
        }
        /* a callback does not end the wait. park again unless this was a
         * peek, a break_wait (wake NOP, sticky latch, or break_wait from
         * this thread during the callback), or pull mode with something
         * to return. a timed wait keeps the original deadline. pull mode
         * with nothing user-visible reparks only when the next enter can
         * publish, or when this burst filled housekeeping. */
        {
            int callback_break = self->callback_break;
            int repark = 0;

            self->callback_break = 0;
            if (timeout_kind != URING_API_WAIT_PEEK && !saw_wake && !from_sticky && !callback_break) {
                if (deliver) {
                    repark = 1;
                } else if (delivered == 0 && (ring_policy_before_reap(self) ||
                                              ring_thread_housekeeping_sqes() != internal_at)) {
                    repark = 1;
                }
            }
            if (repark) {
                if (have_deadline && !wait_timeout_remaining(timeout, &deadline)) {
                    Py_XDECREF(ready_list);
                    return drain_empty_result(deliver);
                }
                continue;
            }
        }
        break;
    }
    if (deliver) {
        Py_RETURN_NONE;
    }
    if (ready_list) {
        return ready_list;
    }
    return PyList_New(0);
}

/* 1 when this before-wait flush should call io_uring_submit. a normal
 * ring does that for a waitable queue. SQPOLL always does. liburing's
 * submit copies the tail when its userspace head is behind, and an
 * empty publish does not enter. */
static int wait_flush_should_publish(UringApiRing *self) {
    if (self->submission_policy.callback_submit == URING_API_CALLBACK_SUBMIT_END_OF_TURN) {
        return 1;
    }
    return self->sq_waitable;
}

/*
 * Flush prepared SQEs so lazy-queued ops can complete.
 * Skipped unless this thread's before_reap policy flag is set.
 * A normal ring also skips when sq_waitable is clear. A direct close,
 * shutdown, or poll_remove does not set it, and neither does a nowait
 * cancel of a recv_multishot with no_deliver_multi. Any other cancel
 * does. A nowait op copied out of a conflict FIFO
 * does too. Those non-waitable SQEs stay queued until submit() or a
 * later waitable SQE. SQPOLL publishes them here, before the wait blocks.
 * ring_flush_pending skips io_uring_enter when the SQ is empty.
 */
static int wait_flush_pending_sqes(UringApiRing *self, unsigned char kind) {
    unsigned char saved_kind;
    int ret = 0;

    if (!ring_policy_before_reap(self)) {
        /* policy off: leave pending SQEs for submit() */
        return 0;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    /* main: before the first reap. worker: serve_completions harvest
     * only. poll() does not call this. the post-burst count flush is
     * driver_flush_if_prepared. */
    saved_kind = ring_submit_kind_push(self, kind);
    if (ring_check_open(self) < 0) {
        ret = -1;
    } else if (wait_flush_should_publish(self) && ring_flush_pending(self, NULL) < 0) {
        ret = -1;
    }
    ring_submit_kind_pop(self, saved_kind);
    Py_END_CRITICAL_SECTION();
    return ret;
}

/* Driver handled a burst. prepared_at is the publish count from before that
 * handling. The send-all completion already copied its FIFO. Submit when
 * the publish count moved. A plain ring moves it for a waitable SQE.
 * SQPOLL also moves it for a direct nowait. Housekeeping filled in the
 * burst still publishes when auto_submit is off. An empty burst does not
 * enter. Does not use the service-waiter role or the host-asleep latch.
 * 0 if nothing was required, -1 on error. */
static int driver_flush_if_prepared(UringApiRing *self, uint64_t prepared_at, uint64_t internal_at) {
    unsigned char saved_kind;
    int ret = 0;
    int end_of_turn = self->submission_policy.callback_submit == URING_API_CALLBACK_SUBMIT_END_OF_TURN;

    /* before_reap is the non-SQPOLL post-burst flush. END_OF_TURN is the
     * SQPOLL one, and it also runs when before_reap is on. auto_submit
     * off skips both. housekeeping still publishes the whole tail,
     * including an application SQE already queued. */
    if (!ring_policy_before_reap(self) && !end_of_turn) {
        Py_BEGIN_CRITICAL_SECTION(self);
        if (ring_check_open(self) < 0) {
            ret = -1;
        } else {
            ret = ring_flush_internal_since(self, internal_at);
        }
        Py_END_CRITICAL_SECTION();
        return ret;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    saved_kind = ring_submit_kind_push(self, URING_API_SUBMIT_MAIN);
    if (ring_check_open(self) < 0) {
        ret = -1;
    } else if (ring_thread_publish_sqes() != prepared_at) {
        ret = ring_flush_pending(self, NULL);
    }
    ring_submit_kind_pop(self, saved_kind);
    Py_END_CRITICAL_SECTION();
    return ret;
}

/* Burst flush while wait() is already failing. A flush error is
 * unraisable so the callback or packaging error stays the result.
 * -1 when an error is set on return. */
static int wait_flush_keeping_error(UringApiRing *self, uint64_t prepared_at, uint64_t internal_at) {
    PyObject *err_type = NULL;
    PyObject *err_value = NULL;
    PyObject *err_tb = NULL;
    int had;

    had = PyErr_Occurred() != NULL;
    if (had) {
        PyErr_Fetch(&err_type, &err_value, &err_tb);
    }
    if (driver_flush_if_prepared(self, prepared_at, internal_at) < 0) {
        if (had) {
            PyErr_WriteUnraisable((PyObject *)self);
        } else {
            return -1;
        }
    }
    if (had) {
        PyErr_Restore(err_type, err_value, err_tb);
        return -1;
    }
    return 0;
}

/*
 * Wait order (lazy submit):
 *  1. If auto_submit is on and sq_waitable is set, flush prepared SQEs
 *     (no-op if the SQ is empty or nothing waitable is queued). A setup
 *     flag that forbids that enter is OSError. SQPOLL calls
 *     io_uring_submit here, including for a direct nowait, before the
 *     wait blocks. Liburing copies the tail when its head is behind. A
 *     cancel is waitable unless it is nowait and the target is a
 *     recv_multishot with no_deliver_multi. Callers need not
 *     ring.submit() first for that work. If auto_submit is off, caller
 *     prepares stay unpublished unless housekeeping publishes a tail
 *     they are already on. A send-all next leg, or a copy off a per-fd
 *     FIFO, is still published.
 *  2. Drain with the caller's timeout (blocking / timed / peek). liburing's
 *     wait_cqe peeks the CQ before entering the kernel when CQEs are ready.
 *  3. After handling a burst, submit if this thread's publish count moved
 *     since the snapshot taken before that handling. Drain parks first.
 *     A plain ring moves the count for a waitable SQE. SQPOLL also moves
 *     it for a direct nowait. A burst that prepared nothing does not enter.
 *     A blocking or timed wait that delivered nothing, and was not a
 *     break_wait, parks again with the time still left. A peek returns
 *     after step 3's flush. There is no further flush on the way out.
 */
PyObject *UringApiRing_wait_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    PyObject *ready;
    bool deliver;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    if (receive_wait_begin(self) < 0) {
        return NULL;
    }

    /* one sample for this wait: kernel wait can drop the GIL, and Ring.callback
     * may change while receive_state is WAITING. */
    deliver = delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);

    if (wait_flush_pending_sqes(self, URING_API_SUBMIT_MAIN) < 0) {
        receive_wait_end(self);
        Py_XDECREF(py_callback);
        return NULL;
    }

    ready =
        drain_ready_completions(self, timeout_kind, timeout, deliver, c_callback, c_callback_user_data, py_callback);
    Py_XDECREF(py_callback);
    if (!ready) {
        receive_wait_end(self);
        return NULL;
    }

    receive_wait_end(self);
    return ready;
}

static bool delivery_should_stop(UringApiRing *self) {
    bool stop;

    Py_BEGIN_CRITICAL_SECTION(self);
    stop = self->delivery_stop_requested || self->receive_state != URING_API_RECEIVE_DELIVERING || !self->initialized;
    Py_END_CRITICAL_SECTION();
    return stop;
}

static bool delivery_snapshot(UringApiRing *self, UringApiCompletionCallback *c_callback, void **c_callback_user_data,
                              PyObject **py_callback) {
    Py_BEGIN_CRITICAL_SECTION(self);
    *c_callback = self->c_delivery_callback;
    *c_callback_user_data = self->c_delivery_callback_user_data;
    if (*c_callback) {
        *py_callback = NULL;
    } else {
        *py_callback = Py_XNewRef(self->delivery_callback);
    }
    Py_END_CRITICAL_SECTION();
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

    Py_BEGIN_CRITICAL_SECTION(self);
    handler = self->delivery_exception_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    Py_END_CRITICAL_SECTION();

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

static int delivery_invoke_one(UringApiRing *self, PyObject *completion, UringApiCompletionCallback c_callback,
                               void *c_callback_user_data, PyObject *py_callback) {
    /* before the callback: a free-threaded waiter resumes inside it and
     * releases the memoryview while this delivery ref is still live. */
    UringApiCompletion_release_buffer_before_callback((UringApiCompletion *)completion);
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

    PyObject *call_result = PyObject_CallOneArg(py_callback, completion);
    if (!call_result) {
        if (delivery_report_callback_error(self, completion) < 0) {
            return -1;
        }
        return 0;
    }
    Py_DECREF(call_result);
    return 0;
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

    Py_BEGIN_CRITICAL_SECTION(self);
    handler = self->delivery_exception_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    Py_END_CRITICAL_SECTION();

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

    Py_BEGIN_CRITICAL_SECTION(self);
    handler = self->nowait_error_handler;
    if (handler) {
        Py_INCREF(handler);
    }
    Py_END_CRITICAL_SECTION();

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

/* Drain returns None when this wait snapshotted a callback (already delivered,
 * or empty). A list is always pull-mode. Do not re-read Ring.callback here. */
PyObject *UringApiRing_wait_finish_with_optional_delivery(UringApiRing *self, PyObject *ready) {
    if (!ready) {
        return NULL;
    }
    if (ready != Py_None) {
        return ready;
    }
    Py_DECREF(ready);
    /* the burst flush already published SQEs this thread prepared.
     * pull-mode wait() returns the list above. */
    Py_RETURN_NONE;
}

enum {
    CQE_CLAIM_TAKE = 1,
    CQE_CLAIM_WAIT = 2,
    CQE_CLAIM_STOP = 3,
};

static int deliver_staged_one(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data,
                              PyObject *py_callback) {
    PyObject *result = NULL;

    if (package_ready_completion(self, staged->completion, staged->res, staged->flags, staged->leg_index, &result) <
        0) {
        return -1;
    }
    if (!result) {
        return 0;
    }
    if (delivery_invoke_one(self, result, c_callback, c_callback_user_data, py_callback) < 0) {
        Py_DECREF(result);
        return -1;
    }
    Py_DECREF(result);
    return 0;
}

/* One publish when ring_should_we_submit is true. prepared_at_entry is
 * the policy count from before the callback, a next leg filled on this
 * thread, and a parked fill after it. WHEN_WAITER_HELD needs a waitable
 * SQE and the unique waiter. END_OF_TURN needs any SQE this thread kept,
 * including a direct nowait. A non-waitable already in that queue rides
 * the same publish. Host wait() is WAITING, not DELIVERING, and keeps
 * its own flush.
 * Caller does not hold the ring CS. An error already set is kept; a
 * submit error beside it is unraisable. */
static int publish_after_callback(UringApiRing *self, uint64_t prepared_at_entry, uint64_t internal_at) {
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    int had;
    int ret = 0;

    had = PyErr_Occurred() != NULL;
    if (had) {
        PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->receive_state == URING_API_RECEIVE_DELIVERING) {
        /* auto_submit on keeps the waiter rule, including a refusal.
         * off: only housekeeping publishes, and the whole tail goes
         * with it. */
        if (ring_should_we_submit(self, prepared_at_entry)) {
            ret = ring_publish_if_waiter_active(self, prepared_at_entry);
        } else if (!ring_policy_callback_sqes(self)) {
            ret = ring_flush_internal_since(self, internal_at);
        }
    }
    Py_END_CRITICAL_SECTION();
    if (had) {
        if (ret < 0) {
            PyErr_WriteUnraisable((PyObject *)self);
        }
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }
    return ret;
}

/* Packaged completions for wait(). A Python list shared with the worker
 * would need this same lock on every append, and the owner could not walk
 * it on a free-threaded build while a worker resizes it. The owner builds
 * the list it returns after detaching this fifo. */

static int marshal_fifo_grow_locked(UringApiRing *self) {
    size_t new_cap = self->marshal_cap ? self->marshal_cap * 2 : 4;
    PyObject **items = PyMem_Malloc(new_cap * sizeof(*items));
    size_t i;

    if (!items) {
        return -1;
    }
    for (i = 0; i < self->marshal_count; i++) {
        items[i] = self->marshal_items[(self->marshal_head + i) % self->marshal_cap];
    }
    PyMem_Free(self->marshal_items);
    self->marshal_items = items;
    self->marshal_head = 0;
    self->marshal_cap = new_cap;
    return 0;
}

static int marshal_push(UringApiRing *self, PyObject *result) {
    pthread_mutex_lock(&self->cqe_mu);
    if (self->marshal_count == self->marshal_cap && marshal_fifo_grow_locked(self) < 0) {
        pthread_mutex_unlock(&self->cqe_mu);
        PyErr_NoMemory();
        return -1;
    }
    self->marshal_items[(self->marshal_head + self->marshal_count) % self->marshal_cap] = result;
    self->marshal_count++;
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    return 0;
}

void marshal_fifo_clear(UringApiRing *self) {
    PyObject **items;
    size_t head;
    size_t count;
    size_t cap;
    size_t i;

    pthread_mutex_lock(&self->cqe_mu);
    items = self->marshal_items;
    head = self->marshal_head;
    count = self->marshal_count;
    cap = self->marshal_cap;
    self->marshal_items = NULL;
    self->marshal_head = 0;
    self->marshal_count = 0;
    self->marshal_cap = 0;
    self->marshal_wake = 0;
    pthread_mutex_unlock(&self->cqe_mu);
    if (!items) {
        return;
    }
    for (i = 0; i < count; i++) {
        Py_DECREF(items[(head + i) % cap]);
    }
    PyMem_Free(items);
}

int marshal_fifo_traverse(UringApiRing *self, visitproc visit, void *arg) {
    PyObject **copy;
    size_t count;
    size_t i;
    int ret = 0;

    pthread_mutex_lock(&self->cqe_mu);
    count = self->marshal_count;
    if (count == 0) {
        pthread_mutex_unlock(&self->cqe_mu);
        return 0;
    }
    copy = PyMem_Malloc(count * sizeof(*copy));
    if (!copy) {
        pthread_mutex_unlock(&self->cqe_mu);
        return 0;
    }
    for (i = 0; i < count; i++) {
        copy[i] = self->marshal_items[(self->marshal_head + i) % self->marshal_cap];
        Py_INCREF(copy[i]);
    }
    pthread_mutex_unlock(&self->cqe_mu);
    for (i = 0; i < count; i++) {
        if (ret == 0) {
            ret = visit(copy[i], arg);
        }
        Py_DECREF(copy[i]);
    }
    PyMem_Free(copy);
    return ret;
}

/* Package on this worker, queue the object for wait(), then publish SQEs
 * this package filled. The callback, when there is one, runs on the waiter. */
static int marshal_staged_one(UringApiRing *self, const UringApiStagedCQE *staged) {
    PyObject *result = NULL;
    uint64_t prepared_at_entry = ring_thread_publish_sqes();
    uint64_t internal_at = ring_thread_housekeeping_sqes();
    int failed = 0;

    if (package_ready_completion(self, staged->completion, staged->res, staged->flags, staged->leg_index, &result) <
        0) {
        failed = 1;
    } else if (result && marshal_push(self, result) < 0) {
        Py_DECREF(result);
        failed = 1;
    }
    if (publish_after_callback(self, prepared_at_entry, internal_at) < 0) {
        failed = 1;
    }
    return failed ? -1 : 0;
}

/* One copied CQE: package, callback, then publish. The send_all
 * completion copies its FIFO inside package. invoke_on_worker is 0 when
 * the object is queued for the thread in wait() instead. */
static int process_staged_cqe(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data,
                              PyObject *py_callback, int invoke_on_worker) {
    uint64_t prepared_at_entry;
    uint64_t internal_at;
    int failed = 0;

    if (!invoke_on_worker) {
        return marshal_staged_one(self, staged);
    }
    /* before deliver: package may fill a next leg and copy the FIFO.
     * the callback runs after that. all of those are this thread. */
    prepared_at_entry = ring_thread_publish_sqes();
    internal_at = ring_thread_housekeeping_sqes();

    if (deliver_staged_one(self, staged, c_callback, c_callback_user_data, py_callback) < 0) {
        failed = 1;
    }
    /* one enter for this handler. the snapshot is from before the
     * callback and the parked fill, so both show up on the thread
     * count. publish keeps a fill or callback error and still enters.
     * auto_submit off still publishes housekeeping this fill or the
     * callback noted, and an application SQE already on that tail. */
    if (publish_after_callback(self, prepared_at_entry, internal_at) < 0) {
        failed = 1;
    }
    return failed ? -1 : 0;
}

/* GIL released. TAKE fills *item; WAIT means this thread is the unique kernel waiter. */
static int cqe_queue_claim(UringApiRing *self, UringApiStagedCQE *item) {
    int result;

    pthread_mutex_lock(&self->cqe_mu);
    for (;;) {
        if (cqe_fifo_pop(&self->cqe_queue, item)) {
            result = CQE_CLAIM_TAKE;
            break;
        }
        if (self->delivery_stop_requested) {
            result = CQE_CLAIM_STOP;
            break;
        }
        if (!self->cqe_waiting) {
            self->cqe_waiting = 1;
            result = CQE_CLAIM_WAIT;
            break;
        }
        pthread_cond_wait(&self->cqe_cv, &self->cqe_mu);
    }
    pthread_mutex_unlock(&self->cqe_mu);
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

static unsigned delivery_worker_count(UringApiRing *self) {
    unsigned n;

    Py_BEGIN_CRITICAL_SECTION(self);
    n = self->delivery_active_workers;
    Py_END_CRITICAL_SECTION();
    return n;
}

static int finish_leftover_cqes(UringApiRing *self, UringApiCqeFifo *fifo, UringApiCompletionCallback c_callback,
                                void *c_callback_user_data, PyObject *py_callback, int invoke_on_worker,
                                int already_failed) {
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    UringApiStagedCQE item;
    int first_fail = 0;

    if (already_failed) {
        PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
    }
    while (cqe_fifo_pop(fifo, &item)) {
        if (process_staged_cqe(self, &item, c_callback, c_callback_user_data, py_callback, invoke_on_worker) < 0) {
            if (already_failed || first_fail) {
                PyErr_WriteUnraisable(py_callback != NULL ? py_callback : (PyObject *)self);
            } else {
                first_fail = 1;
                PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
            }
        }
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

static int waiter_consume_burst(UringApiRing *self, struct io_uring_cqe *first, UringApiCompletionCallback c_callback,
                                void *c_callback_user_data, PyObject *py_callback, int invoke_on_worker,
                                int *join_take) {
    unsigned n = delivery_worker_count(self);
    int first_cqe = 1;
    int pushed = 0;
    int callback_failed = 0;
    struct io_uring_cqe *cqe = first;
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;

    uint64_t harvested = 0;

    *join_take = 0;
    for (;;) {
        UringApiStagedCQE staged;
        int take;

        if (n > 1 && cqe_queue_reserve(self) < 0) {
            ring_note_wait_burst(&self->stats.wait_back_events, &self->stats.wait_back_cqes, harvested);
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
        if (n <= 1) {
            int handled;

            if (!invoke_on_worker) {
                handled = marshal_staged_one(self, &staged);
            } else {
                handled = apply_ready_cqe(self, &staged, 1, c_callback, c_callback_user_data, py_callback, NULL,
                                          &callback_failed, &exc_type, &exc_value, &exc_tb);
            }
            if (handled < 0) {
                ring_note_wait_burst(&self->stats.wait_back_events, &self->stats.wait_back_cqes, harvested);
                Py_XDECREF(exc_type);
                Py_XDECREF(exc_value);
                Py_XDECREF(exc_tb);
                return -1;
            }
            if (delivery_should_stop(self) && !callback_failed) {
                break;
            }
        } else if (cqe_queue_push(self, &staged) < 0) {
            ring_note_wait_burst(&self->stats.wait_back_events, &self->stats.wait_back_cqes, harvested);
            PyErr_NoMemory();
            return -1;
        } else {
            pushed = 1;
        }
    }
    ring_note_wait_burst(&self->stats.wait_back_events, &self->stats.wait_back_cqes, harvested);
    if (callback_failed) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }
    if (n > 1 && pushed) {
        *join_take = 1;
    }
    return 0;
}

PyObject *UringApiRing_serve_completions(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    bool failed = false;
    bool wait_failed = false;
    int invoke_on_worker = 0;

    if (ring_check_open(self) < 0) {
        return NULL;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = true;
    } else if (self->receive_state != URING_API_RECEIVE_IDLE && self->receive_state != URING_API_RECEIVE_DELIVERING) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = true;
    } else {
        /* no callback, or deliver_on_worker false: package here and let
         * wait() deliver. the park loop stays this one. inline wait() has
         * a timeout and a silent-CQE retry, and this loop has the claim. */
        self->receive_state = URING_API_RECEIVE_DELIVERING;
        self->delivery_active_workers++;
        atomic_store_explicit(&self->marshal_workers, self->delivery_active_workers, memory_order_release);
        invoke_on_worker =
            self->deliver_on_worker && (self->delivery_callback != NULL || self->c_delivery_callback != NULL);
    }
    Py_END_CRITICAL_SECTION();

    if (failed) {
        return NULL;
    }

    if (invoke_on_worker) {
        (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);
    }

    while (!wait_failed) {
        UringApiStagedCQE item;
        int claim;

        Py_BEGIN_ALLOW_THREADS;
        claim = cqe_queue_claim(self, &item);
        Py_END_ALLOW_THREADS;

        if (claim == CQE_CLAIM_STOP) {
            break;
        }
        if (claim == CQE_CLAIM_TAKE) {
            if (process_staged_cqe(self, &item, c_callback, c_callback_user_data, py_callback, invoke_on_worker) < 0) {
                wait_failed = true;
                break;
            }
            /* prepare() stays lazy. process_staged_cqe submits once after
             * the callback when the callback-sqe policy says to. That
             * decision is the cared count. */
            continue;
        }

        for (;;) {
            struct io_uring_cqe *cqe = NULL;
            int reap_ret = 0;
            int join_take = 0;
            int reap_idle;

            if (delivery_should_stop(self)) {
                break;
            }
            /* unique waiter flushes before harvest when this thread's
             * before_reap policy flag is set. TAKE never submits. */
            if (ring_policy_before_reap(self)) {
                if (wait_flush_pending_sqes(self, URING_API_SUBMIT_WORKER) < 0) {
                    wait_failed = true;
                    break;
                }
            }
            Py_BEGIN_ALLOW_THREADS;
            reap_ret = reap_one_cqe(self, URING_API_WAIT_BLOCKING, NULL, &cqe);
            Py_END_ALLOW_THREADS;
            reap_idle = handle_reap_ret(reap_ret, 1);
            if (reap_idle < 0) {
                wait_failed = true;
                break;
            }
            if (reap_idle || !cqe) {
                if (delivery_should_stop(self)) {
                    break;
                }
                continue;
            }
            if (waiter_consume_burst(self, cqe, c_callback, c_callback_user_data, py_callback, invoke_on_worker,
                                     &join_take) < 0) {
                wait_failed = true;
                break;
            }
            if (join_take) {
                break;
            }
        }
        Py_BEGIN_ALLOW_THREADS;
        cqe_waiter_release(self);
        Py_END_ALLOW_THREADS;
        if (wait_failed) {
            break;
        }
    }

    Py_BEGIN_ALLOW_THREADS;
    cqe_queue_wake(self);
    Py_END_ALLOW_THREADS;
    if (delivery_worker_count(self) <= 1) {
        UringApiCqeFifo leftover = {NULL, 0, 0, 0};

        Py_BEGIN_ALLOW_THREADS;
        cqe_queue_take_all(self, &leftover);
        Py_END_ALLOW_THREADS;
        if (finish_leftover_cqes(self, &leftover, c_callback, c_callback_user_data, py_callback, invoke_on_worker,
                                 wait_failed) < 0) {
            wait_failed = true;
        }
    }

    Py_XDECREF(py_callback);
    delivery_mark_exited(self);
    /* after the worker count hits zero. a host blocked in wait() reads
     * that count under cqe_mu and must not miss the wake. */
    Py_BEGIN_ALLOW_THREADS;
    pthread_mutex_lock(&self->cqe_mu);
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    Py_END_ALLOW_THREADS;
    if (wait_failed) {
        return NULL;
    }
    Py_RETURN_NONE;
}

int UringApiRing_set_c_callback_impl(UringApiRing *self, UringApiCompletionCallback callback, void *user_data) {
    int ret = 0;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (delivery_is_running_locked(self)) {
        PyErr_SetString(PyExc_RuntimeError, "cannot change callback while completion service is active");
        ret = -1;
    } else {
        self->c_delivery_callback = callback;
        self->c_delivery_callback_user_data = callback ? user_data : NULL;
    }
    Py_END_CRITICAL_SECTION();
    return ret;
}

/* 100ms. an idle packaged wait is not a poll loop. PyErr_CheckSignals()
 * still runs, so a handler that sets an exception ends the wait. the
 * queue stays on the condvar. */
#define URING_API_MARSHAL_SIGNAL_SLICE_NS 100000000L

/* 1 if *deadline is due, 0 if time remains, -1 if the clock fails. */
static int timespec_reached(const struct timespec *deadline) {
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        return -1;
    }
    if (now.tv_sec > deadline->tv_sec || (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec)) {
        return 1;
    }
    return 0;
}

/* Next cond wait. 1 if the caller deadline is already due. 0 and *slice is
 * the sooner of that deadline and now+100ms, or now+100ms when there is no
 * deadline. -1 if the clock fails. */
static int marshal_signal_slice(struct timespec *slice, const struct timespec *deadline, int have_deadline) {
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        return -1;
    }
    if (have_deadline &&
        (now.tv_sec > deadline->tv_sec || (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec))) {
        return 1;
    }
    slice->tv_sec = now.tv_sec;
    slice->tv_nsec = now.tv_nsec + URING_API_MARSHAL_SIGNAL_SLICE_NS;
    if (slice->tv_nsec >= 1000000000L) {
        slice->tv_sec++;
        slice->tv_nsec -= 1000000000L;
    }
    if (have_deadline && (slice->tv_sec > deadline->tv_sec ||
                          (slice->tv_sec == deadline->tv_sec && slice->tv_nsec > deadline->tv_nsec))) {
        *slice = *deadline;
    }
    return 0;
}

/* Caller holds cqe_mu. Detaches every packaged completion. 1 when there
 * was one, 0 when the fifo was empty. */
static int marshal_detach(UringApiRing *self, PyObject ***items, size_t *head, size_t *count, size_t *cap) {
    if (self->marshal_count == 0) {
        return 0;
    }
    *items = self->marshal_items;
    *head = self->marshal_head;
    *count = self->marshal_count;
    *cap = self->marshal_cap;
    self->marshal_items = NULL;
    self->marshal_head = 0;
    self->marshal_count = 0;
    self->marshal_cap = 0;
    return 1;
}

static PyObject *marshal_list_from_detached(PyObject **items, size_t head, size_t count, size_t cap) {
    PyObject *list = PyList_New((Py_ssize_t)count);
    size_t i;

    if (!list) {
        for (i = 0; i < count; i++) {
            Py_DECREF(items[(head + i) % cap]);
        }
        PyMem_Free(items);
        return NULL;
    }
    for (i = 0; i < count; i++) {
        PyList_SET_ITEM(list, (Py_ssize_t)i, items[(head + i) % cap]);
    }
    PyMem_Free(items);
    return list;
}

/* 1 and the error is cleared when wait() lost the race with a service
 * that does not invoke on the worker. 0 leaves the error as it was. */
static int take_service_active_error(void) {
    PyObject *type = NULL;
    PyObject *value = NULL;
    PyObject *tb = NULL;
    PyObject *text = NULL;
    int match = 0;

    if (!PyErr_ExceptionMatches(PyExc_RuntimeError)) {
        return 0;
    }
    PyErr_Fetch(&type, &value, &tb);
    if (value) {
        text = PyObject_Str(value);
        if (text && PyUnicode_CompareWithASCIIString(text, "completion service is active") == 0) {
            match = 1;
        }
    }
    Py_XDECREF(text);
    if (!match) {
        PyErr_Restore(type, value, tb);
        return 0;
    }
    Py_DECREF(type);
    Py_XDECREF(value);
    Py_XDECREF(tb);
    return 1;
}

enum {
    WAIT_ROUTE_REAP = 0,
    WAIT_ROUTE_SERVE = 1,
};

/* REAP when this thread should enter the kernel. SERVE when workers
 * own the CQ, or a packaged fifo is still queued. Both worker modes
 * use that one wait. */
static int wait_route(UringApiRing *self) {
    int service;
    int pending;

    Py_BEGIN_CRITICAL_SECTION(self);
    service = self->receive_state == URING_API_RECEIVE_DELIVERING;
    Py_END_CRITICAL_SECTION();
    if (service) {
        return WAIT_ROUTE_SERVE;
    }
    pthread_mutex_lock(&self->cqe_mu);
    pending = self->marshal_count > 0;
    pthread_mutex_unlock(&self->cqe_mu);
    if (pending) {
        return WAIT_ROUTE_SERVE;
    }
    return WAIT_ROUTE_REAP;
}

/* Publish the whole queue. This is the host turn while workers own the
 * CQ: a plain ring's before-reap flush would leave a nowait-only queue
 * unpublished, and the host will not enter again until the next wait.
 * auto_submit off leaves the queue for submit(). */
static int wait_flush_host_turn(UringApiRing *self) {
    unsigned char saved_kind;
    int ret = 0;

    if (!ring_policy_before_reap(self)) {
        return 0;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    saved_kind = ring_submit_kind_push(self, URING_API_SUBMIT_MAIN);
    if (ring_check_open(self) < 0) {
        ret = -1;
    } else if (ring_flush_pending(self, NULL) < 0) {
        ret = -1;
    }
    ring_submit_kind_pop(self, saved_kind);
    Py_END_CRITICAL_SECTION();
    return ret;
}

static void marshal_wait_end(UringApiRing *self) {
    pthread_mutex_lock(&self->cqe_mu);
    self->marshal_waiting = 0;
    pthread_mutex_unlock(&self->cqe_mu);
    self->callback_break = 0;
}

/* Drop the host-blocked span. marked is set only when this wait found
 * workers calling the callback and the timeout was not a peek. */
static void serve_wait_leave(UringApiRing *self, int marked) {
    if (marked && UringApiIdlePark_waiting_add(&self->idle, -1) < 0) {
        assert(0);
    }
}

/* Workers own the CQ, or a fifo is still queued. Publish, deliver what
 * they queued for this thread, then park on cqe_cv. A callback here
 * does not end the wait. When workers call the callback, nothing is
 * queued, so the same park waits until break_wait, the deadline, or
 * the workers leave. That span is driver_waiting. No callback returns
 * the list after one batch. The cond wait is sliced so
 * PyErr_CheckSignals() can raise. */
static PyObject *wait_while_workers_serve(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    int deliver;
    struct timespec deadline;
    int have_deadline = 0;
    int marked = 0;
    int service;
    int invoke;

    Py_BEGIN_CRITICAL_SECTION(self);
    service = self->receive_state == URING_API_RECEIVE_DELIVERING;
    invoke =
        service && self->deliver_on_worker && (self->delivery_callback != NULL || self->c_delivery_callback != NULL);
    Py_END_CRITICAL_SECTION();
    /* depth covers the flush, so a worker sees the host blocked
     * before this thread parks. a peek does not latch. packaged
     * delivery does not use this span. */
    if (invoke && timeout_kind != URING_API_WAIT_PEEK) {
        if (UringApiIdlePark_waiting_add(&self->idle, 1) < 0) {
            assert(0);
        }
        UringApiIdlePark_latch_blocks(&self->idle);
        marked = 1;
    }
    deliver = delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);
    /* workers calling the callback will not enter again until the next
     * wait, so publish the whole tail. a plain ring's before-reap flush
     * would leave a nowait-only queue unpublished. packaging, and a
     * leftover fifo with the service already idle, use that flush. */
    if (invoke) {
        if (wait_flush_host_turn(self) < 0) {
            serve_wait_leave(self, marked);
            Py_XDECREF(py_callback);
            return NULL;
        }
    } else if (wait_flush_pending_sqes(self, URING_API_SUBMIT_MAIN) < 0) {
        serve_wait_leave(self, marked);
        Py_XDECREF(py_callback);
        return NULL;
    }
    if (timeout_kind == URING_API_WAIT_TIMEOUT && timeout != NULL) {
        wait_deadline_from_timeout(&deadline, timeout);
        have_deadline = 1;
    }

    pthread_mutex_lock(&self->cqe_mu);
    if (self->marshal_waiting) {
        pthread_mutex_unlock(&self->cqe_mu);
        serve_wait_leave(self, marked);
        Py_XDECREF(py_callback);
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        return NULL;
    }
    self->marshal_waiting = 1;
    self->callback_break = 0;
    for (;;) {
        PyObject **detached = NULL;
        PyObject *ready = NULL;
        size_t head = 0;
        size_t count = 0;
        size_t cap = 0;
        int clock_failed = 0;
        int woke = 0;
        int interrupted = 0;
        int unlocked = 0;

        for (;;) {
            if (marshal_detach(self, &detached, &head, &count, &cap)) {
                if (timeout_kind != URING_API_WAIT_PEEK && self->marshal_wake) {
                    woke = 1;
                    self->marshal_wake = 0;
                }
                break;
            }
            if (timeout_kind != URING_API_WAIT_PEEK && self->marshal_wake) {
                self->marshal_wake = 0;
                woke = 1;
                break;
            }
            if (timeout_kind == URING_API_WAIT_PEEK) {
                break;
            }
            if (atomic_load_explicit(&self->marshal_workers, memory_order_acquire) == 0) {
                break;
            }
            {
                struct timespec slice;
                int slice_ret;

                slice_ret = marshal_signal_slice(&slice, &deadline, have_deadline);
                if (slice_ret < 0) {
                    clock_failed = 1;
                    break;
                }
                if (slice_ret > 0) {
                    break;
                }
                Py_BEGIN_ALLOW_THREADS;
                pthread_cond_timedwait(&self->cqe_cv, &self->cqe_mu, &slice);
                /* unlock before the GIL comes back. a worker callback
                 * can be in break_wait, which holds the GIL and locks
                 * this mutex. the reverse order deadlocks. */
                pthread_mutex_unlock(&self->cqe_mu);
                Py_END_ALLOW_THREADS;
                if (PyErr_CheckSignals() < 0) {
                    interrupted = 1;
                    unlocked = 1;
                    break;
                }
                /* GIL is already held. lock after it, same order as
                 * break_wait. locking inside ALLOW_THREADS would take
                 * the GIL back while this mutex is held. */
                pthread_mutex_lock(&self->cqe_mu);
                continue;
            }
        }
        if (!unlocked) {
            pthread_mutex_unlock(&self->cqe_mu);
        }

        if (interrupted) {
            marshal_wait_end(self);
            serve_wait_leave(self, marked);
            Py_XDECREF(py_callback);
            return NULL;
        }
        if (clock_failed) {
            marshal_wait_end(self);
            serve_wait_leave(self, marked);
            Py_XDECREF(py_callback);
            PyErr_SetFromErrno(PyExc_OSError);
            return NULL;
        }
        if (detached) {
            ready = marshal_list_from_detached(detached, head, count, cap);
            if (!ready) {
                marshal_wait_end(self);
                serve_wait_leave(self, marked);
                Py_XDECREF(py_callback);
                return NULL;
            }
        }
        if (!ready) {
            marshal_wait_end(self);
            serve_wait_leave(self, marked);
            Py_XDECREF(py_callback);
            return drain_empty_result(deliver);
        }
        if (!deliver) {
            marshal_wait_end(self);
            serve_wait_leave(self, marked);
            Py_XDECREF(py_callback);
            return ready;
        }

        {
            uint64_t prepared_at = ring_thread_publish_sqes();
            uint64_t internal_at = ring_thread_housekeeping_sqes();
            Py_ssize_t index;
            int callback_failed = 0;
            PyObject *exc_type = NULL;
            PyObject *exc_value = NULL;
            PyObject *exc_tb = NULL;
            int callback_break;
            int stop;

            owner_callback_enter(self);
            for (index = 0; index < PyList_GET_SIZE(ready); index++) {
                PyObject *item = PyList_GET_ITEM(ready, index);

                if (delivery_invoke_one(self, item, c_callback, c_callback_user_data, py_callback) < 0) {
                    if (!callback_failed) {
                        callback_failed = 1;
                        PyErr_Fetch(&exc_type, &exc_value, &exc_tb);
                    } else {
                        PyErr_WriteUnraisable(item);
                    }
                }
            }
            owner_callback_leave(self);
            Py_DECREF(ready);
            callback_break = self->callback_break;
            self->callback_break = 0;
            if (callback_failed) {
                marshal_wait_end(self);
                serve_wait_leave(self, marked);
                Py_XDECREF(py_callback);
                PyErr_Restore(exc_type, exc_value, exc_tb);
                (void)wait_flush_keeping_error(self, prepared_at, internal_at);
                return NULL;
            }
            if (driver_flush_if_prepared(self, prepared_at, internal_at) < 0) {
                marshal_wait_end(self);
                serve_wait_leave(self, marked);
                Py_XDECREF(py_callback);
                return NULL;
            }

            /* peek, break_wait, or the deadline ends the call after this
             * batch. a callback on its own does not. items packaged during
             * the callbacks stay queued when the call returns. */
            stop = timeout_kind == URING_API_WAIT_PEEK || callback_break || woke;
            if (!stop && have_deadline) {
                int reached = timespec_reached(&deadline);

                if (reached < 0) {
                    marshal_wait_end(self);
                    serve_wait_leave(self, marked);
                    Py_XDECREF(py_callback);
                    PyErr_SetFromErrno(PyExc_OSError);
                    return NULL;
                }
                stop = reached;
            }
            if (stop) {
                marshal_wait_end(self);
                serve_wait_leave(self, marked);
                Py_XDECREF(py_callback);
                Py_RETURN_NONE;
            }

            pthread_mutex_lock(&self->cqe_mu);
            if (self->marshal_wake || (atomic_load_explicit(&self->marshal_workers, memory_order_acquire) == 0 &&
                                       self->marshal_count == 0)) {
                self->marshal_wake = 0;
                self->marshal_waiting = 0;
                pthread_mutex_unlock(&self->cqe_mu);
                serve_wait_leave(self, marked);
                Py_XDECREF(py_callback);
                Py_RETURN_NONE;
            }
            /* the lock stays held. the next pass waits for another batch. */
        }
    }
}

/*
 * No workers: reap and deliver here. A callback does not end that wait.
 * Workers own the CQ: one wait delivers what they queued. When they
 * call the callback, that queue stays empty. The reap loop and the
 * serve loop stay separate.
 */
PyObject *UringApiRing_wait_for(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    int route;
    PyObject *ready;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    route = wait_route(self);
    if (route != WAIT_ROUTE_REAP) {
        return wait_while_workers_serve(self, timeout_kind, timeout);
    }

    ready = UringApiRing_wait_impl(self, timeout_kind, timeout);
    if (!ready && take_service_active_error()) {
        route = wait_route(self);
        if (route != WAIT_ROUTE_REAP) {
            return wait_while_workers_serve(self, timeout_kind, timeout);
        }
        ready = UringApiRing_wait_impl(self, timeout_kind, timeout);
    }
    return UringApiRing_wait_finish_with_optional_delivery(self, ready);
}

PyObject *UringApiRing_wait(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"timeout", NULL};
    struct __kernel_timespec timeout;
    PyObject *timeout_obj = Py_None;
    int timeout_kind;

    if (!URING_API_PARSE_KEYWORDS("|O", keywords, &timeout_obj)) {
        return NULL;
    }
    timeout_kind = parse_timeout(timeout_obj, &timeout);
    if (timeout_kind < 0) {
        return NULL;
    }
    return UringApiRing_wait_for(self, timeout_kind, &timeout);
}

static int cq_is_ready(UringApiRing *self) { return io_uring_cq_ready(&self->ring) != 0; }

/*
 * Same park as wait() (unique waiter) without harvest and without
 * submit. Prepared SQEs stay queued until submit() or wait().
 * io_uring_wait_cqe / peek_cqe, no cqe_seen — a later wait() packages the CQE.
 * A peek that does not enter does not fail a setup flag. An enter the
 * kernel rejects is OSError.
 */
int UringApiRing_poll_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout, int *ready) {
    struct io_uring_cqe *cqe = NULL;
    int ret;
    int errnum;

    if (ring_check_open(self) < 0) {
        return -1;
    }
    if (receive_wait_begin(self) < 0) {
        return -1;
    }

    Py_BEGIN_ALLOW_THREADS;
    ret = reap_host_cqe(self, timeout_kind, timeout, &cqe, NULL);
    Py_END_ALLOW_THREADS;

    receive_wait_end(self);

    if (ret < 0) {
        errnum = normalize_ret_errno(ret);
        if (errnum == EAGAIN || errnum == ETIME || errnum == ETIMEDOUT) {
            *ready = cq_is_ready(self);
            return 0;
        }
        errno = errnum;
        PyErr_SetFromErrno(PyExc_OSError);
        return -1;
    }
    *ready = cqe != NULL || cq_is_ready(self);
    return 0;
}

PyObject *UringApiRing_poll(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"timeout", NULL};
    struct __kernel_timespec timeout;
    PyObject *timeout_obj = Py_None;
    int timeout_kind;
    int ready = 0;

    if (!URING_API_PARSE_KEYWORDS("|O", keywords, &timeout_obj)) {
        return NULL;
    }
    timeout_kind = parse_timeout(timeout_obj, &timeout);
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
