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

static int deliver_staged_one(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback);
static int process_staged_cqe(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data, PyObject *py_callback);
static int delivery_invoke_one(UringApiRing *self, PyObject *completion, UringApiCompletionCallback c_callback,
                               void *c_callback_user_data, PyObject *py_callback);
static int participant_service_loop(UringApiRing *self, int as_wait, int timeout_kind,
                                    struct __kernel_timespec *timeout, UringApiCompletionCallback c_callback,
                                    void *c_callback_user_data, PyObject *py_callback);
static int service_publish(UringApiRing *self);
static int deadline_passed(const struct timespec *deadline);
static int wait_leave_set(UringApiRing *self);

/* Host condvar and kernel sleeps wake at least this often.
 * pthread_cond_wait does not surface EINTR, so the slice is what
 * lets the host run PyErr_CheckSignals. io_uring_wait_cqe does
 * return EINTR, and every participant checks signals then. */
#define URING_API_HOST_SIGNAL_SLICE_NS 100000000L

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

/* Host ring.wait/poll only. serve_completions must not consume the latch:
 * its waiter is woken by the copy queue, and a sticky skip would spin.
 * from_sticky, when non-NULL, is 1 if this reap honoured a break_wait latch
 * instead of parking. An empty sticky peek still returns -EAGAIN.
 * track_wait is the solo wait() thread: that enter is wait_in_enter, so
 * break_wait can NOP it. poll() passes 0 and does not join the reap loop. */
static int reap_host_cqe(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout,
                         struct io_uring_cqe **cqe_out, int *from_sticky, int track_wait) {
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
        if (track_wait) {
            self->wait_in_enter = 1;
        } else {
            self->cqe_waiter_in_enter = 1;
        }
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
    if (track_wait) {
        self->wait_in_enter = 0;
    } else {
        self->cqe_waiter_in_enter = 0;
    }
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
 * - sticky leave for wait() or wait_idle(), plus a broadcast for anyone
 *   blocked on the copy queue. the flag sticks if that thread has not
 *   entered the loop yet
 * - best-effort internal NOP when that thread or poll() is inside
 *   io_uring_enter (or force_nop, for stop_serving)
 *
 * A service worker blocked in the kernel is not NOP'd: the wait() thread
 * leaves via the flag and the broadcast. poll() is not in that loop, so
 * its enter still needs the NOP. When the SQ is full, NOP failure is
 * ignored: a real CQE will arrive soon enough. The owner skip returns
 * before the latch, unless that thread is already inside wait_idle().
 */
int UringApiRing_break_wait_impl(UringApiRing *self, int force_nop) {
    struct io_uring_sqe *sqe;
    int fatal = 0;
    int skip_owner = 0;
    int need_nop;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (ring_check_open(self) < 0) {
        fatal = 1;
    } else {
        skip_owner = self->skip_owner_break_wait;
    }
    Py_END_CRITICAL_SECTION();

    if (fatal) {
        return -1;
    }

    /* the owning thread inspects queued work before it parks, so a
     * break_wait from that thread before the call, or while another
     * thread is the waiter, would only force an empty return.
     * skip_owner_break_wait is fixed at init. when it is off, this call
     * must still latch if no waiter is inside yet: a later wait on
     * another thread has to see it. while the owner is already inside
     * wait_idle(), the same call sets the leave flag: that thread is
     * the waiter, and the flag is what ends this call. a joined wait()
     * does not take that exception. */
    if (!force_nop && skip_owner && break_wait_from_owner_thread(self)) {
        int inside_idle = 0;

        Py_BEGIN_CRITICAL_SECTION(self);
        inside_idle = self->owner_in_wait_idle;
        Py_END_CRITICAL_SECTION();
        if (!inside_idle) {
            return 0;
        }
    }

    /* host park first: independent of SQ capacity and of the NOP */
    UringApiIdlePark_signal(&self->idle);

    /* stop_serving (force_nop) must kick whoever is blocked in wait_cqe.
     * a normal break_wait NOPs when wait() or poll() is already inside
     * io_uring_enter. a service worker is not. otherwise the leave flag
     * and the poll latch make the next park return, and the broadcast
     * wakes a participant waiting on a copy. */
    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_wake_sticky = 1;
    self->wait_leave = 1;
    need_nop = force_nop || self->wait_in_enter || self->cqe_waiter_in_enter;
    pthread_cond_broadcast(&self->cqe_cv);
    pthread_mutex_unlock(&self->cqe_mu);
    if (!need_nop) {
        return 0;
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

/*
 * Same reap loop as serve_completions. With workers running, compete.
 * With none, this thread is the sole reaper until it returns.
 * timeout: None = forever, float/int seconds (0 = poll). True if signalled.
 */
PyObject *UringApiRing_wait_idle(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"timeout", NULL};
    PyObject *timeout_obj = Py_None;
    double timeout_sec;
    const double *timeout_ptr;
    int signaled;

    if (!URING_API_PARSE_KEYWORDS("|O", keywords, &timeout_obj)) {
        return NULL;
    }
    if (timeout_obj == Py_None) {
        timeout_ptr = NULL;
    } else {
        if (PyLong_Check(timeout_obj)) {
            long value = PyLong_AsLong(timeout_obj);
            if (value == -1 && PyErr_Occurred()) {
                return NULL;
            }
            timeout_sec = (double)value;
        } else {
            timeout_sec = PyFloat_AsDouble(timeout_obj);
            if (PyErr_Occurred()) {
                return NULL;
            }
        }
        if (timeout_sec < 0.0) {
            PyErr_SetString(PyExc_ValueError, "timeout must be non-negative or None");
            return NULL;
        }
        timeout_ptr = &timeout_sec;
    }

    signaled = UringApiRing_wait_idle_impl(self, timeout_ptr);
    if (signaled < 0) {
        return NULL;
    }
    if (signaled) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

/* Host spans the submit-then-park in its blocking wait. True increments,
 * False decrements. wait_idle nests its own count around the acquire. */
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

    /* workers only. a sole wait_idle is the main thread, and it leaves
     * on break_wait, not on this call. */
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

/* 1 = the callback ran. 0 = nothing user-visible. -1 = error.
 * A callback error is stashed so the burst can flush, then the caller
 * reraises it. */
static int apply_ready_cqe(UringApiRing *self, const UringApiStagedCQE *staged, UringApiCompletionCallback c_callback,
                           void *c_callback_user_data, PyObject *py_callback, int *callback_failed, PyObject **exc_type,
                           PyObject **exc_value, PyObject **exc_tb) {
    int saw = 0;
    PyObject *result = NULL;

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
    /* solo wait() flushes after the burst, from the publish count.
     * a service thread with one participant inlines here and publishes
     * before the next sleep. neither path enters from this function. */
    return saw;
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
                                         UringApiCompletionCallback c_callback, void *c_callback_user_data,
                                         PyObject *py_callback) {
    struct io_uring_cqe *cqe = NULL;
    int reap_ret = 0;
    int first = 1;
    int delivered = 0;
    int callback_failed = 0;
    uint64_t harvested = 0;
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
        reap_ret = reap_host_cqe(self, timeout_kind, timeout, &cqe, &from_sticky, 1);
        Py_END_ALLOW_THREADS;

        if (handle_reap_ret(reap_ret, 0) < 0) {
            return NULL;
        }
        if (reap_ret != 0 || !cqe) {
            /* idle, timeout, or a sticky break_wait with nothing queued.
             * not a silent burst: return. retrying would swallow the wake. */
            Py_RETURN_NONE;
        }

        /* this burst's handling: callbacks, a send-all leg, a parked fill.
         * solo wait submits when the publish count moves. a service thread
         * does not read it. internal_at is housekeeping this burst filled:
         * a next leg, or a parked copy. */
        prepared_at = ring_thread_publish_sqes();
        internal_at = ring_thread_housekeeping_sqes();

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
                int saw = apply_ready_cqe(self, &staged, c_callback, c_callback_user_data, py_callback,
                                          &callback_failed, &exc_type, &exc_value, &exc_tb);

                if (saw < 0) {
                    /* packaging can queue a copy and then fail. that copy
                     * still belongs to this burst's flush. */
                    ring_note_wait_burst(&self->stats.wait_front_events, &self->stats.wait_front_cqes, harvested);
                    (void)wait_flush_keeping_error(self, prepared_at, internal_at);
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
        ring_note_wait_burst(&self->stats.wait_front_events, &self->stats.wait_front_cqes, harvested);

        if (callback_failed) {
            /* same flush as the success path. the callback error stays
             * the one wait() raises. */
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
            return NULL;
        }
        /* nothing user-visible, and not a break_wait (wake NOP, or the
         * sticky latch when the reaper was not yet inside io_uring_enter).
         * park again. the post-burst flush already published this thread's
         * SQEs. a timed wait keeps the original deadline and parks with the
         * time still left; if that has run out it returns. auto_submit off
         * still reparks when this burst filled housekeeping: the caller is
         * inside this wait and will not submit() for that leg. */
        if (timeout_kind != URING_API_WAIT_PEEK && delivered == 0 && !saw_wake && !from_sticky &&
            (ring_policy_before_reap(self) || ring_thread_housekeeping_sqes() != internal_at)) {
            if (have_deadline && !wait_timeout_remaining(timeout, &deadline)) {
                Py_RETURN_NONE;
            }
            continue;
        }
        break;
    }
    Py_RETURN_NONE;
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
/* Caller holds the ring critical section. from_wait_idle marks the
 * creating thread so its break_wait sets the leave flag. a joined
 * wait() passes 0. */
static void wait_loop_mark(UringApiRing *self, int from_wait_idle) {
    self->wait_in_loop = 1;
    if (from_wait_idle && break_wait_from_owner_thread(self)) {
        self->owner_in_wait_idle = 1;
    }
}

/* Drop the sticky leave from this wait(). joining also clears wait_in_loop
 * and, when no service worker remains, the receive slot. */
static void wait_participant_end(UringApiRing *self, int joining) {
    pthread_mutex_lock(&self->cqe_mu);
    self->wait_leave = 0;
    pthread_mutex_unlock(&self->cqe_mu);
    if (!joining) {
        return;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    self->wait_in_loop = 0;
    self->owner_in_wait_idle = 0;
    if (self->delivery_active_workers == 0) {
        self->receive_state = URING_API_RECEIVE_IDLE;
    }
    Py_END_CRITICAL_SECTION();
}

PyObject *UringApiRing_wait_impl(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    PyObject *ready;
    int joining = 0;
    int failed = 0;

    if (ring_check_open(self) < 0) {
        return NULL;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = 1;
    } else if (self->receive_state == URING_API_RECEIVE_DELIVERING) {
        /* same loop as the workers. this thread is not a service worker,
         * but it counts as a participant so the reaper pushes copies. */
        if (!self->delivery_callback && !self->c_delivery_callback) {
            PyErr_SetString(PyExc_RuntimeError, "completion service is active");
            failed = 1;
        } else if (self->wait_in_loop) {
            PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
            failed = 1;
        } else {
            wait_loop_mark(self, 0);
            joining = 1;
        }
    } else if (self->receive_state != URING_API_RECEIVE_IDLE) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = 1;
    } else if (!self->delivery_callback && !self->c_delivery_callback) {
        PyErr_SetString(PyExc_RuntimeError, "delivery callback is not set");
        failed = 1;
    } else {
        self->receive_state = URING_API_RECEIVE_WAITING;
    }
    Py_END_CRITICAL_SECTION();
    if (failed) {
        return NULL;
    }

    /* one sample for this wait: kernel wait can drop the GIL, and Ring.callback
     * may change while receive_state is WAITING. */
    (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);

    if (joining) {
        unsigned char kind = break_wait_from_owner_thread(self) ? URING_API_SUBMIT_MAIN : URING_API_SUBMIT_WORKER;
        int loop_ret;

        if (wait_flush_pending_sqes(self, kind) < 0) {
            wait_participant_end(self, 1);
            Py_XDECREF(py_callback);
            return NULL;
        }
        loop_ret =
            participant_service_loop(self, 1, timeout_kind, timeout, c_callback, c_callback_user_data, py_callback);
        Py_XDECREF(py_callback);
        wait_participant_end(self, 1);
        if (loop_ret < 0) {
            return NULL;
        }
        /* callbacks are the only delivery on the shared loop. */
        Py_RETURN_NONE;
    }

    /* one participant. do not take the service waiter role: the burst flush
     * submits what this thread filled. poll() does not enter this path. */
    if (wait_flush_pending_sqes(self, URING_API_SUBMIT_MAIN) < 0) {
        receive_wait_end(self);
        wait_participant_end(self, 0);
        Py_XDECREF(py_callback);
        return NULL;
    }

    ready = drain_ready_completions(self, timeout_kind, timeout, c_callback, c_callback_user_data, py_callback);
    Py_XDECREF(py_callback);
    receive_wait_end(self);
    wait_participant_end(self, 0);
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

enum {
    CQE_CLAIM_TAKE = 1,
    CQE_CLAIM_WAIT = 2,
    CQE_CLAIM_STOP = 3,
    CQE_CLAIM_LEAVE = 4,
    CQE_CLAIM_FAIL = 5,
};

/* What the cond wait is waiting for. The host and a service thread
 * share claim_is_ready; as_wait selects leave/deadline/peek versus stop. */
struct cqe_claim_view {
    int as_wait;
    int peek;
    const struct timespec *deadline;
};

/* Mutex held, GIL not held. 0 means sleep. A positive claim code means
 * the waiter is done. Does not pop the FIFO and does not take the reaper
 * slot: the caller does that once, still holding the mutex. */
static int claim_is_ready(UringApiRing *self, const struct cqe_claim_view *view) {
    if (self->cqe_queue.count > 0) {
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
 * hits zero, publish before the cond_wait. 0: caller waits, count stays
 * down. 1: caller loops, count restored, predicate changed during the
 * publish. -1: publish failed, count restored, mutex still held, an
 * exception is set. The GIL is not held on entry. */
static int claim_prepare_sleep(UringApiRing *self, const struct cqe_claim_view *view) {
    int publish;
    PyGILState_STATE gstate;
    int rc;

    assert(self->cqe_unblocked > 0);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == 0;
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

/* One copied CQE: package, then the callback. The send_all completion
 * copies its FIFO inside package. Publishing waits until a later sleep
 * would leave nobody awake. */
static int process_staged_cqe(UringApiRing *self, const UringApiStagedCQE *staged,
                              UringApiCompletionCallback c_callback, void *c_callback_user_data,
                              PyObject *py_callback) {
    return deliver_staged_one(self, staged, c_callback, c_callback_user_data, py_callback);
}

static int deadline_passed(const struct timespec *deadline) {
    struct __kernel_timespec left;

    if (deadline == NULL) {
        return 0;
    }
    return !wait_timeout_remaining(&left, deadline);
}

/* CLOCK_REALTIME abstime for pthread_cond_timedwait. The wait deadline is
 * monotonic; cond_timedwait on the default cond clock is not. */
static void monotonic_deadline_to_realtime(const struct timespec *deadline, struct timespec *rt) {
    struct timespec mono_now;
    struct timespec real_now;
    time_t sec;
    long nsec;

    clock_gettime(CLOCK_MONOTONIC, &mono_now);
    clock_gettime(CLOCK_REALTIME, &real_now);
    sec = deadline->tv_sec - mono_now.tv_sec;
    nsec = deadline->tv_nsec - mono_now.tv_nsec;
    if (nsec < 0) {
        sec--;
        nsec += 1000000000L;
    }
    if (sec < 0) {
        *rt = real_now;
        return;
    }
    rt->tv_sec = real_now.tv_sec + sec;
    rt->tv_nsec = real_now.tv_nsec + nsec;
    if (rt->tv_nsec >= 1000000000L) {
        rt->tv_sec++;
        rt->tv_nsec -= 1000000000L;
    }
}

/* Absolute CLOCK_REALTIME for one host cond wait: the sooner of
 * now+100ms and deadline. deadline NULL is only the slice.
 * 1 if deadline is already due. */
static int host_cond_slice(struct timespec *rt, const struct timespec *deadline) {
    struct timespec mono_now;
    struct timespec slice;

    clock_gettime(CLOCK_MONOTONIC, &mono_now);
    if (deadline != NULL && (mono_now.tv_sec > deadline->tv_sec ||
                             (mono_now.tv_sec == deadline->tv_sec && mono_now.tv_nsec >= deadline->tv_nsec))) {
        return 1;
    }
    slice.tv_sec = mono_now.tv_sec;
    slice.tv_nsec = mono_now.tv_nsec + URING_API_HOST_SIGNAL_SLICE_NS;
    if (slice.tv_nsec >= 1000000000L) {
        slice.tv_sec++;
        slice.tv_nsec -= 1000000000L;
    }
    if (deadline != NULL &&
        (slice.tv_sec > deadline->tv_sec || (slice.tv_sec == deadline->tv_sec && slice.tv_nsec > deadline->tv_nsec))) {
        slice = *deadline;
    }
    monotonic_deadline_to_realtime(&slice, rt);
    return 0;
}

/* Caller holds cqe_mu and not the GIL. Unlocks across the signal check
 * so break_wait can take the GIL and then this mutex. Relocks after.
 * -1 if a handler set an exception. */
static int host_signals_while_unlocked(UringApiRing *self) {
    PyGILState_STATE gstate;
    int sig;

    pthread_mutex_unlock(&self->cqe_mu);
    gstate = PyGILState_Ensure();
    sig = PyErr_CheckSignals();
    PyGILState_Release(gstate);
    pthread_mutex_lock(&self->cqe_mu);
    return sig;
}

static int wait_leave_set(UringApiRing *self) {
    int leave;

    pthread_mutex_lock(&self->cqe_mu);
    leave = self->wait_leave;
    pthread_mutex_unlock(&self->cqe_mu);
    return leave;
}

/* cqe_mu held, GIL not held, both on return including -1.
 * claim_is_ready is the predicate for the host and for a worker.
 * check_signals slices the wait so PyErr_CheckSignals runs between
 * wakes. A worker passes 0: pthread_cond_wait does not return EINTR,
 * and slicing it would publish again each time this thread was the
 * last one awake. Returns the predicate's positive claim code, or -1
 * when a publish or a signal handler has set an exception. A deadline
 * is CQE_CLAIM_LEAVE from the predicate, not a separate timeout code. */
static int cqe_cond_wait_for(UringApiRing *self, const struct cqe_claim_view *view, int check_signals) {
    for (;;) {
        int ready = claim_is_ready(self, view);
        int prepared;

        if (ready > 0) {
            return ready;
        }
        prepared = claim_prepare_sleep(self, view);
        if (prepared < 0) {
            return -1;
        }
        if (prepared > 0) {
            continue;
        }
        if (check_signals) {
            struct timespec rt;

            /* the count is down. a deadline that is already due restores
             * it and the next predicate returns LEAVE. */
            if (host_cond_slice(&rt, view->deadline) > 0) {
                self->cqe_unblocked++;
                continue;
            }
            pthread_cond_timedwait(&self->cqe_cv, &self->cqe_mu, &rt);
        } else {
            pthread_cond_wait(&self->cqe_cv, &self->cqe_mu);
        }
        self->cqe_unblocked++;
        if (check_signals && host_signals_while_unlocked(self) < 0) {
            return -1;
        }
    }
}

/* GIL released. TAKE fills *item. WAIT means this thread is the unique
 * kernel waiter. STOP is a service thread leaving. LEAVE is the host:
 * sticky leave, peek with another reaper already held, or the deadline.
 * as_wait is also check_signals: only that participant slices. */
static int cqe_queue_claim(UringApiRing *self, UringApiStagedCQE *item, int as_wait, const struct timespec *deadline,
                           int peek) {
    struct cqe_claim_view view;
    int result;
    int popped;

    view.as_wait = as_wait;
    view.peek = peek;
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
 * The unique reaper pushes a copy when this is more than one. */
static unsigned reap_participant_count(UringApiRing *self) {
    unsigned workers;
    int wait_in;

    Py_BEGIN_CRITICAL_SECTION(self);
    workers = self->delivery_active_workers;
    wait_in = self->wait_in_loop;
    Py_END_CRITICAL_SECTION();
    return workers + (wait_in ? 1u : 0u);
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
        if (process_staged_cqe(self, &item, c_callback, c_callback_user_data, py_callback) < 0) {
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
                                void *c_callback_user_data, PyObject *py_callback, int *join_take, int note_front) {
    unsigned n = reap_participant_count(self);
    int first_cqe = 1;
    int pushed = 0;
    int callback_failed = 0;
    struct io_uring_cqe *cqe = first;
    PyObject *exc_type = NULL;
    PyObject *exc_value = NULL;
    PyObject *exc_tb = NULL;
    _Atomic uint64_t *stat_events;
    _Atomic uint64_t *stat_cqes;

    uint64_t harvested = 0;

    if (note_front) {
        stat_events = &self->stats.wait_front_events;
        stat_cqes = &self->stats.wait_front_cqes;
    } else {
        stat_events = &self->stats.wait_back_events;
        stat_cqes = &self->stats.wait_back_cqes;
    }
    *join_take = 0;
    for (;;) {
        UringApiStagedCQE staged;
        int take;

        if (n > 1 && cqe_queue_reserve(self) < 0) {
            ring_note_wait_burst(stat_events, stat_cqes, harvested);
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
            if (apply_ready_cqe(self, &staged, c_callback, c_callback_user_data, py_callback, &callback_failed,
                                &exc_type, &exc_value, &exc_tb) < 0) {
                ring_note_wait_burst(stat_events, stat_cqes, harvested);
                Py_XDECREF(exc_type);
                Py_XDECREF(exc_value);
                Py_XDECREF(exc_tb);
                return -1;
            }
            /* a service worker stops mid-burst. the host keeps the ready
             * queue and leaves between reaps, including a sole wait_idle
             * whose receive slot is WAITING rather than DELIVERING. */
            if (!note_front && delivery_should_stop(self) && !callback_failed) {
                break;
            }
        } else if (cqe_queue_push(self, &staged) < 0) {
            ring_note_wait_burst(stat_events, stat_cqes, harvested);
            PyErr_NoMemory();
            return -1;
        } else {
            pushed = 1;
        }
    }
    ring_note_wait_burst(stat_events, stat_cqes, harvested);
    if (callback_failed) {
        PyErr_Restore(exc_type, exc_value, exc_tb);
        return -1;
    }
    if (n > 1 && pushed) {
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

/* One publish of the unpublished tail. Does not read auto_submit, the
 * per-thread publish count, publish_threshold, or publish_interval.
 * A plain ring with an empty SQ does not enter. Caller does not hold
 * cqe_mu. make_room is a separate enter at prepare time. */
static int service_publish(UringApiRing *self) {
    unsigned char saved_kind;
    int ret = 0;

    Py_BEGIN_CRITICAL_SECTION(self);
    saved_kind = ring_submit_kind_push(self, service_submit_kind(self));
    if (ring_check_open(self) < 0) {
        ret = -1;
    } else if (ring_flush_pending(self, NULL) < 0) {
        ret = -1;
    }
    ring_submit_kind_pop(self, saved_kind);
    Py_END_CRITICAL_SECTION();
    return ret;
}

/* Blocking wait_idle. The driving thread drops out of cqe_unblocked for
 * the park and publishes first when that would leave nobody awake.
 * A zero timeout is a poll and does not. Returns the idle-park result.
 * Caller holds the GIL and does not hold cqe_mu. */
int UringApiRing_host_park(UringApiRing *self, const double *timeout_ptr) {
    int blocking = timeout_ptr == NULL || *timeout_ptr > 0.0;
    int signaled;

    if (blocking) {
        int publish;

        pthread_mutex_lock(&self->cqe_mu);
        assert(self->cqe_unblocked > 0);
        self->cqe_unblocked--;
        publish = self->cqe_unblocked == 0;
        pthread_mutex_unlock(&self->cqe_mu);
        if (publish && service_publish(self) < 0) {
            pthread_mutex_lock(&self->cqe_mu);
            self->cqe_unblocked++;
            pthread_mutex_unlock(&self->cqe_mu);
            return -1;
        }
    }
    signaled = UringApiIdlePark_wait(&self->idle, timeout_ptr);
    if (blocking) {
        pthread_mutex_lock(&self->cqe_mu);
        self->cqe_unblocked++;
        pthread_mutex_unlock(&self->cqe_mu);
    }
    return signaled;
}

/* Drop this thread out of cqe_unblocked. When that hits zero, publish
 * before the caller blocks. -1 restores the count and sets an exception.
 * Caller holds the GIL and does not hold cqe_mu. */
static int begin_service_sleep(UringApiRing *self) {
    int publish;

    pthread_mutex_lock(&self->cqe_mu);
    assert(self->cqe_unblocked > 0);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == 0;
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
 * that exception is unraisable. *publish_failed is set when the flush
 * itself failed, so the caller does not enter again on the way out.
 * Returns -1 when an exception is set on return. */
static int service_publish_keeping_error(UringApiRing *self, int *publish_failed) {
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
    if (ret < 0) {
        *publish_failed = 1;
    }
    if (had) {
        if (ret < 0) {
            /* the same enter failure twice is the error already stored.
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
 * that leaves nobody awake. A joined wait() is the driving thread and
 * does not call this. */
static int service_depart(UringApiRing *self) {
    int publish;
    int publish_failed = 0;

    pthread_mutex_lock(&self->cqe_mu);
    assert(self->cqe_unblocked > 0);
    self->cqe_unblocked--;
    publish = self->cqe_unblocked == 0;
    pthread_mutex_unlock(&self->cqe_mu);
    if (!publish) {
        return 0;
    }
    return service_publish_keeping_error(self, &publish_failed);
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

/* Shared reap loop for serve_completions() and for a host that joins it
 * (wait() or wait_idle()). A lone wait() does not enter. as_wait is the
 * host participant. It leaves on its deadline or on the sticky leave flag.
 * Its condvar sleeps are 100ms slices. Its kernel sleeps are too, so a
 * handler runs even when the enter does not return EINTR. A worker blocks
 * in io_uring_wait_cqe; that call returns EINTR, and the same signal
 * check runs for both. With no other participant the claim always takes
 * the reaper and completions run inline. With more than one, the unique
 * reaper pushes a copy. A thread publishes only when its cond_wait or
 * its kernel reap would drop cqe_unblocked to zero, so a callback still
 * running or a driving thread outside this loop keeps the tail queued.
 * Returns 0, or -1 with an exception set. */
static int participant_service_loop(UringApiRing *self, int as_wait, int timeout_kind,
                                    struct __kernel_timespec *timeout, UringApiCompletionCallback c_callback,
                                    void *c_callback_user_data, PyObject *py_callback) {
    int failed = 0;
    struct timespec deadline_storage;
    const struct timespec *deadline = NULL;
    int peek = 0;

    if (as_wait) {
        ring_note_relaxed(&self->stats.wait_calls, 1);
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
        claim = cqe_queue_claim(self, &item, as_wait, deadline, peek);
        Py_END_ALLOW_THREADS;

        if (claim == CQE_CLAIM_FAIL) {
            failed = 1;
            break;
        }
        if (claim == CQE_CLAIM_STOP || claim == CQE_CLAIM_LEAVE) {
            break;
        }
        if (claim == CQE_CLAIM_TAKE) {
            if (process_staged_cqe(self, &item, c_callback, c_callback_user_data, py_callback) < 0) {
                failed = 1;
                break;
            }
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
             * when this kernel wait would leave nobody awake. */
            if (reaper_prepare_wait(self, as_wait, peek, deadline, &reap_kind, &reap_ts, &reap_ptr, &sliced, &armed)) {
                leave_reaper = as_wait;
                break;
            }
            if (reap_kind != URING_API_WAIT_PEEK) {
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
            /* EINTR is a retry for every participant. liburing returns it,
             * and both the host and a worker check signals here. On a
             * worker that does nothing. On the main thread it raises
             * KeyboardInterrupt instead of OSError. */
            reap_idle = handle_reap_ret(reap_ret, 1);
            if (reap_idle < 0) {
                failed = 1;
                break;
            }
            if (reap_idle || !cqe) {
                if (reap_kind != URING_API_WAIT_PEEK && PyErr_CheckSignals() < 0) {
                    failed = 1;
                    break;
                }
                if (reaper_idle_again(self, as_wait, sliced, kernel_intr, deadline)) {
                    continue;
                }
                leave_reaper = as_wait;
                break;
            }
            if (waiter_consume_burst(self, cqe, c_callback, c_callback_user_data, py_callback, &join_take, as_wait) <
                0) {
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
        if (as_wait && peek) {
            break;
        }
    }

    Py_BEGIN_ALLOW_THREADS;
    cqe_queue_wake(self);
    Py_END_ALLOW_THREADS;
    /* this thread is still counted. the last participant drains copies
     * the others will not pick up. */
    if (reap_participant_count(self) <= 1) {
        UringApiCqeFifo leftover = {NULL, 0, 0, 0};

        Py_BEGIN_ALLOW_THREADS;
        cqe_queue_take_all(self, &leftover);
        Py_END_ALLOW_THREADS;
        if (finish_leftover_cqes(self, &leftover, c_callback, c_callback_user_data, py_callback, failed) < 0) {
            failed = 1;
        }
    }
    return failed ? -1 : 0;
}

/* Host joins the reap loop. While workers are running it competes.
 * With no service thread the receive slot becomes WAITING, so this
 * call is the only participant and serve_completions cannot start.
 * The driving-thread slot is the initial cqe_unblocked and is not
 * added again. Sleeps inside the loop publish when they would leave
 * nobody awake. Returns 1 if break_wait is set, 0 on timeout, -1
 * with an exception. */
static int wait_idle_join(UringApiRing *self, int timeout_kind, struct __kernel_timespec *timeout) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    int failed = 0;
    int loop_ret;
    int signaled = 0;
    int blocking = timeout_kind != URING_API_WAIT_PEEK;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = 1;
    } else if (self->wait_in_loop) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = 1;
    } else if (!self->delivery_callback && !self->c_delivery_callback) {
        PyErr_SetString(PyExc_RuntimeError, "delivery callback is not set");
        failed = 1;
    } else if (self->receive_state == URING_API_RECEIVE_DELIVERING) {
        wait_loop_mark(self, 1);
    } else if (self->receive_state != URING_API_RECEIVE_IDLE) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = 1;
    } else {
        /* sole reaper for this call. WAITING blocks a service thread
         * and a second wait() until wait_participant_end. */
        self->receive_state = URING_API_RECEIVE_WAITING;
        wait_loop_mark(self, 1);
    }
    Py_END_CRITICAL_SECTION();
    if (failed) {
        return -1;
    }

    (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);
    if (UringApiIdlePark_waiting_add(&self->idle, 1) < 0) {
        assert(0);
    }
    if (blocking) {
        UringApiIdlePark_latch_blocks(&self->idle);
    }
    loop_ret = participant_service_loop(self, 1, timeout_kind, timeout, c_callback, c_callback_user_data, py_callback);
    pthread_mutex_lock(&self->cqe_mu);
    signaled = self->wait_leave;
    pthread_mutex_unlock(&self->cqe_mu);
    Py_XDECREF(py_callback);
    wait_participant_end(self, 1);
    if (UringApiIdlePark_waiting_add(&self->idle, -1) < 0) {
        assert(0);
    }
    if (loop_ret < 0) {
        return -1;
    }
    return signaled ? 1 : 0;
}

int UringApiRing_wait_idle_impl(UringApiRing *self, const double *timeout_ptr) {
    int timeout_kind;
    struct __kernel_timespec timeout_value;
    struct __kernel_timespec *timeout = NULL;

    /* NULL is forever. A negative C-API timeout is forever too.
     * Python rejects a negative before it calls this. */
    if (timeout_ptr == NULL || *timeout_ptr < 0.0) {
        timeout_kind = URING_API_WAIT_BLOCKING;
    } else if (*timeout_ptr == 0.0) {
        timeout_kind = URING_API_WAIT_PEEK;
    } else {
        double seconds = *timeout_ptr;

        timeout_kind = URING_API_WAIT_TIMEOUT;
        timeout_value.tv_sec = (long long)seconds;
        timeout_value.tv_nsec = (long long)((seconds - (double)timeout_value.tv_sec) * 1000000000.0);
        if (timeout_value.tv_nsec < 0) {
            timeout_value.tv_nsec = 0;
        }
        if (timeout_value.tv_nsec > 999999999) {
            timeout_value.tv_nsec = 999999999;
        }
        timeout = &timeout_value;
    }
    return wait_idle_join(self, timeout_kind, timeout);
}

PyObject *UringApiRing_serve_completions(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    UringApiCompletionCallback c_callback = NULL;
    void *c_callback_user_data = NULL;
    PyObject *py_callback = NULL;
    bool failed = false;
    bool wait_failed = false;

    if (ring_check_open(self) < 0) {
        return NULL;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!self->initialized) {
        PyErr_SetString(PyExc_RuntimeError, "ring is closed");
        failed = true;
    } else if (!self->delivery_callback && !self->c_delivery_callback) {
        PyErr_SetString(PyExc_RuntimeError, "delivery callback is not set");
        failed = true;
    } else if (self->receive_state != URING_API_RECEIVE_IDLE && self->receive_state != URING_API_RECEIVE_DELIVERING) {
        PyErr_SetString(PyExc_RuntimeError, "another wait is already active");
        failed = true;
    } else {
        self->receive_state = URING_API_RECEIVE_DELIVERING;
        self->delivery_active_workers++;
    }
    Py_END_CRITICAL_SECTION();

    if (failed) {
        return NULL;
    }

    /* this worker can still publish. the driving thread's slot is the
     * initial 1 and is not added again. a joined wait() does not enter
     * here. */
    pthread_mutex_lock(&self->cqe_mu);
    self->cqe_unblocked++;
    pthread_mutex_unlock(&self->cqe_mu);

    (void)delivery_snapshot(self, &c_callback, &c_callback_user_data, &py_callback);

    if (participant_service_loop(self, 0, URING_API_WAIT_BLOCKING, NULL, c_callback, c_callback_user_data,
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

    return UringApiRing_wait_impl(self, timeout_kind, &timeout);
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
    ret = reap_host_cqe(self, timeout_kind, timeout, &cqe, NULL, 0);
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
