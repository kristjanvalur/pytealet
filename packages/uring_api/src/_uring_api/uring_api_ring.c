/*
 * Ring lifecycle methods for the _uring_api extension.
 */

#include "uring_api_ring.h"

#include <errno.h>
#include <time.h>

#include "uring_api_bufgroup.h"
#include "uring_api_bufview.h"
#include "uring_api_construct.h"
#include "uring_api_core.h"
#include "uring_api_dispatch.h"
#include "uring_api_fd_table.h"
#include "uring_api_park.h"
#include "uring_api_prepare.h"

/* deadlines are CLOCK_MONOTONIC. the condvar uses that clock so
 * pthread_cond_timedwait takes one directly. */
static int cqe_cond_init(pthread_cond_t *cond) {
    pthread_condattr_t attr;
    int rc;

    if (pthread_condattr_init(&attr) != 0) {
        return -1;
    }
    rc = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    if (rc == 0) {
        rc = pthread_cond_init(cond, &attr);
    }
    pthread_condattr_destroy(&attr);
    return rc == 0 ? 0 : -1;
}

PyObject *UringApiRing_new(PyTypeObject *type, PyObject *args, PyObject *kwargs) {
    UringApiRing *self = (UringApiRing *)type->tp_alloc(type, 0);

    (void)args;
    (void)kwargs;
    if (!self) {
        return NULL;
    }

    if (pthread_mutex_init(&self->ring_mu, NULL) != 0) {
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    if (pthread_mutex_init(&self->cqe_mu, NULL) != 0) {
        pthread_mutex_destroy(&self->ring_mu);
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    if (cqe_cond_init(&self->cqe_cv) != 0) {
        pthread_mutex_destroy(&self->cqe_mu);
        pthread_mutex_destroy(&self->ring_mu);
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    self->cqe_waiting = 0;
    self->cqe_unblocked = 1;
    self->min_sleeping = 1;
    if (pthread_mutex_init(&self->completion_mu, NULL) != 0) {
        pthread_cond_destroy(&self->cqe_cv);
        pthread_mutex_destroy(&self->cqe_mu);
        pthread_mutex_destroy(&self->ring_mu);
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    UringApiHostWait_init(&self->host_wait);
    atomic_init(&self->pending_count, 0);
    self->setup_flags = 0;
    self->skip_owner_break_wait = true;
    self->map_generation = 0;
    self->auto_break = false;
    self->auto_break_seen = 0;
    self->always_submit = false;
    return (PyObject *)self;
}

/* Caller holds ring_mu. 0 when this hold may unmap. -1 when wait(),
 * poll(), or a service thread is inside. those calls publish the two
 * fields under this same mutex, so a load before queue_exit can miss
 * one and unmap under it. closing selects the wait message. re-init
 * uses the other. */
static int ring_unmap_refused(UringApiRing *self, int closing) {
    if (self->wait_in_loop) {
        PyErr_SetString(PyExc_RuntimeError,
                        closing ? "cannot close while a wait is active" : "cannot reinitialise while a wait is active");
        return -1;
    }
    if (self->delivery_active_workers > 0) {
        PyErr_SetString(PyExc_RuntimeError, "completion service is active");
        return -1;
    }
    return 0;
}

int UringApiRing_init(UringApiRing *self, PyObject *args, PyObject *kwargs) {
    static char *keywords[] = {"entries",    "flags",         "cq_entries", "skip_owner_break_wait",
                               "auto_break", "always_submit", NULL};
    struct io_uring_params params;
    unsigned long entries_value = 8;
    unsigned long flags_value = 0;
    unsigned long cq_entries_value;
    unsigned int entries;
    unsigned int flags;
    int skip_owner_break_wait = 1;
    int auto_break = 0;
    int always_submit = 0;
    PyObject *flags_obj = NULL;
    PyObject *cq_entries_obj = NULL;
    PyObject *always_submit_obj = NULL;
    int ret;
    int failed = 0;

    /* flags is an object so an omitted argument is distinct from flags=0.
     * omitted means IORING_SETUP_SQPOLL. an explicit integer is used as
     * given, including 0. the C API passes that integer positionally.
     * always_submit is an object so omitted is distinct from false.
     * omitted, or None, follows SQPOLL: on when that bit is set. */
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|kOOppO", keywords, &entries_value, &flags_obj, &cq_entries_obj,
                                     &skip_owner_break_wait, &auto_break, &always_submit_obj)) {
        return -1;
    }
    if (flags_obj == NULL) {
        flags_value = IORING_SETUP_SQPOLL;
    } else if (!PyLong_Check(flags_obj)) {
        PyErr_SetString(PyExc_TypeError, "flags must be an int");
        return -1;
    } else {
        flags_value = PyLong_AsUnsignedLong(flags_obj);
        if (flags_value == (unsigned long)-1 && PyErr_Occurred()) {
            return -1;
        }
    }
    if (entries_value == 0 || entries_value > UINT_MAX) {
        PyErr_SetString(PyExc_ValueError, "entries must be between 1 and UINT_MAX");
        return -1;
    }
    if (flags_value > UINT_MAX) {
        PyErr_SetString(PyExc_ValueError, "flags must fit in an unsigned int");
        return -1;
    }
    entries = (unsigned int)entries_value;
    flags = (unsigned int)flags_value;
    if (always_submit_obj == NULL || always_submit_obj == Py_None) {
        always_submit = (flags & IORING_SETUP_SQPOLL) != 0;
    } else if (always_submit_obj == Py_True) {
        always_submit = 1;
    } else if (always_submit_obj == Py_False) {
        always_submit = 0;
    } else {
        PyErr_SetString(PyExc_TypeError, "always_submit must be a bool");
        return -1;
    }
    if (cq_entries_obj != NULL && cq_entries_obj != Py_None) {
        cq_entries_value = PyLong_AsUnsignedLong(cq_entries_obj);
        if (cq_entries_value == (unsigned long)-1 && PyErr_Occurred()) {
            return -1;
        }
        if (cq_entries_value == 0 || cq_entries_value > UINT_MAX) {
            PyErr_SetString(PyExc_ValueError, "cq_entries must be between 1 and UINT_MAX");
            return -1;
        }
        /* kernel IORING_SETUP_CQSIZE: cq_entries must be greater than SQ entries */
        if (cq_entries_value <= entries_value) {
            PyErr_SetString(PyExc_ValueError, "cq_entries must be greater than SQ entries");
            return -1;
        }
        flags |= IORING_SETUP_CQSIZE;
    } else {
        cq_entries_value = 0;
    }

    URING_API_BEGIN_RING_LOCK(self);
    if (ring_unmap_refused(self, 0) < 0) {
        failed = 1;
    } else if (self->initialized) {
        if (ring_sqpoll_drain_published(self) < 0) {
            failed = 1;
        } else {
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
            self->map_generation++;
        }
    }
    if (!failed) {
        self->delivery_stop_requested = false;
        self->delivery_active_workers = 0;
        self->next_buf_group = 1;
        self->setup_flags = flags;
        self->owner_thread_id = 0;
        self->skip_owner_break_wait = skip_owner_break_wait != 0;
        self->auto_break = auto_break != 0;
        self->always_submit = always_submit != 0;
        self->cqe_queue.items = NULL;
        self->cqe_queue.head = 0;
        self->cqe_queue.count = 0;
        self->cqe_queue.cap = 0;
        self->cqe_waiting = 0;
        self->cqe_unblocked = 1;
        self->min_sleeping = 1;
        self->wait_in_loop = 0;
        self->owner_in_wait = 0;
        self->wait_leave = 0;
        self->auto_break_seen = 0;
        self->wait_in_enter = 0;

        memset(&self->ring, 0, sizeof(self->ring));
        memset(&params, 0, sizeof(params));
        params.flags = flags;
        if (cq_entries_value != 0) {
            params.cq_entries = (unsigned int)cq_entries_value;
        }

        errno = 0;
        Py_BEGIN_ALLOW_THREADS;
        ret = io_uring_queue_init_params(entries, &self->ring, &params);
        Py_END_ALLOW_THREADS;

        if (ret < 0) {
            ring_note_oserror(normalize_ret_errno(ret));
            failed = 1;
        } else {
            self->initialized = true;
            /* kernel SINGLE_ISSUER owner is the creating task; record it always. */
            self->owner_thread_id = (unsigned long long)PyThread_get_thread_ident();
        }
    }
    URING_API_END_RING_LOCK();
    if (failed) {
        (void)ring_raise_oserror();
    }

    return failed ? -1 : 0;
}

void UringApiRing_dealloc(UringApiRing *self) {
    PyObject_GC_UnTrack(self);
    /* do not stop_delivery. it submits the unpublished tail to post a
     * wake NOP. a prepared SQE does not hold the ring, and this runs
     * only after wait and serve have released it, so that submit would
     * issue those SQEs as the object dies. queue_exit drops the tail. */
    if (self->initialized) {
        URING_API_BEGIN_RING_LOCK(self);
        if (self->initialized) {
            /* best effort. dealloc cannot report a stuck poller, and the
             * ring must still be unmapped. */
            if (ring_sqpoll_drain_published(self) < 0) {
                ring_clear_oserror();
                PyErr_Clear();
            }
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
            self->map_generation++;
        }
        URING_API_END_RING_LOCK();
    }
    (void)UringApiRing_clear(self);
    UringApiRing_clear_free_buf_group_ids(self);
    cqe_fifo_clear(&self->cqe_queue);
    self->c_delivery_callback = NULL;
    self->c_delivery_callback_user_data = NULL;
    pthread_cond_destroy(&self->cqe_cv);
    pthread_mutex_destroy(&self->cqe_mu);
    pthread_mutex_destroy(&self->completion_mu);
    pthread_mutex_destroy(&self->ring_mu);
    PyObject_GC_Del(self);
}

int UringApiRing_traverse(UringApiRing *self, visitproc visit, void *arg) {
    Py_VISIT(self->delivery_callback);
    Py_VISIT(self->delivery_exception_handler);
    Py_VISIT(self->nowait_error_handler);
    return fd_table_traverse(self, visit, arg);
}

int UringApiRing_clear(UringApiRing *self) {
    Py_CLEAR(self->delivery_callback);
    Py_CLEAR(self->delivery_exception_handler);
    Py_CLEAR(self->nowait_error_handler);
    clear_parked(self);
    return 0;
}

PyObject *UringApiRing_close(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    int failed = 0;

    URING_API_BEGIN_RING_LOCK(self);
    if (ring_unmap_refused(self, 1) < 0) {
        failed = 1;
    } else if (self->initialized) {
        /* SQPOLL: queue_exit drops a tail the poller has not consumed.
         * wait for that issued tail. an unpublished sqe_tail stays dropped.
         * on timeout the ring stays open so the caller can retry. */
        if (ring_sqpoll_drain_published(self) < 0) {
            failed = 1;
        } else {
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
            self->map_generation++;
        }
    }
    if (!failed) {
        self->delivery_stop_requested = false;
        self->delivery_active_workers = 0;
        self->next_buf_group = 1;
        UringApiRing_clear_free_buf_group_ids(self);
        self->setup_flags = 0;
        self->owner_thread_id = 0;
    }
    URING_API_END_RING_LOCK();
    if (failed) {
        (void)ring_raise_oserror();
        return NULL;
    }
    Py_RETURN_NONE;
}

PyObject *UringApiRing_enter(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    Py_INCREF(self);
    return (PyObject *)self;
}

PyObject *UringApiRing_exit(UringApiRing *self, PyObject *args) { return UringApiRing_close(self, NULL); }

static PyObject *UringApiRing_get_fd(UringApiRing *self, void *closure) {
    if (!self->initialized) {
        return PyLong_FromLong(-1);
    }
    return PyLong_FromLong(self->ring.ring_fd);
}

static PyObject *UringApiRing_get_features(UringApiRing *self, void *closure) {
    if (!self->initialized) {
        return PyLong_FromUnsignedLong(0);
    }
    return PyLong_FromUnsignedLong(self->ring.features);
}

static PyObject *UringApiRing_get_sq_entries(UringApiRing *self, void *closure) {
    if (!self->initialized) {
        return PyLong_FromUnsignedLong(0);
    }
    return PyLong_FromUnsignedLong(ring_sq_entries(self));
}

static PyObject *UringApiRing_get_cq_entries(UringApiRing *self, void *closure) {
    if (!self->initialized) {
        return PyLong_FromUnsignedLong(0);
    }
    return PyLong_FromUnsignedLong(ring_cq_entries(self));
}

static PyObject *UringApiRing_get_closed(UringApiRing *self, void *closure) {
    if (self->initialized) {
        Py_RETURN_FALSE;
    }
    Py_RETURN_TRUE;
}

static PyObject *UringApiRing_get_running(UringApiRing *self, void *closure) {
    int running;

    (void)closure;
    /* wait_in_loop and the worker count. one snapshot, so a later
     * store cannot be visible while an earlier one is still missed. */
    URING_API_BEGIN_RING_LOCK(self);
    running = self->wait_in_loop || self->delivery_active_workers > 0;
    URING_API_END_RING_LOCK();
    if (running) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_server_count(UringApiRing *self, void *closure) {
    (void)closure;
    return PyLong_FromUnsignedLong(self->delivery_active_workers);
}

static PyObject *UringApiRing_pending_count(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLong(ring_pending_count(self));
}

static PyObject *UringApiRing_get_skip_owner_break_wait(UringApiRing *self, void *closure) {
    (void)closure;
    if (self->skip_owner_break_wait) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_auto_break(UringApiRing *self, void *closure) {
    (void)closure;
    if (self->auto_break) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_always_submit(UringApiRing *self, void *closure) {
    (void)closure;
    if (self->always_submit) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_callback(UringApiRing *self, void *closure) {
    PyObject *callback;

    (void)closure;
    URING_API_BEGIN_RING_LOCK(self);
    callback = Py_XNewRef(self->delivery_callback);
    URING_API_END_RING_LOCK();
    if (!callback) {
        Py_RETURN_NONE;
    }
    return callback;
}

int UringApiRing_set_callback(UringApiRing *self, PyObject *value, void *closure) {
    PyObject *callback;
    PyObject *old_callback = NULL;

    (void)closure;
    if (!value) {
        PyErr_SetString(PyExc_TypeError, "cannot delete callback");
        return -1;
    }
    if (value != Py_None && !PyCallable_Check(value)) {
        PyErr_SetString(PyExc_TypeError, "callback must be callable or None");
        return -1;
    }

    callback = value == Py_None ? NULL : Py_NewRef(value);
    /* the running wait() or serve_completions() keeps its entry snapshot.
     * a change while that call is active is undefined. */
    URING_API_BEGIN_RING_LOCK(self);
    old_callback = self->delivery_callback;
    self->delivery_callback = callback;
    URING_API_END_RING_LOCK();
    Py_XDECREF(old_callback);
    return 0;
}

static PyObject *UringApiRing_get_exception_handler(UringApiRing *self, void *closure) {
    PyObject *handler;

    (void)closure;
    URING_API_BEGIN_RING_LOCK(self);
    handler = Py_XNewRef(self->delivery_exception_handler);
    URING_API_END_RING_LOCK();
    if (!handler) {
        Py_RETURN_NONE;
    }
    return handler;
}

int UringApiRing_set_exception_handler(UringApiRing *self, PyObject *value, void *closure) {
    PyObject *handler;
    PyObject *old_handler = NULL;
    int ret = 0;

    (void)closure;
    if (!value) {
        PyErr_SetString(PyExc_TypeError, "cannot delete exception_handler");
        return -1;
    }
    if (value != Py_None && !PyCallable_Check(value)) {
        PyErr_SetString(PyExc_TypeError, "exception_handler must be callable or None");
        return -1;
    }

    handler = value == Py_None ? NULL : Py_NewRef(value);
    URING_API_BEGIN_RING_LOCK(self);
    old_handler = self->delivery_exception_handler;
    self->delivery_exception_handler = handler;
    handler = NULL;
    URING_API_END_RING_LOCK();
    Py_XDECREF(handler);
    Py_XDECREF(old_handler);
    return ret;
}

static PyObject *UringApiRing_get_nowait_error_handler(UringApiRing *self, void *closure) {
    PyObject *handler;

    (void)closure;
    URING_API_BEGIN_RING_LOCK(self);
    handler = Py_XNewRef(self->nowait_error_handler);
    URING_API_END_RING_LOCK();
    if (!handler) {
        Py_RETURN_NONE;
    }
    return handler;
}

int UringApiRing_set_nowait_error_handler(UringApiRing *self, PyObject *value, void *closure) {
    PyObject *handler;
    PyObject *old_handler = NULL;

    (void)closure;
    if (!value) {
        PyErr_SetString(PyExc_TypeError, "cannot delete nowait_error_handler");
        return -1;
    }
    if (value != Py_None && !PyCallable_Check(value)) {
        PyErr_SetString(PyExc_TypeError, "nowait_error_handler must be callable or None");
        return -1;
    }

    handler = value == Py_None ? NULL : Py_NewRef(value);
    URING_API_BEGIN_RING_LOCK(self);
    old_handler = self->nowait_error_handler;
    self->nowait_error_handler = handler;
    handler = NULL;
    URING_API_END_RING_LOCK();
    Py_XDECREF(handler);
    Py_XDECREF(old_handler);
    return 0;
}

static int stats_dict_put(PyObject *dict, const char *key, unsigned long long value) {
    PyObject *py = PyLong_FromUnsignedLongLong(value);
    int rc;

    if (!py) {
        return -1;
    }
    rc = PyDict_SetItemString(dict, key, py);
    Py_DECREF(py);
    return rc;
}

PyObject *UringApiRing_stats(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    UringApiRingStats stats;
    PyObject *dict;

    ring_read_stats(self, &stats);
    dict = PyDict_New();
    if (!dict) {
        return NULL;
    }
    if (stats_dict_put(dict, "sqe", stats.sqe) < 0 || stats_dict_put(dict, "cqe", stats.cqe) < 0 ||
        stats_dict_put(dict, "sq_full", stats.sq_full) < 0 || stats_dict_put(dict, "next_leg", stats.next_leg) < 0 ||
        stats_dict_put(dict, "submit_main_events", stats.submit_main_events) < 0 ||
        stats_dict_put(dict, "submit_main_sqes", stats.submit_main_sqes) < 0 ||
        stats_dict_put(dict, "submit_worker_events", stats.submit_worker_events) < 0 ||
        stats_dict_put(dict, "submit_worker_sqes", stats.submit_worker_sqes) < 0 ||
        stats_dict_put(dict, "submit_sq_full_events", stats.submit_sq_full_events) < 0 ||
        stats_dict_put(dict, "submit_sq_full_sqes", stats.submit_sq_full_sqes) < 0 ||
        stats_dict_put(dict, "wait_calls", stats.wait_calls) < 0 ||
        stats_dict_put(dict, "reap_events", stats.reap_events) < 0 ||
        stats_dict_put(dict, "reap_cqes", stats.reap_cqes) < 0 ||
        stats_dict_put(dict, "cq_overflow", stats.cq_overflow) < 0) {
        Py_DECREF(dict);
        return NULL;
    }
    return dict;
}

/*
 * Flush prepared SQEs to the kernel. Returns the number of SQEs submitted
 * (may be 0). prepare_* methods only fill SQEs; call this (or wait/serve, which
 * flush first) to make work kernel-visible.
 */
PyObject *UringApiRing_submit(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    int submitted = 0;
    int failed = 0;

    URING_API_BEGIN_RING_LOCK(self);
    if (ring_check_open(self) < 0) {
        failed = 1;
    } else if (ring_flush_pending(self, &submitted) < 0) {
        failed = 1;
    }
    URING_API_END_RING_LOCK();

    if (failed) {
        (void)ring_raise_oserror();
        return NULL;
    }
    return PyLong_FromLong(submitted);
}

/* Mark the pipeline this completion still belongs to, then cancel its
 * send_all. The completion is either on that FIFO or is the active
 * send_all. A miss does nothing. The caller posts the close. */
int UringApiRing_abort_queue_impl(UringApiRing *self, PyObject *completion_obj, int *cancelled) {
    UringApiCompletion *completion;
    UringApiCompletion *active = NULL;
    int found = 0;
    int failed = 0;

    if (!cancelled) {
        PyErr_SetString(PyExc_ValueError, "cancelled output pointer is required");
        return -1;
    }
    *cancelled = 0;
    if (!PyObject_TypeCheck(completion_obj, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return -1;
    }
    completion = (UringApiCompletion *)completion_obj;
    URING_API_BEGIN_RING_LOCK(self);
    if (ring_check_open(self) < 0) {
        failed = 1;
    } else {
        found = fd_table_abort_pipeline(self, completion, &active);
    }
    URING_API_END_RING_LOCK();
    if (failed) {
        return -1;
    }
    if (!found || active == NULL) {
        return 0;
    }
    {
        PyObject *posted = UringApiRing_prepare_cancel_nowait_impl(self, (PyObject *)active);

        Py_DECREF(active);
        if (posted == NULL) {
            return -1;
        }
        Py_DECREF(posted);
    }
    *cancelled = 1;
    return 0;
}

static PyObject *UringApiRing_abort_queue(UringApiRing *self, PyObject *completion_obj) {
    int cancelled = 0;

    if (UringApiRing_abort_queue_impl(self, completion_obj, &cancelled) < 0) {
        return NULL;
    }
    if (cancelled) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyMethodDef UringApiRing_methods[] = {
    {"close", (PyCFunction)UringApiRing_close, METH_NOARGS, "Close the io_uring instance."},
    {"pending_count", (PyCFunction)UringApiRing_pending_count, METH_NOARGS,
     "Return waitable Completions still in flight, plus one per link-timeout\n"
     "CQE not yet consumed.\n\n"
     "The Completion count goes up when prepare takes the in-flight ref (SQE\n"
     "fill, or conflict FIFO enqueue) and down when that ref is dropped\n"
     "(oneshot CQE packaged, or multishot / send_zc / send_all after the\n"
     "terminal CQE). Each filled link-timeout SQE adds one until its CQE is\n"
     "consumed and the timespec is freed. That CQE is not delivered. Often it\n"
     "is in the same harvest as the operation; if it is not, the count stays\n"
     "up so a drain keeps waiting. Construct-only and ordinary nowait ops are\n"
     "not counted, unless the nowait op has a link timeout. nowait send_all is\n"
     "counted until the drain terminals. MORE shells do not add to the count."},
    {"stats", (PyCFunction)UringApiRing_stats, METH_NOARGS,
     "Return cumulative io_uring counters for this ring.\n\n"
     "sqe is SQEs obtained. cqe is CQEs consumed, including wake NOPs, nowait,\n"
     "link-timeout timers, multishot legs, and zero-copy notifications.\n"
     "sq_full counts fill attempts\n"
     "whose first peek found no free slot (not the retry after flush, and not\n"
     "each SQPOLL spin). next_leg is send-all continuation sends filled,\n"
     "including one filled after abandon. A continuation that cannot be\n"
     "submitted fails that send-all. It is not a counter.\n\n"
     "submit_*_events is publishes that handed over at least one SQE;\n"
     "submit_*_sqes is how many. On a normal ring that is io_uring_submit's\n"
     "return. With IORING_SETUP_SQPOLL the call is unconditional. The count\n"
     "is how many SQEs liburing had not yet copied (sqe_tail minus its\n"
     "userspace head). A copy of nothing adds nothing, and the count is not\n"
     "how many the kernel thread has still not issued.\n"
     "main is the owning thread: submit(), wait(), poll(), and an\n"
     "SQPOLL callback return on that thread. worker is a non-owner\n"
     "publish: a sleep on that floor, a non-owner wait() or poll(),\n"
     "and a non-owner\n"
     "break_wait NOP. The floor starts at 1, so the last worker\n"
     "publishes until a blocking wait() drops it to 0. The whole\n"
     "tail goes out, including a\n"
     "nowait-only queue and a send-all next leg. An empty queue does not\n"
     "enter. submit_sq_full is a make-room flush because the submission\n"
     "queue had no free slot, on any thread.\n"
     "sqes/events is the average batch. sqe is not the sum of submit_*_sqes:\n"
     "the difference is SQEs not yet published.\n\n"
     "wait_calls is every wait() that reached the reap. Empty calls count.\n"
     "poll() and serve_completions are not included. reap_events is one\n"
     "reap that returned a CQE, whoever held the kernel waiter. reap_cqes\n"
     "is how many that drain consumed (following peeks are not extra\n"
     "events). An empty reap is not an event. cqe equals reap_cqes, apart\n"
     "from sampling skew. cq_overflow is the kernel overflow count at this\n"
     "call, or 0 after close.\n\n"
     "Counters only increase. Subtract two snapshots; there is no reset.\n"
     "cqe and the reap_* fields are sampled from the unique waiter and may\n"
     "be one completion off the submission-side fields."},
    {"submit", (PyCFunction)UringApiRing_submit, METH_NOARGS,
     "Flush prepared SQEs to the kernel. Returns the number of SQEs submitted "
     "(may be 0). With IORING_SETUP_SQPOLL the call is unconditional and the "
     "return is how many SQEs liburing copied on this call, not how many the "
     "kernel thread has not consumed. A copy of nothing returns 0. The count includes those flushed to make room while "
     "filling a parked "
     "send-all next-leg. prepare_* fills SQEs; call submit() when "
     "you want them to run. wait() and poll() publish the whole "
     "tail. A blocking wait() also publishes when a sleep lands on the "
     "publish floor. A serve_completions thread "
     "publishes the same way. The floor "
     "starts at 1, so the last worker publishes until a blocking wait "
     "drops it to 0. With no service thread that wait is the only "
     "participant, so those sleeps publish. A callback that is still "
     "running stays awake. The tail includes a nowait-only queue and a "
     "send-all next leg. An empty queue does not enter on a plain ring. "
     "A setup flag the kernel rejects is OSError. "
     "prepare() fills a free slot. A full SQ enters to take one. A ring "
     "that cannot hold the op raises RuntimeError before that enter. A "
     "stuck poller is the same error. A send-all next leg and the FIFO "
     "copy that completion starts enter the same way. The copy runs until "
     "the next send-all or until the FIFO is empty. A failed copy leaves "
     "the head queued and raises. The library does not complete those "
     "parked operations or wait for pending_count to reach 0. submit() "
     "publishes SQEs already in the queue."},
    {"serve_completions", (PyCFunction)UringApiRing_serve_completions, METH_NOARGS,
     "Serve completions until stop_serving is called. May start while "
     "wait() or poll() is already in the loop and joins that reap. "
     "The ring is running while this call, wait(), or poll() is inside. "
     "A callback must not call wait, "
     "poll, or serve_completions; that raises RuntimeError. A kernel wait that "
     "returns without a completion checks pending signals. On a worker "
     "thread that does nothing. On the main thread SIGINT raises "
     "KeyboardInterrupt."},
    {"stop_serving", (PyCFunction)UringApiRing_stop_serving, METH_NOARGS,
     "Ask completion workers to stop. Posts a NOP so a worker blocked in the kernel can exit. "
     "Does not end wait() or poll(): those calls leave on break_wait or their deadline. "
     "The flag stays set until reset_serving(). A serve that enters later returns."},
    {"reset_serving", (PyCFunction)UringApiRing_reset_serving, METH_NOARGS,
     "Clear the stop flag so serve_completions can block again. "
     "Raises RuntimeError while a worker is still inside."},
    {"create_buf_group", _PyCFunction_CAST(UringApiRing_create_buf_group), URING_API_METH_KEYWORDS,
     "Create a provided-buffer group for multishot receive operations."},
    {"create_buf_view", _PyCFunction_CAST(UringApiRing_create_buf_view), URING_API_METH_KEYWORDS,
     "Create a read-only leased view into a buffer group slot."},
    {"construct_recv", _PyCFunction_CAST(UringApiRing_construct_recv), URING_API_METH_KEYWORDS,
     "Construct a recv Completion without reserving an SQE.\n\n"
     "Binds the buffer, fd, flags, and user_data so reverse links can be armed\n"
     "before ring.prepare(...). flags is MSG_* plus optional POLL_FIRST;\n"
     "bit 0 is also MSG_OOB and is applied as ioprio, not OOB.\n"
     "Set Completion.callback after construct and before prepare.\n"
     "timeout is keyword-only sugar for Completion.timeout: a relative\n"
     "monotonic link timeout in seconds, or None. Truncated toward zero to\n"
     "nanoseconds. 0 arms an already-expired timer. Set or clear the\n"
     "attribute until prepare. prepare links that timeout to the operation\n"
     "it fills, for this recv and for every other kind. The timer CQE is\n"
     "discarded. res is the operation: a fired timer is -ECANCELED or\n"
     "-EINTR, the same as a cancel. Does not make the recv kernel-visible."},
    {"prepare_recv", _PyCFunction_CAST(UringApiRing_prepare_recv), URING_API_METH_KEYWORDS,
     "Construct and prepare a recv (construct_recv + prepare).\n\n"
     "callback is an optional per-SQ callable after user_data. None leaves\n"
     "the slot empty. False is rejected: recv cannot skip delivery.\n"
     "timeout stays keyword-only, the same Completion.timeout sugar.\n"
     "A timeout reserves two SQEs before either is filled. Neither is taken\n"
     "until both fit. A ring with fewer than two entries raises RuntimeError\n"
     "immediately. Otherwise making room uses the same stuck RuntimeError as\n"
     "one slot. An SQPOLL queue that is partly full sleeps until both slots\n"
     "are free; the poller wait runs only when the queue is completely full.\n"
     "A full queue submits to free both slots, then both are filled. A\n"
     "failed enter does not take either new slot and is OSError."},
    {"construct_recv_buf", _PyCFunction_CAST(UringApiRing_construct_recv_buf), URING_API_METH_KEYWORDS,
     "Construct a one-shot provided-buffer recv Completion without reserving an SQE."},
    {"prepare_recv_buf", _PyCFunction_CAST(UringApiRing_prepare_recv_buf), URING_API_METH_KEYWORDS,
     "Construct and prepare a provided-buffer recv (convenience for construct_recv_buf + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data. None leaves the slot empty."},
    {"construct_recv_multishot", _PyCFunction_CAST(UringApiRing_construct_recv_multishot), METH_FASTCALL,
     "Construct a multishot provided-buffer recv Completion without reserving an SQE.\n\n"
     "Positional only: fd, buf_group, flags=0, user_data=None, base_sequence=0.\n"
     "base_sequence seeds completion.sequence before prepare fills the SQE."},
    {"prepare_recv_multishot", _PyCFunction_CAST(UringApiRing_prepare_recv_multishot), METH_FASTCALL,
     "Construct and prepare a multishot provided-buffer recv (convenience for construct_recv_multishot + prepare).\n\n"
     "Positional only: fd, buf_group, flags=0, user_data=None, base_sequence=0, callback=None.\n"
     "callback stays after base_sequence so existing five-arg calls keep working."},
    {"construct_send", _PyCFunction_CAST(UringApiRing_construct_send), METH_FASTCALL,
     "Construct a send Completion without reserving an SQE.\n\n"
     "Positional only: fd, data, flags=0, user_data=None.\n"
     "Binds the buffer, fd, flags, and user_data so reverse links can be armed\n"
     "before ring.prepare(...). flags is MSG_* plus optional POLL_FIRST;\n"
     "bit 0 is also MSG_OOB and is applied as ioprio, not OOB.\n"
     "Does not make the send kernel-visible. Set Completion.callback before prepare."},
    {"construct_send_all", _PyCFunction_CAST(UringApiRing_construct_send_all), METH_FASTCALL,
     "Construct a send-all Completion without reserving an SQE.\n\n"
     "Positional only: fd, data, flags=0, user_data=None.\n"
     "Set Completion.callback or skip_all after construct and before prepare.\n"
     "One waitable that drains data with repeated send SQEs until the buffer is\n"
     "exhausted. Partial CQEs are consumed internally. Success res is total bytes.\n"
     "Completion.timeout, if set before prepare, is per leg: each submitted\n"
     "send gets a fresh relative timer of that duration, not a deadline for\n"
     "the whole drain."},
    {"construct_send_zc", _PyCFunction_CAST(UringApiRing_construct_send_zc), METH_FASTCALL,
     "Construct a zero-copy send Completion without reserving an SQE.\n\n"
     "Positional only: fd, data, flags=0, zc_flags=0, user_data=None.\n"
     "The operation CQE is the send result. The buffer stays exported until\n"
     "this Completion is destroyed, after the internal NOTIF, so\n"
     "memoryview.release() can fail once the send has completed. bytes cannot\n"
     "be overwritten; leave a mutable buffer unchanged until then."},
    {"prepare", _PyCFunction_CAST(UringApiRing_prepare), METH_FASTCALL,
     "Accept constructed Completions: fill SQEs, or park on a send-all-busy fd's\n"
     "conflict FIFO.\n\n"
     "Positional only: a Completion or a sequence of Completions.\n"
     "Accepts any constructed Completion, including cancel and poll_remove.\n"
     "Completion.timeout, when set, links a timeout SQE to the filled op.\n"
     "send_all links that same relative timeout again on each later leg.\n"
     "Both slots are reserved first. A ring that cannot hold two raises\n"
     "RuntimeError before any flush. A full queue submits to free both,\n"
     "then both are filled. A failed enter does not take either new slot\n"
     "and is OSError. A stuck poller is RuntimeError. Returns the number\n"
     "accepted (SQE fills and parks). A free slot is filled without an\n"
     "enter. Completion.prepared is true only after an SQE fill. On error\n"
     "the prefix of the sequence may already be accepted."},
    {"prepare_send", _PyCFunction_CAST(UringApiRing_prepare_send), METH_FASTCALL,
     "Construct and prepare a send operation (convenience for construct_send + prepare).\n\n"
     "Positional only: fd, data, flags=0, user_data=None, callback=None.\n"
     "callback is the per-SQ callable. A callable user_data is still only a token.\n"
     "False is rejected: send cannot skip delivery."},
    {"prepare_send_all", _PyCFunction_CAST(UringApiRing_prepare_send_all), METH_FASTCALL,
     "Construct and prepare a send-all (convenience for construct_send_all + prepare).\n\n"
     "Positional only: fd, data, flags=0, user_data=None, callback=None.\n"
     "False sets skip_all: no callback, and the handle is still returned."},
    {"prepare_send_zc", _PyCFunction_CAST(UringApiRing_prepare_send_zc), METH_FASTCALL,
     "Construct and prepare a zero-copy send (convenience for construct_send_zc + prepare).\n\n"
     "Positional only: fd, data, flags=0, zc_flags=0, user_data=None, callback=None.\n"
     "The operation CQE is the send result. The buffer stays exported until\n"
     "the Completion is destroyed, after the internal NOTIF, so\n"
     "memoryview.release() can fail once the send has completed. bytes cannot\n"
     "be overwritten; leave a mutable buffer unchanged until then."},
    {"construct_recvmsg", _PyCFunction_CAST(UringApiRing_construct_recvmsg), URING_API_METH_KEYWORDS,
     "Construct a recvmsg Completion without reserving an SQE."},
    {"prepare_recvmsg", _PyCFunction_CAST(UringApiRing_prepare_recvmsg), URING_API_METH_KEYWORDS,
     "Construct and prepare a recvmsg (convenience for construct_recvmsg + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_sendto", _PyCFunction_CAST(UringApiRing_construct_sendto), URING_API_METH_KEYWORDS,
     "Construct a sendto Completion without reserving an SQE."},
    {"prepare_sendto", _PyCFunction_CAST(UringApiRing_prepare_sendto), URING_API_METH_KEYWORDS,
     "Construct and prepare a sendto (convenience for construct_sendto + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_sendmsg", _PyCFunction_CAST(UringApiRing_construct_sendmsg), URING_API_METH_KEYWORDS,
     "Construct a sendmsg Completion without reserving an SQE."},
    {"prepare_sendmsg", _PyCFunction_CAST(UringApiRing_prepare_sendmsg), URING_API_METH_KEYWORDS,
     "Construct and prepare a sendmsg (convenience for construct_sendmsg + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_sendmsg_zc", _PyCFunction_CAST(UringApiRing_construct_sendmsg_zc), URING_API_METH_KEYWORDS,
     "Construct a zero-copy sendmsg Completion without reserving an SQE.\n\n"
     "The buffer stays exported until this Completion is destroyed, after\n"
     "the internal NOTIF. memoryview.release() can fail once the send\n"
     "result has been delivered. Leave a mutable buffer unchanged until then."},
    {"prepare_sendmsg_zc", _PyCFunction_CAST(UringApiRing_prepare_sendmsg_zc), URING_API_METH_KEYWORDS,
     "Construct and prepare a zero-copy sendmsg (convenience for construct_sendmsg_zc + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data.\n"
     "The buffer stays exported until the Completion is destroyed, after\n"
     "the internal NOTIF. memoryview.release() can fail once the send\n"
     "result has been delivered. Leave a mutable buffer unchanged until then."},
    {"construct_accept", _PyCFunction_CAST(UringApiRing_construct_accept), METH_FASTCALL,
     "Construct an accept Completion without reserving an SQE.\n\n"
     "Positional only: fd, flags=0, user_data=None."},
    {"prepare_accept", _PyCFunction_CAST(UringApiRing_prepare_accept), METH_FASTCALL,
     "Construct and prepare an accept (convenience for construct_accept + prepare).\n\n"
     "Positional only: fd, flags=0, user_data=None, callback=None.\n"
     "flags may include SOCK_NONBLOCK, SOCK_CLOEXEC, and ACCEPT_TCP_NODELAY.\n"
     "ACCEPT_TCP_NODELAY is not passed to accept4. On success the extension\n"
     "sets TCP_NODELAY before the fd is delivered."},
    {"construct_accept_multishot", _PyCFunction_CAST(UringApiRing_construct_accept_multishot), METH_FASTCALL,
     "Construct a multishot accept Completion without reserving an SQE.\n\n"
     "Positional only: fd, flags=0, user_data=None, base_sequence=0.\n"
     "base_sequence seeds completion.sequence before prepare fills the SQE."},
    {"prepare_accept_multishot", _PyCFunction_CAST(UringApiRing_prepare_accept_multishot), METH_FASTCALL,
     "Construct and prepare a multishot accept (convenience for construct_accept_multishot + prepare).\n\n"
     "Positional only: fd, flags=0, user_data=None, base_sequence=0, callback=None.\n"
     "callback stays after base_sequence so existing four-arg calls keep working.\n"
     "ACCEPT_TCP_NODELAY in flags sets TCP_NODELAY on each accepted fd,\n"
     "including a MORE leg, and is not passed to accept4."},
    {"construct_connect", _PyCFunction_CAST(UringApiRing_construct_connect), URING_API_METH_KEYWORDS,
     "Construct a connect Completion without reserving an SQE."},
    {"prepare_connect", _PyCFunction_CAST(UringApiRing_prepare_connect), URING_API_METH_KEYWORDS,
     "Construct and prepare a connect (convenience for construct_connect + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_poll", _PyCFunction_CAST(UringApiRing_construct_poll), METH_FASTCALL,
     "Construct a one-shot poll Completion without reserving an SQE.\n\n"
     "Positional only: fd, mask, user_data=None."},
    {"prepare_poll", _PyCFunction_CAST(UringApiRing_prepare_poll), METH_FASTCALL,
     "Construct and prepare a one-shot poll (convenience for construct_poll + prepare).\n\n"
     "Positional only: fd, mask, user_data=None, callback=None."},
    {"construct_poll_multishot", _PyCFunction_CAST(UringApiRing_construct_poll_multishot), METH_FASTCALL,
     "Construct a multishot poll Completion without reserving an SQE.\n\n"
     "Positional only: fd, mask, user_data=None, base_sequence=0."},
    {"prepare_poll_multishot", _PyCFunction_CAST(UringApiRing_prepare_poll_multishot), METH_FASTCALL,
     "Construct and prepare a multishot poll (convenience for construct_poll_multishot + prepare).\n\n"
     "Positional only: fd, mask, user_data=None, base_sequence=0, callback=None."},
    {"construct_poll_remove", _PyCFunction_CAST(UringApiRing_construct_poll_remove), METH_FASTCALL,
     "Construct a poll_remove Completion without reserving an SQE.\n\n"
     "Positional only: completion, user_data=None. Set skip_all after construct\n"
     "and before prepare if the poll_remove should stay silent. The target poll identity\n"
     "need not be prepared yet; prepare the poll first if you want one flush\n"
     "to publish both in order."},
    {"prepare_poll_remove", _PyCFunction_CAST(UringApiRing_prepare_poll_remove), METH_FASTCALL,
     "Construct and prepare a poll_remove (convenience for construct_poll_remove + prepare).\n\n"
     "Positional only: completion, user_data=None, callback=None. False sets skip_all."},
    {"prepare_poll_remove_nowait", _PyCFunction_CAST(UringApiRing_prepare_poll_remove_nowait), METH_FASTCALL,
     "Construct, prepare, and drop a nowait poll_remove. Returns None. Positional only."},
    {"construct_cancel", _PyCFunction_CAST(UringApiRing_construct_cancel), URING_API_METH_KEYWORDS,
     "Construct a cancel Completion without reserving an SQE.\n\n"
     "Positional: completion, user_data=None. Set skip_all after construct and\n"
     "before prepare if the cancel should stay silent. Keyword-only\n"
     "no_deliver_multi=False sets Completion.no_deliver_multi on the target\n"
     "before the cancel is built. That silences later CQEs only when the\n"
     "target is recv_multishot. The target identity is the constructed\n"
     "Completion; it need not be prepared or kernel-visible yet."},
    {"prepare_cancel", _PyCFunction_CAST(UringApiRing_prepare_cancel), URING_API_METH_KEYWORDS,
     "Construct and prepare a cancel (convenience for construct_cancel + prepare).\n\n"
     "callback is the optional argument after user_data. False sets skip_all\n"
     "and still returns the handle.\n"
     "Keyword-only no_deliver_multi=False sets Completion.no_deliver_multi on the\n"
     "target before the cancel SQE is submitted. Only a recv_multishot target drops\n"
     "later CQEs."},
    {"prepare_cancel_nowait", _PyCFunction_CAST(UringApiRing_prepare_cancel_nowait), URING_API_METH_KEYWORDS,
     "Construct, prepare, and drop a nowait cancel. Returns None. "
     "Keyword-only no_deliver_multi=False sets Completion.no_deliver_multi on the "
     "target before the cancel SQE is submitted. Only a recv_multishot target drops "
     "later CQEs. "
     "Lost-race acks (-ENOENT/-EALREADY) are silent; other res < 0 invoke nowait_error_handler."},
    {"abort_queue", (PyCFunction)UringApiRing_abort_queue, METH_O,
     "Mark the pipeline of a completion that is still on its per-fd queue, or\n"
     "of the send_all active on that queue, then cancel that send_all.\n\n"
     "The mark is set before the cancel, and SO_LINGER {1, 0} is set on the\n"
     "fd then. The option stays. A send_all that finishes successfully still\n"
     "leaves the fd abortive. The ring does not submit a close; the caller\n"
     "does. Returns True when a cancel was issued, False when the completion\n"
     "is not on a live pipeline or no send_all is in progress. A failure to\n"
     "post the cancel raises, with the mark and the option already set."},
    {"construct_shutdown", _PyCFunction_CAST(UringApiRing_construct_shutdown), METH_FASTCALL,
     "Construct a shutdown Completion without reserving an SQE.\n\n"
     "Positional only: fd, how, user_data=None. Set skip_all after construct\n"
     "and before prepare if the shutdown should stay silent."},
    {"prepare_shutdown", _PyCFunction_CAST(UringApiRing_prepare_shutdown), METH_FASTCALL,
     "Construct and prepare a shutdown (convenience for construct_shutdown + prepare).\n\n"
     "Positional only: fd, how, user_data=None, callback=None. False sets skip_all."},
    {"prepare_shutdown_nowait", _PyCFunction_CAST(UringApiRing_prepare_shutdown_nowait), METH_FASTCALL,
     "Construct, prepare, and drop a nowait shutdown. Returns None. Positional only."},
    {"construct_close", _PyCFunction_CAST(UringApiRing_construct_close), URING_API_METH_KEYWORDS,
     "Construct a close Completion without reserving an SQE.\n\n"
     "Positional: fd, user_data=None. Set skip_all after construct and before\n"
     "prepare if the close should stay silent; the handle can still cancel a\n"
     "parked close. Keyword-only abortive=False records an abortive close.\n"
     "That is a convenience for setsockopt(SOL_SOCKET,\n"
     "SO_LINGER) with l_onoff 1 and l_linger 0. The socket is unchanged until\n"
     "that close is accepted onto the conflict FIFO or an SQE. The caller can\n"
     "set the same option and use a normal close. This does not mark the fd."},
    {"prepare_close", _PyCFunction_CAST(UringApiRing_prepare_close), URING_API_METH_KEYWORDS,
     "Construct and prepare a close (convenience for construct_close + prepare).\n\n"
     "callback is the optional argument after user_data. False sets skip_all\n"
     "and still returns the handle.\n"
     "Keyword-only abortive=False. abortive=True is a convenience for\n"
     "setsockopt(SOL_SOCKET, SO_LINGER) with l_onoff 1 and l_linger 0, applied\n"
     "when the close is accepted onto the conflict FIFO or an SQE. The caller\n"
     "can set that option instead. It does not mark the fd. A setsockopt\n"
     "failure is ignored. The option is not cleared."},
    {"prepare_close_nowait", _PyCFunction_CAST(UringApiRing_prepare_close_nowait), URING_API_METH_KEYWORDS,
     "Construct, prepare, and drop a nowait close. Returns None.\n\n"
     "Keyword-only abortive=False. abortive=True is a convenience for\n"
     "setsockopt(SOL_SOCKET, SO_LINGER) when the close is accepted onto the\n"
     "conflict FIFO or an SQE. The caller can set that option instead. It does\n"
     "not mark the fd. When IORING_FEAT_CQE_SKIP is available, "
     "sets IOSQE_CQE_SKIP_SUCCESS so successful closes post no CQE."},
    {"construct_read", _PyCFunction_CAST(UringApiRing_construct_read), URING_API_METH_KEYWORDS,
     "Construct a file read Completion without reserving an SQE."},
    {"prepare_read", _PyCFunction_CAST(UringApiRing_prepare_read), URING_API_METH_KEYWORDS,
     "Construct and prepare a file read (convenience for construct_read + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_write", _PyCFunction_CAST(UringApiRing_construct_write), URING_API_METH_KEYWORDS,
     "Construct a file write Completion without reserving an SQE."},
    {"prepare_write", _PyCFunction_CAST(UringApiRing_prepare_write), URING_API_METH_KEYWORDS,
     "Construct and prepare a file write (convenience for construct_write + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_openat", _PyCFunction_CAST(UringApiRing_construct_openat), URING_API_METH_KEYWORDS,
     "Construct an openat Completion without reserving an SQE."},
    {"prepare_openat", _PyCFunction_CAST(UringApiRing_prepare_openat), URING_API_METH_KEYWORDS,
     "Construct and prepare an openat (convenience for construct_openat + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_statx", _PyCFunction_CAST(UringApiRing_construct_statx), URING_API_METH_KEYWORDS,
     "Construct a statx Completion without reserving an SQE."},
    {"prepare_statx", _PyCFunction_CAST(UringApiRing_prepare_statx), URING_API_METH_KEYWORDS,
     "Construct and prepare a statx (convenience for construct_statx + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_statx_fdsize", _PyCFunction_CAST(UringApiRing_construct_statx_fdsize), URING_API_METH_KEYWORDS,
     "Construct an fd-only statx Completion without reserving an SQE."},
    {"prepare_statx_fdsize", _PyCFunction_CAST(UringApiRing_prepare_statx_fdsize), URING_API_METH_KEYWORDS,
     "Construct and prepare fd-only statx (convenience for construct_statx_fdsize + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"construct_socket", _PyCFunction_CAST(UringApiRing_construct_socket), URING_API_METH_KEYWORDS,
     "Construct a socket-creation Completion without reserving an SQE."},
    {"prepare_socket", _PyCFunction_CAST(UringApiRing_prepare_socket), URING_API_METH_KEYWORDS,
     "Construct and prepare a socket creation (convenience for construct_socket + prepare).\n\n"
     "callback is the optional per-SQ callable after user_data."},
    {"break_wait", (PyCFunction)UringApiRing_break_wait, METH_NOARGS,
     "Latch the one leave flag for the host park, wait() or poll(), including "
     "a sole wait(). Broadcast, and post a NOP if that call is already inside "
     "io_uring_enter (no Completion object; tagged wake user_data). The call "
     "that sees the flag clears it on the way out, including a zero timeout. "
     "A service worker is not NOP'd. With skip_owner_break_wait (default, "
     "fixed at construction), a call from the thread that created the ring "
     "does nothing unless that thread is already inside wait() or poll(). It "
     "looks at queued work before it parks. A call from any other thread sets "
     "the same leave flag. Ring(skip_owner_break_wait=False) keeps the latch, "
     "including a call that arrives before another thread parks. stop_serving posts a "
     "NOP to kick a worker blocked in the kernel. It does not set this latch, so "
     "wait() and poll() keep going. NOP failure still succeeds after signalling."},
    {"note_driver_waiting", (PyCFunction)UringApiRing_note_driver_waiting, METH_O,
     "True or False. The host calls True before the submit that precedes a blocking "
     "wait(), and False after that wait returns. Nested with the mark wait() "
     "itself takes around the call. True also latches driver_blocks. This does not "
     "change the awake count or the publish floor. Before a blocking wait(), "
     "the last worker publishes. After that call drops the floor, a worker leaves "
     "the tail while the host is awake. False without a matching True raises "
     "ValueError. False does not clear the latch."},
    {"poll", _PyCFunction_CAST(UringApiRing_poll), URING_API_METH_KEYWORDS,
     "wait() that leaves when a copy is queued, without running a callback. "
     "The copy stays queued and the exit wakes a worker. A later wait() delivers "
     "it. Publishes the unpublished tail. timeout None has no deadline, "
     "0 peeks, and a positive value is the longest the call may block. It may "
     "return sooner. Uses the same reap loop as wait(), so the two cannot run "
     "together. It can run beside serve_completions(). A callback must not call "
     "wait, poll, or serve_completions. A peek that publishes a non-empty tail "
     "enters. An empty plain-ring tail does not enter, and that peek does not "
     "fail a setup flag. An enter the kernel rejects is OSError."},
    {"wait", _PyCFunction_CAST(UringApiRing_wait), URING_API_METH_KEYWORDS,
     "Host entry into the same reap loop as serve_completions(). The kernel "
     "waiter copies every ready completion, then every participant pulls "
     "one copy and runs the callback. With no service thread this call is "
     "the only participant. The ring is running for the whole call. A "
     "service thread may start during it. Publishes the unpublished tail. "
     "A positive timeout is the longest this call may block waiting. "
     "Callback delivery is outside that bound, so the call can run "
     "longer than the timeout. It may also return sooner. "
     "A zero timeout does not block. It peeks while the CQ still has "
     "completions, runs those callbacks, and returns when a peek finds "
     "none. A peek that returns EINTR checks signals and peeks again. "
     "That retry does not block. Blocking sleeps "
     "are sliced to 100ms so a signal can be checked between them. SIGINT raises "
     "KeyboardInterrupt. A handler that returns does not end the call. "
     "With auto_break, wait() returns after a delivered burst. "
     "Returns None. break_wait and the timeout are the same return. "
     "A completion with its own callback is delivered to that callable. "
     "Otherwise the ring callback runs. A completion with neither raises "
     "RuntimeError when it is delivered. "
     "A callback must not call wait, poll, or serve_completions. "
     "At most one host wait can be in the loop. "
     "A timeout of None or greater than zero latches driver_blocks and drops "
     "the publish floor to 0. That drop sticks. A zero timeout "
     "does neither, and does not count as sleep."},
    {"__enter__", (PyCFunction)UringApiRing_enter, METH_NOARGS, NULL},
    {"__exit__", (PyCFunction)UringApiRing_exit, METH_VARARGS, NULL},
    {NULL, NULL, 0, NULL}};

static PyGetSetDef UringApiRing_getset[] = {
    {"fd", (getter)UringApiRing_get_fd, NULL, NULL, NULL},
    {"features", (getter)UringApiRing_get_features, NULL, NULL, NULL},
    {"sq_entries", (getter)UringApiRing_get_sq_entries, NULL, NULL, NULL},
    {"cq_entries", (getter)UringApiRing_get_cq_entries, NULL, NULL, NULL},
    {"closed", (getter)UringApiRing_get_closed, NULL, NULL, NULL},
    {"running", (getter)UringApiRing_get_running, NULL, "True while wait(), poll(), or serve_completions() is inside.",
     NULL},
    {"server_count", (getter)UringApiRing_get_server_count, NULL,
     "How many serve_completions() calls are inside. wait() and poll() are not counted.", NULL},
    {"driver_waiting", (getter)UringApiRing_get_driver_waiting, NULL,
     "True while the host is inside wait() or a note_driver_waiting span.", NULL},
    {"driver_blocks", (getter)UringApiRing_get_driver_blocks, NULL,
     "True after the host has blocked in wait() with a timeout other than zero, "
     "or has called note_driver_waiting(True). Stays true. A zero timeout does not set it.",
     NULL},
    {"skip_owner_break_wait", (getter)UringApiRing_get_skip_owner_break_wait, NULL,
     "Fixed at construction (default true). When true, break_wait() from the thread that "
     "created the ring does nothing unless that thread is already inside wait(). "
     "It looks at queued work before it parks. Pass false when another thread will wait() "
     "and this thread must arm that wake before the other thread parks. The "
     "latch sticks if it arrives first. stop_serving still posts a NOP for a worker. "
     "It does not set the leave flag.",
     NULL},
    {"auto_break", (getter)UringApiRing_get_auto_break, NULL,
     "Fixed at construction (default false). When true, a user-visible "
     "callback latches the same leave as break_wait() once the copy queue "
     "is empty. A later silent copy can be the delivery that empties it. "
     "A callback that raises still counts. wait() then returns. A worker "
     "delivery wakes the host park. A silent-only burst does not latch. "
     "poll() does not deliver, so it is unchanged.",
     NULL},
    {"always_submit", (getter)UringApiRing_get_always_submit, NULL,
     "Fixed at construction. Omitted, the value follows SQPOLL: true when "
     "that setup bit is set, false otherwise. When true, filling an SQE also "
     "publishes the unpublished tail. On SQPOLL that publish is a tail store; "
     "on a plain ring it is an enter. Pass false to keep lazy publish on "
     "SQPOLL. A parked conflict-FIFO op is not filled yet, so it is not "
     "published until a later copy.",
     NULL},
    {"callback", (getter)UringApiRing_get_callback, (setter)UringApiRing_set_callback, NULL, NULL},
    {"exception_handler", (getter)UringApiRing_get_exception_handler, (setter)UringApiRing_set_exception_handler, NULL,
     NULL},
    {"nowait_error_handler", (getter)UringApiRing_get_nowait_error_handler,
     (setter)UringApiRing_set_nowait_error_handler,
     "Optional hook(context) when a nowait CQE fails (res < 0). Cancel -ENOENT/-EALREADY are not "
     "failures. Context keys: message, ring, res, flags, kind (COMPLETION_KIND_*), fd (advisory int or "
     "None). Invoked after CQ drain (not under the drain lock). Must not re-enter ring wait/serve. If "
     "the hook raises, exception_handler is invoked.",
     NULL},
    {NULL, NULL, NULL, NULL, NULL}};

PyTypeObject UringApiRing_Type = {
    PyVarObject_HEAD_INIT(NULL, 0).tp_name = "_uring_api.Ring",
    .tp_basicsize = sizeof(UringApiRing),
    .tp_dealloc = (destructor)UringApiRing_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC,
    .tp_traverse = (traverseproc)UringApiRing_traverse,
    .tp_clear = (inquiry)UringApiRing_clear,
    .tp_doc = "io_uring ring",
    .tp_methods = UringApiRing_methods,
    .tp_getset = UringApiRing_getset,
    .tp_init = (initproc)UringApiRing_init,
    .tp_new = UringApiRing_new,
};
