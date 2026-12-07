/*
 * Ring lifecycle methods for the _uring_api extension.
 */

#include "uring_api_ring.h"

#include <errno.h>
#include <stdlib.h>

#include "uring_api_bufgroup.h"
#include "uring_api_bufview.h"
#include "uring_api_construct.h"
#include "uring_api_core.h"
#include "uring_api_dispatch.h"
#include "uring_api_fd_table.h"
#include "uring_api_park.h"
#include "uring_api_prepare.h"

PyObject *UringApiRing_new(PyTypeObject *type, PyObject *args, PyObject *kwargs) {
    UringApiRing *self = (UringApiRing *)type->tp_alloc(type, 0);

    (void)args;
    (void)kwargs;
    if (!self) {
        return NULL;
    }

#ifdef URING_API_USE_PYTHREAD_RING_LOCK
    self->ring_lock = PyThread_allocate_lock();
    if (!self->ring_lock) {
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
#endif
    if (pthread_mutex_init(&self->cqe_mu, NULL) != 0) {
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
        PyThread_free_lock(self->ring_lock);
        self->ring_lock = NULL;
#endif
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    if (pthread_cond_init(&self->cqe_cv, NULL) != 0) {
        pthread_mutex_destroy(&self->cqe_mu);
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
        PyThread_free_lock(self->ring_lock);
        self->ring_lock = NULL;
#endif
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
    self->cqe_waiting = 0;
    self->cqe_unblocked = 1;
    self->publish_threshold = URING_API_DEFAULT_PUBLISH_THRESHOLD;
    self->publish_interval_ns = 0;
    self->last_publish_ns = 0;
#ifdef URING_API_USE_PYTHREAD_MUTEX
    self->refcount_mutex = PyThread_allocate_lock();
    if (!self->refcount_mutex) {
        pthread_cond_destroy(&self->cqe_cv);
        pthread_mutex_destroy(&self->cqe_mu);
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
        PyThread_free_lock(self->ring_lock);
        self->ring_lock = NULL;
#endif
        PyErr_NoMemory();
        PyObject_GC_Del(self);
        return NULL;
    }
#endif
    if (UringApiIdlePark_init(&self->idle) < 0) {
#ifdef URING_API_USE_PYTHREAD_MUTEX
        PyThread_free_lock(self->refcount_mutex);
        self->refcount_mutex = NULL;
#endif
        pthread_cond_destroy(&self->cqe_cv);
        pthread_mutex_destroy(&self->cqe_mu);
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
        PyThread_free_lock(self->ring_lock);
        self->ring_lock = NULL;
#endif
        PyObject_GC_Del(self);
        return NULL;
    }
    self->setup_flags = 0;
    ring_submission_policy_apply(self, 1, 1);
    self->sq_waitable = false;
    self->skip_owner_break_wait = true;
    return (PyObject *)self;
}

/* omitted argument. an explicit Ring(publish_threshold=) wins, including 0.
 * otherwise URING_API_PUBLISH_THRESHOLD, then the built-in default. */
static int publish_threshold_value(PyObject *threshold_obj, unsigned int *out) {
    const char *env;
    char *end = NULL;
    unsigned long value;

    if (threshold_obj != NULL) {
        if (!PyLong_Check(threshold_obj)) {
            PyErr_SetString(PyExc_TypeError, "publish_threshold must be an int");
            return -1;
        }
        value = PyLong_AsUnsignedLong(threshold_obj);
        if (value == (unsigned long)-1 && PyErr_Occurred()) {
            PyErr_Clear();
            PyErr_SetString(PyExc_ValueError, "publish_threshold must be between 0 and UINT_MAX");
            return -1;
        }
        if (value > UINT_MAX) {
            PyErr_SetString(PyExc_ValueError, "publish_threshold must be between 0 and UINT_MAX");
            return -1;
        }
        *out = (unsigned int)value;
        return 0;
    }
    env = getenv("URING_API_PUBLISH_THRESHOLD");
    if (env == NULL || env[0] == '\0') {
        *out = URING_API_DEFAULT_PUBLISH_THRESHOLD;
        return 0;
    }
    if (env[0] == '-') {
        PyErr_SetString(PyExc_ValueError, "URING_API_PUBLISH_THRESHOLD must be an integer from 0 to UINT_MAX");
        return -1;
    }
    errno = 0;
    value = strtoul(env, &end, 10);
    if (errno != 0 || end == env || *end != '\0' || value > UINT_MAX) {
        PyErr_SetString(PyExc_ValueError, "URING_API_PUBLISH_THRESHOLD must be an integer from 0 to UINT_MAX");
        return -1;
    }
    *out = (unsigned int)value;
    return 0;
}

/* seconds to nanoseconds. 0 stays 0. a positive value below 1 ns is 1,
 * so it does not disable the bound. caller has rejected nan, inf, and
 * a negative. */
static uint64_t publish_interval_ns_from_seconds(double seconds) {
    double ns;

    if (seconds == 0.0) {
        return 0;
    }
    ns = seconds * 1000000000.0;
    if (ns < 1.0) {
        return 1;
    }
    ns += 0.5;
    if (ns >= 18446744073709551616.0) {
        return UINT64_MAX;
    }
    return (uint64_t)ns;
}

/* omitted argument. an explicit Ring(publish_interval=) wins, including 0.
 * otherwise URING_API_PUBLISH_INTERVAL, then 0. stored as nanoseconds. */
static int publish_interval_value(PyObject *interval_obj, uint64_t *out) {
    const char *env;
    char *end = NULL;
    double seconds;

    if (interval_obj != NULL) {
        if (PyFloat_Check(interval_obj)) {
            seconds = PyFloat_AsDouble(interval_obj);
        } else if (PyLong_Check(interval_obj)) {
            seconds = PyLong_AsDouble(interval_obj);
            if (seconds == -1.0 && PyErr_Occurred()) {
                PyErr_SetString(PyExc_ValueError, "publish_interval must be a non-negative finite number of seconds");
                return -1;
            }
        } else {
            PyErr_SetString(PyExc_TypeError, "publish_interval must be a float");
            return -1;
        }
        if (seconds != seconds || seconds < 0.0 || seconds > 1.0e10) {
            PyErr_SetString(PyExc_ValueError, "publish_interval must be a non-negative finite number of seconds");
            return -1;
        }
        *out = publish_interval_ns_from_seconds(seconds);
        return 0;
    }
    env = getenv("URING_API_PUBLISH_INTERVAL");
    if (env == NULL || env[0] == '\0') {
        *out = 0;
        return 0;
    }
    errno = 0;
    seconds = strtod(env, &end);
    if (errno != 0 || end == env || *end != '\0' || seconds != seconds || seconds < 0.0 || seconds > 1.0e10) {
        PyErr_SetString(PyExc_ValueError, "URING_API_PUBLISH_INTERVAL must be a non-negative finite number of seconds");
        return -1;
    }
    *out = publish_interval_ns_from_seconds(seconds);
    return 0;
}

int UringApiRing_init(UringApiRing *self, PyObject *args, PyObject *kwargs) {
    static char *keywords[] = {"entries",
                               "flags",
                               "auto_submit",
                               "cq_entries",
                               "skip_owner_break_wait",
                               "make_room",
                               "publish_threshold",
                               "publish_interval",
                               NULL};
    struct io_uring_params params;
    unsigned long entries_value = 8;
    unsigned long flags_value = 0;
    unsigned long cq_entries_value;
    unsigned int entries;
    unsigned int flags;
    unsigned int publish_threshold = URING_API_DEFAULT_PUBLISH_THRESHOLD;
    uint64_t publish_interval_ns = 0;
    int auto_submit = 1;
    int skip_owner_break_wait = 1;
    int make_room = 1;
    PyObject *flags_obj = NULL;
    PyObject *cq_entries_obj = NULL;
    PyObject *threshold_obj = NULL;
    PyObject *interval_obj = NULL;
    int ret;
    int failed = 0;

    /* flags is an object so an omitted argument is distinct from flags=0.
     * omitted means IORING_SETUP_SQPOLL. an explicit integer is used as
     * given, including 0. the C API passes that integer positionally.
     * publish_threshold and publish_interval are the same shape: omitted
     * reads the environment, and an explicit 0 disables that bound. */
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|kOpOppOO", keywords, &entries_value, &flags_obj, &auto_submit,
                                     &cq_entries_obj, &skip_owner_break_wait, &make_room, &threshold_obj,
                                     &interval_obj)) {
        return -1;
    }
    if (publish_threshold_value(threshold_obj, &publish_threshold) < 0) {
        return -1;
    }
    if (publish_interval_value(interval_obj, &publish_interval_ns) < 0) {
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

    if (delivery_check_not_running(self) < 0) {
        return -1;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->initialized) {
        if (ring_sqpoll_drain_published(self) < 0) {
            failed = 1;
        } else {
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
        }
    }
    if (!failed) {
        self->receive_state = URING_API_RECEIVE_IDLE;
        self->delivery_stop_requested = false;
        self->delivery_active_workers = 0;
        self->next_buf_group = 1;
        self->setup_flags = flags;
        self->owner_thread_id = 0;
        ring_submission_policy_apply(self, auto_submit, make_room);
        self->sq_waitable = false;
        self->skip_owner_break_wait = skip_owner_break_wait != 0;
        self->cqe_queue.items = NULL;
        self->cqe_queue.head = 0;
        self->cqe_queue.count = 0;
        self->cqe_queue.cap = 0;
        self->cqe_waiting = 0;
        self->cqe_unblocked = 1;
        self->publish_threshold = publish_threshold;
        self->publish_interval_ns = publish_interval_ns;
        /* start the interval at open, so the first callback does not
         * see a tail that has been waiting since the epoch. a real
         * publish replaces this. */
        self->last_publish_ns = ring_monotonic_ns();
        self->cqe_wake_sticky = 0;
        self->cqe_waiter_in_enter = 0;
        self->wait_in_loop = 0;
        self->owner_in_wait_idle = 0;
        self->wait_leave = 0;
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
            int errnum = normalize_ret_errno(ret);
            errno = errnum;
            PyErr_SetFromErrno(PyExc_OSError);
            failed = 1;
        } else {
            self->initialized = true;
            /* kernel SINGLE_ISSUER owner is the creating task; record it always. */
            self->owner_thread_id = (unsigned long long)PyThread_get_thread_ident();
        }
    }
    Py_END_CRITICAL_SECTION();

    return failed ? -1 : 0;
}

void UringApiRing_dealloc(UringApiRing *self) {
    PyObject_GC_UnTrack(self);
    (void)UringApiRing_stop_delivery(self);
    if (self->initialized) {
        Py_BEGIN_CRITICAL_SECTION(self);
        if (self->initialized) {
            /* best effort. dealloc cannot report a stuck poller, and the
             * ring must still be unmapped. */
            if (ring_sqpoll_drain_published(self) < 0) {
                PyErr_Clear();
            }
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
        }
        Py_END_CRITICAL_SECTION();
    }
    (void)UringApiRing_clear(self);
    UringApiRing_clear_free_buf_group_ids(self);
    cqe_fifo_clear(&self->cqe_queue);
    self->c_delivery_callback = NULL;
    self->c_delivery_callback_user_data = NULL;
    pthread_cond_destroy(&self->cqe_cv);
    pthread_mutex_destroy(&self->cqe_mu);
#ifdef URING_API_USE_PYTHREAD_MUTEX
    if (self->refcount_mutex) {
        PyThread_free_lock(self->refcount_mutex);
        self->refcount_mutex = NULL;
    }
#endif
    UringApiIdlePark_fini(&self->idle);
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
    if (self->ring_lock) {
        PyThread_free_lock(self->ring_lock);
        self->ring_lock = NULL;
    }
#endif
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

    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->wait_in_loop) {
        PyErr_SetString(PyExc_RuntimeError, "cannot close while a wait is active");
        failed = 1;
    }
    Py_END_CRITICAL_SECTION();
    if (failed) {
        return NULL;
    }
    if (delivery_check_not_running(self) < 0) {
        return NULL;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->initialized) {
        /* SQPOLL: queue_exit drops a tail the poller has not consumed.
         * wait for that issued tail. an unpublished sqe_tail stays dropped.
         * on timeout the ring stays open so the caller can retry. */
        if (ring_sqpoll_drain_published(self) < 0) {
            failed = 1;
        } else {
            io_uring_queue_exit(&self->ring);
            self->initialized = false;
        }
    }
    if (!failed) {
        self->receive_state = URING_API_RECEIVE_IDLE;
        self->delivery_stop_requested = false;
        self->delivery_active_workers = 0;
        self->next_buf_group = 1;
        UringApiRing_clear_free_buf_group_ids(self);
        self->setup_flags = 0;
        self->owner_thread_id = 0;
    }
    Py_END_CRITICAL_SECTION();
    if (failed) {
        return NULL;
    }
    /* wake any host-side idle park after the ring is no longer open. */
    UringApiIdlePark_signal(&self->idle);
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
    if (self->receive_state == URING_API_RECEIVE_DELIVERING) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_pending_count(UringApiRing *self, PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLong(ring_pending_count(self));
}

static PyObject *UringApiRing_get_auto_submit(UringApiRing *self, void *closure) {
    int enabled;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    enabled = self->submission_policy.auto_submit;
    Py_END_CRITICAL_SECTION();
    if (enabled) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_publish_threshold(UringApiRing *self, void *closure) {
    unsigned int value;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    value = self->publish_threshold;
    Py_END_CRITICAL_SECTION();
    return PyLong_FromUnsignedLong(value);
}

static PyObject *UringApiRing_get_publish_interval(UringApiRing *self, void *closure) {
    uint64_t ns;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    ns = self->publish_interval_ns;
    Py_END_CRITICAL_SECTION();
    return PyFloat_FromDouble((double)ns / 1000000000.0);
}

static PyObject *UringApiRing_get_make_room(UringApiRing *self, void *closure) {
    int enabled;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    enabled = self->submission_policy.make_room;
    Py_END_CRITICAL_SECTION();
    if (enabled) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_skip_owner_break_wait(UringApiRing *self, void *closure) {
    int enabled;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    enabled = self->skip_owner_break_wait;
    Py_END_CRITICAL_SECTION();
    if (enabled) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiRing_get_callback(UringApiRing *self, void *closure) {
    PyObject *callback;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    callback = Py_XNewRef(self->delivery_callback);
    Py_END_CRITICAL_SECTION();
    if (!callback) {
        Py_RETURN_NONE;
    }
    return callback;
}

int UringApiRing_set_callback(UringApiRing *self, PyObject *value, void *closure) {
    PyObject *callback;
    PyObject *old_callback = NULL;
    int ret = 0;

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
    Py_BEGIN_CRITICAL_SECTION(self);
    if (delivery_is_running_locked(self)) {
        PyErr_SetString(PyExc_RuntimeError, "cannot change callback while completion service is active");
        ret = -1;
    } else {
        old_callback = self->delivery_callback;
        self->delivery_callback = callback;
        callback = NULL;
    }
    Py_END_CRITICAL_SECTION();
    Py_XDECREF(callback);
    Py_XDECREF(old_callback);
    return ret;
}

static PyObject *UringApiRing_get_exception_handler(UringApiRing *self, void *closure) {
    PyObject *handler;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    handler = Py_XNewRef(self->delivery_exception_handler);
    Py_END_CRITICAL_SECTION();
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
    Py_BEGIN_CRITICAL_SECTION(self);
    old_handler = self->delivery_exception_handler;
    self->delivery_exception_handler = handler;
    handler = NULL;
    Py_END_CRITICAL_SECTION();
    Py_XDECREF(handler);
    Py_XDECREF(old_handler);
    return ret;
}

static PyObject *UringApiRing_get_nowait_error_handler(UringApiRing *self, void *closure) {
    PyObject *handler;

    (void)closure;
    Py_BEGIN_CRITICAL_SECTION(self);
    handler = Py_XNewRef(self->nowait_error_handler);
    Py_END_CRITICAL_SECTION();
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
    Py_BEGIN_CRITICAL_SECTION(self);
    old_handler = self->nowait_error_handler;
    self->nowait_error_handler = handler;
    handler = NULL;
    Py_END_CRITICAL_SECTION();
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
        stats_dict_put(dict, "wait_front_events", stats.wait_front_events) < 0 ||
        stats_dict_put(dict, "wait_front_cqes", stats.wait_front_cqes) < 0 ||
        stats_dict_put(dict, "wait_back_events", stats.wait_back_events) < 0 ||
        stats_dict_put(dict, "wait_back_cqes", stats.wait_back_cqes) < 0 ||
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

    Py_BEGIN_CRITICAL_SECTION(self);
    if (ring_check_open(self) < 0) {
        failed = 1;
    } else if (ring_flush_pending(self, &submitted) < 0) {
        failed = 1;
    }
    Py_END_CRITICAL_SECTION();

    if (failed) {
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
    Py_BEGIN_CRITICAL_SECTION(self);
    if (ring_check_open(self) < 0) {
        failed = 1;
    } else {
        found = fd_table_abort_pipeline(self, completion, &active);
    }
    Py_END_CRITICAL_SECTION();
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
     "main is the owning thread: submit(), the flush ring.wait() does\n"
     "before harvest and after its own burst, the submit() a host does\n"
     "before wait_idle, and a blocking wait_idle that publishes because it\n"
     "would leave nobody awake. A zero timeout does not enter. poll() does\n"
     "not submit. worker is a non-owner publish when that sleep would leave\n"
     "nobody awake: a serve_completions thread, a non-owner wait_idle, and a\n"
     "non-owner break_wait NOP. The whole tail goes out, including a\n"
     "nowait-only queue and a send-all next leg. An empty queue does not\n"
     "enter. auto_submit, publish_threshold, and publish_interval are not\n"
     "consulted. submit_sq_full is a make-room flush because the submission\n"
     "queue had no free slot, on any thread.\n"
     "sqes/events is the average batch. sqe is not the sum of submit_*_sqes:\n"
     "the difference is SQEs not yet published.\n\n"
     "wait_calls is every Ring.wait() that reached the reap, and every\n"
     "wait_idle(). Empty calls count.\n"
     "poll() and serve_completions are not included. wait_front_* is a\n"
     "reap by that wait() or wait_idle() that got a CQE.\n"
     "wait_back_* is the serve_completions reaper. One event is a reap that\n"
     "returned a CQE, and *_cqes is how many that drain consumed (following\n"
     "peeks are not extra events). An empty wait is not an event. cqe equals\n"
     "wait_front_cqes +\n"
     "wait_back_cqes, apart from sampling skew. cq_overflow is the kernel\n"
     "overflow count at this call, or 0 after close.\n\n"
     "Counters only increase. Subtract two snapshots; there is no reset.\n"
     "cqe and the wait_* fields are sampled from the unique waiter and may be\n"
     "one completion off the submission-side fields."},
    {"submit", (PyCFunction)UringApiRing_submit, METH_NOARGS,
     "Flush prepared SQEs to the kernel. Returns the number of SQEs submitted "
     "(may be 0). With IORING_SETUP_SQPOLL the call is unconditional and the "
     "return is how many SQEs liburing copied on this call, not how many the "
     "kernel thread has not consumed. A copy of nothing returns 0. The count includes those flushed to make room while "
     "filling a parked "
     "send-all next-leg. prepare_* fills SQEs; call submit() when "
     "you want them to run, or rely on wait() which flushes a caller prepare "
     "first when auto_submit is true (default). A send-all next leg, and a "
     "copy off a per-fd FIFO, are published from that wait "
     "even when auto_submit is false. An application SQE already queued "
     "can go out with that publish. A setup flag the kernel rejects is OSError. "
     "A serve_completions thread publishes the whole tail only when its "
     "sleep would leave nobody awake. A blocking wait_idle uses that same "
     "loop and drops the count for each sleep, then puts it back on wake. "
     "With no service thread it is the only participant, so those sleeps "
     "publish. A zero timeout does not, "
     "and a callback that is still running does not either. That includes a "
     "nowait-only queue and a send-all next leg. It does not read "
     "auto_submit, publish_threshold, or publish_interval, and it does "
     "not open wait_idle. An empty queue does not enter. A lone wait() "
     "still consults auto_submit and publishes after its own burst. "
     "prepare() only fills. When make_room is on and "
     "the SQ is full, prepare also flushes to make room. On a lone wait(), "
     "a send-all next leg flushes even when make_room is off. While "
     "serve_completions is running that leg follows make_room, the same as "
     "a caller prepare. The send-all completion copies its conflict FIFO "
     "the same way, until the next send-all or until the FIFO is empty. "
     "A failed copy leaves the head queued and raises. "
     "The library does not complete those parked operations or wait for "
     "pending_count to reach 0. submit() "
     "publishes SQEs already in the queue and never raises "
     "SubmissionQueueFull."},
    {"serve_completions", (PyCFunction)UringApiRing_serve_completions, METH_NOARGS,
     "Serve completions until stop_serving is called. A kernel wait that "
     "returns without a completion checks pending signals. On a worker "
     "thread that does nothing. On the main thread SIGINT raises "
     "KeyboardInterrupt."},
    {"stop_serving", (PyCFunction)UringApiRing_stop_serving, METH_NOARGS, "Ask completion workers to stop."},
    {"reset_serving", (PyCFunction)UringApiRing_reset_serving, METH_NOARGS, "Clear the completion service stop flag."},
    {"create_buf_group", _PyCFunction_CAST(UringApiRing_create_buf_group), URING_API_METH_KEYWORDS,
     "Create a provided-buffer group for multishot receive operations."},
    {"create_buf_view", _PyCFunction_CAST(UringApiRing_create_buf_view), URING_API_METH_KEYWORDS,
     "Create a read-only leased view into a buffer group slot."},
    {"construct_recv", _PyCFunction_CAST(UringApiRing_construct_recv), URING_API_METH_KEYWORDS,
     "Construct a recv Completion without reserving an SQE.\n\n"
     "Binds the buffer, fd, flags, and user_data so reverse links can be armed\n"
     "before ring.prepare(...). flags is MSG_* plus optional POLL_FIRST;\n"
     "bit 0 is also MSG_OOB and is applied as ioprio, not OOB.\n"
     "timeout is keyword-only sugar for Completion.timeout: a relative\n"
     "monotonic link timeout in seconds, or None. Truncated toward zero to\n"
     "nanoseconds. 0 arms an already-expired timer. Set or clear the\n"
     "attribute until prepare. prepare links that timeout to the operation\n"
     "it fills, for this recv and for every other kind. The timer CQE is\n"
     "discarded. res is the operation: a fired timer is -ECANCELED or\n"
     "-EINTR, the same as a cancel. Does not make the recv kernel-visible."},
    {"prepare_recv", _PyCFunction_CAST(UringApiRing_prepare_recv), URING_API_METH_KEYWORDS,
     "Construct and prepare a recv (construct_recv + prepare).\n\n"
     "timeout is the same Completion.timeout sugar as construct_recv.\n"
     "A timeout reserves two SQEs before either is filled. Neither is taken\n"
     "until both fit. A ring with fewer than two entries raises RuntimeError\n"
     "immediately. Otherwise making room uses the same stuck RuntimeError as\n"
     "one slot. An SQPOLL queue that is partly full sleeps until both slots\n"
     "are free; the poller wait runs only when the queue is completely full.\n"
     "SubmissionQueueFull means this call was not allowed to enter and the\n"
     "ring can hold the pair."},
    {"construct_recv_buf", _PyCFunction_CAST(UringApiRing_construct_recv_buf), URING_API_METH_KEYWORDS,
     "Construct a one-shot provided-buffer recv Completion without reserving an SQE."},
    {"prepare_recv_buf", _PyCFunction_CAST(UringApiRing_prepare_recv_buf), URING_API_METH_KEYWORDS,
     "Construct and prepare a provided-buffer recv (convenience for construct_recv_buf + prepare)."},
    {"construct_recv_multishot", _PyCFunction_CAST(UringApiRing_construct_recv_multishot), METH_FASTCALL,
     "Construct a multishot provided-buffer recv Completion without reserving an SQE.\n\n"
     "Positional only: fd, buf_group, flags=0, user_data=None, base_sequence=0.\n"
     "base_sequence seeds completion.sequence before prepare fills the SQE."},
    {"prepare_recv_multishot", _PyCFunction_CAST(UringApiRing_prepare_recv_multishot), METH_FASTCALL,
     "Construct and prepare a multishot provided-buffer recv (convenience for construct_recv_multishot + prepare).\n\n"
     "Positional only: fd, buf_group, flags=0, user_data=None, base_sequence=0."},
    {"construct_send", _PyCFunction_CAST(UringApiRing_construct_send), METH_FASTCALL,
     "Construct a send Completion without reserving an SQE.\n\n"
     "Positional only: fd, data, flags=0, user_data=None.\n"
     "Binds the buffer, fd, flags, and user_data so reverse links can be armed\n"
     "before ring.prepare(...). flags is MSG_* plus optional POLL_FIRST;\n"
     "bit 0 is also MSG_OOB and is applied as ioprio, not OOB.\n"
     "Does not make the send kernel-visible."},
    {"construct_send_all", _PyCFunction_CAST(UringApiRing_construct_send_all), METH_FASTCALL,
     "Construct a send-all Completion without reserving an SQE.\n\n"
     "Positional only: fd, data, flags=0, user_data=None.\n"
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
     "Both slots are reserved first; a shortfall leaves the queue unchanged.\n"
     "Returns the number accepted (SQE fills and parks). Does not submit;\n"
     "wait()/submit() flush (or a full queue flushes when make_room is on and\n"
     "the SQ is full). Completion.prepared is true only after an SQE fill.\n"
     "make_room off and a full SQ raises SubmissionQueueFull.\n"
     "A free slot is still filled. An enter the kernel rejects is OSError.\n"
     "On error the prefix of the sequence may already be accepted."},
    {"prepare_send", _PyCFunction_CAST(UringApiRing_prepare_send), METH_FASTCALL,
     "Construct and prepare a send operation (convenience for construct_send + prepare)."},
    {"prepare_send_all", _PyCFunction_CAST(UringApiRing_prepare_send_all), METH_FASTCALL,
     "Construct and prepare a send-all (convenience for construct_send_all + prepare)."},
    {"prepare_send_zc", _PyCFunction_CAST(UringApiRing_prepare_send_zc), METH_FASTCALL,
     "Construct and prepare a zero-copy send (convenience for construct_send_zc + prepare).\n\n"
     "The operation CQE is the send result. The buffer stays exported until\n"
     "the Completion is destroyed, after the internal NOTIF, so\n"
     "memoryview.release() can fail once the send has completed. bytes cannot\n"
     "be overwritten; leave a mutable buffer unchanged until then."},
    {"construct_recvmsg", _PyCFunction_CAST(UringApiRing_construct_recvmsg), URING_API_METH_KEYWORDS,
     "Construct a recvmsg Completion without reserving an SQE."},
    {"prepare_recvmsg", _PyCFunction_CAST(UringApiRing_prepare_recvmsg), URING_API_METH_KEYWORDS,
     "Construct and prepare a recvmsg (convenience for construct_recvmsg + prepare)."},
    {"construct_sendto", _PyCFunction_CAST(UringApiRing_construct_sendto), URING_API_METH_KEYWORDS,
     "Construct a sendto Completion without reserving an SQE."},
    {"prepare_sendto", _PyCFunction_CAST(UringApiRing_prepare_sendto), URING_API_METH_KEYWORDS,
     "Construct and prepare a sendto (convenience for construct_sendto + prepare)."},
    {"construct_sendmsg", _PyCFunction_CAST(UringApiRing_construct_sendmsg), URING_API_METH_KEYWORDS,
     "Construct a sendmsg Completion without reserving an SQE."},
    {"prepare_sendmsg", _PyCFunction_CAST(UringApiRing_prepare_sendmsg), URING_API_METH_KEYWORDS,
     "Construct and prepare a sendmsg (convenience for construct_sendmsg + prepare)."},
    {"construct_sendmsg_zc", _PyCFunction_CAST(UringApiRing_construct_sendmsg_zc), URING_API_METH_KEYWORDS,
     "Construct a zero-copy sendmsg Completion without reserving an SQE.\n\n"
     "The buffer stays exported until this Completion is destroyed, after\n"
     "the internal NOTIF. memoryview.release() can fail once the send\n"
     "result has been delivered. Leave a mutable buffer unchanged until then."},
    {"prepare_sendmsg_zc", _PyCFunction_CAST(UringApiRing_prepare_sendmsg_zc), URING_API_METH_KEYWORDS,
     "Construct and prepare a zero-copy sendmsg (convenience for construct_sendmsg_zc + prepare).\n\n"
     "The buffer stays exported until the Completion is destroyed, after\n"
     "the internal NOTIF. memoryview.release() can fail once the send\n"
     "result has been delivered. Leave a mutable buffer unchanged until then."},
    {"construct_accept", _PyCFunction_CAST(UringApiRing_construct_accept), METH_FASTCALL,
     "Construct an accept Completion without reserving an SQE. Positional only: fd, flags=0, user_data=None."},
    {"prepare_accept", _PyCFunction_CAST(UringApiRing_prepare_accept), METH_FASTCALL,
     "Construct and prepare an accept (convenience for construct_accept + prepare).\n\n"
     "flags may include SOCK_NONBLOCK, SOCK_CLOEXEC, and ACCEPT_TCP_NODELAY.\n"
     "ACCEPT_TCP_NODELAY is not passed to accept4. On success the extension\n"
     "sets TCP_NODELAY before the fd is delivered."},
    {"construct_accept_multishot", _PyCFunction_CAST(UringApiRing_construct_accept_multishot), METH_FASTCALL,
     "Construct a multishot accept Completion without reserving an SQE.\n\n"
     "Positional only: fd, flags=0, user_data=None, base_sequence=0.\n"
     "base_sequence seeds completion.sequence before prepare fills the SQE."},
    {"prepare_accept_multishot", _PyCFunction_CAST(UringApiRing_prepare_accept_multishot), METH_FASTCALL,
     "Construct and prepare a multishot accept (convenience for construct_accept_multishot + prepare).\n\n"
     "Positional only: fd, flags=0, user_data=None, base_sequence=0.\n"
     "ACCEPT_TCP_NODELAY in flags sets TCP_NODELAY on each accepted fd,\n"
     "including a MORE leg, and is not passed to accept4."},
    {"construct_connect", _PyCFunction_CAST(UringApiRing_construct_connect), URING_API_METH_KEYWORDS,
     "Construct a connect Completion without reserving an SQE."},
    {"prepare_connect", _PyCFunction_CAST(UringApiRing_prepare_connect), URING_API_METH_KEYWORDS,
     "Construct and prepare a connect (convenience for construct_connect + prepare)."},
    {"construct_poll", _PyCFunction_CAST(UringApiRing_construct_poll), METH_FASTCALL,
     "Construct a one-shot poll Completion without reserving an SQE. Positional only: fd, mask, user_data=None."},
    {"prepare_poll", _PyCFunction_CAST(UringApiRing_prepare_poll), METH_FASTCALL,
     "Construct and prepare a one-shot poll (convenience for construct_poll + prepare)."},
    {"construct_poll_multishot", _PyCFunction_CAST(UringApiRing_construct_poll_multishot), METH_FASTCALL,
     "Construct a multishot poll Completion without reserving an SQE.\n\n"
     "Positional only: fd, mask, user_data=None, base_sequence=0."},
    {"prepare_poll_multishot", _PyCFunction_CAST(UringApiRing_prepare_poll_multishot), METH_FASTCALL,
     "Construct and prepare a multishot poll (convenience for construct_poll_multishot + prepare).\n\n"
     "Positional only: fd, mask, user_data=None, base_sequence=0."},
    {"construct_poll_remove", _PyCFunction_CAST(UringApiRing_construct_poll_remove), METH_FASTCALL,
     "Construct a poll_remove Completion without reserving an SQE.\n\n"
     "Positional only: completion, user_data=None. The target poll identity\n"
     "need not be prepared yet; prepare the poll first if you want one flush\n"
     "to publish both in order."},
    {"prepare_poll_remove", _PyCFunction_CAST(UringApiRing_prepare_poll_remove), METH_FASTCALL,
     "Construct and prepare a poll_remove (convenience for construct_poll_remove + prepare)."},
    {"construct_poll_remove_nowait", _PyCFunction_CAST(UringApiRing_construct_poll_remove_nowait), METH_FASTCALL,
     "Construct a nowait poll_remove Completion (temporary hold; prepare stamps a tagged SQE)."},
    {"prepare_poll_remove_nowait", _PyCFunction_CAST(UringApiRing_prepare_poll_remove_nowait), METH_FASTCALL,
     "Construct, prepare, and drop a nowait poll_remove. Returns None. Positional only."},
    {"construct_cancel", _PyCFunction_CAST(UringApiRing_construct_cancel), URING_API_METH_KEYWORDS,
     "Construct a cancel Completion without reserving an SQE.\n\n"
     "Positional: completion, user_data=None. Keyword-only no_deliver_multi=False sets\n"
     "Completion.no_deliver_multi on the target before the cancel is built.\n"
     "That silences later CQEs only when the target is recv_multishot.\n"
     "The target identity is the constructed Completion; it need not be prepared\n"
     "or kernel-visible yet."},
    {"prepare_cancel", _PyCFunction_CAST(UringApiRing_prepare_cancel), URING_API_METH_KEYWORDS,
     "Construct and prepare a cancel (convenience for construct_cancel + prepare).\n\n"
     "Keyword-only no_deliver_multi=False sets Completion.no_deliver_multi on the\n"
     "target before the cancel SQE is submitted. Only a recv_multishot target drops\n"
     "later CQEs."},
    {"construct_cancel_nowait", _PyCFunction_CAST(UringApiRing_construct_cancel_nowait), URING_API_METH_KEYWORDS,
     "Construct a nowait cancel Completion (temporary hold; prepare stamps a tagged SQE).\n\n"
     "Keyword-only no_deliver_multi=False sets Completion.no_deliver_multi on the target.\n"
     "Only a recv_multishot target drops later CQEs."},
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
     "Construct a shutdown Completion without reserving an SQE. Positional only: fd, how, user_data=None."},
    {"prepare_shutdown", _PyCFunction_CAST(UringApiRing_prepare_shutdown), METH_FASTCALL,
     "Construct and prepare a shutdown (convenience for construct_shutdown + prepare)."},
    {"construct_shutdown_nowait", _PyCFunction_CAST(UringApiRing_construct_shutdown_nowait), METH_FASTCALL,
     "Construct a nowait shutdown Completion (temporary hold; prepare stamps a tagged SQE)."},
    {"prepare_shutdown_nowait", _PyCFunction_CAST(UringApiRing_prepare_shutdown_nowait), METH_FASTCALL,
     "Construct, prepare, and drop a nowait shutdown. Returns None. Positional only."},
    {"construct_close", _PyCFunction_CAST(UringApiRing_construct_close), URING_API_METH_KEYWORDS,
     "Construct a close Completion without reserving an SQE.\n\n"
     "Positional: fd, user_data=None. Keyword-only abortive=False records an\n"
     "abortive close. That is a convenience for setsockopt(SOL_SOCKET,\n"
     "SO_LINGER) with l_onoff 1 and l_linger 0. The socket is unchanged until\n"
     "that close is accepted onto the conflict FIFO or an SQE. The caller can\n"
     "set the same option and use a normal close. This does not mark the fd."},
    {"prepare_close", _PyCFunction_CAST(UringApiRing_prepare_close), URING_API_METH_KEYWORDS,
     "Construct and prepare a close (convenience for construct_close + prepare).\n\n"
     "Keyword-only abortive=False. abortive=True is a convenience for\n"
     "setsockopt(SOL_SOCKET, SO_LINGER) with l_onoff 1 and l_linger 0, applied\n"
     "when the close is accepted onto the conflict FIFO or an SQE. The caller\n"
     "can set that option instead. It does not mark the fd. A setsockopt\n"
     "failure is ignored. The option is not cleared."},
    {"construct_close_nowait", _PyCFunction_CAST(UringApiRing_construct_close_nowait), URING_API_METH_KEYWORDS,
     "Construct a nowait close Completion (temporary hold; prepare stamps a tagged SQE).\n\n"
     "Keyword-only abortive=False. See prepare_close."},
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
     "Construct and prepare a file read (convenience for construct_read + prepare)."},
    {"construct_write", _PyCFunction_CAST(UringApiRing_construct_write), URING_API_METH_KEYWORDS,
     "Construct a file write Completion without reserving an SQE."},
    {"prepare_write", _PyCFunction_CAST(UringApiRing_prepare_write), URING_API_METH_KEYWORDS,
     "Construct and prepare a file write (convenience for construct_write + prepare)."},
    {"construct_openat", _PyCFunction_CAST(UringApiRing_construct_openat), URING_API_METH_KEYWORDS,
     "Construct an openat Completion without reserving an SQE."},
    {"prepare_openat", _PyCFunction_CAST(UringApiRing_prepare_openat), URING_API_METH_KEYWORDS,
     "Construct and prepare an openat (convenience for construct_openat + prepare)."},
    {"construct_statx", _PyCFunction_CAST(UringApiRing_construct_statx), URING_API_METH_KEYWORDS,
     "Construct a statx Completion without reserving an SQE."},
    {"prepare_statx", _PyCFunction_CAST(UringApiRing_prepare_statx), URING_API_METH_KEYWORDS,
     "Construct and prepare a statx (convenience for construct_statx + prepare)."},
    {"construct_statx_fdsize", _PyCFunction_CAST(UringApiRing_construct_statx_fdsize), URING_API_METH_KEYWORDS,
     "Construct an fd-only statx Completion without reserving an SQE."},
    {"prepare_statx_fdsize", _PyCFunction_CAST(UringApiRing_prepare_statx_fdsize), URING_API_METH_KEYWORDS,
     "Construct and prepare fd-only statx (convenience for construct_statx_fdsize + prepare)."},
    {"construct_socket", _PyCFunction_CAST(UringApiRing_construct_socket), URING_API_METH_KEYWORDS,
     "Construct a socket-creation Completion without reserving an SQE."},
    {"prepare_socket", _PyCFunction_CAST(UringApiRing_prepare_socket), URING_API_METH_KEYWORDS,
     "Construct and prepare a socket creation (convenience for construct_socket + prepare)."},
    {"break_wait", (PyCFunction)UringApiRing_break_wait, METH_NOARGS,
     "Latch the leave flag for a wait() or wait_idle() in the reap loop, "
     "including a sole wait_idle(). Broadcast, "
     "and post a NOP if that thread or poll() is already inside io_uring_enter "
     "(no Completion object; tagged wake user_data). A service worker is not NOP'd. "
     "With skip_owner_break_wait (default, fixed at construction), a call from the thread that "
     "created the ring does nothing unless that thread is already inside wait_idle(). "
     "It looks at queued work before it parks. A call from any other thread sets the same "
     "leave flag. Ring(skip_owner_break_wait=False) keeps the latch, including a call that "
     "arrives before another thread parks. stop_serving posts a NOP to kick a worker blocked "
     "in the kernel. It does not end a sole wait_idle(). NOP failure still succeeds after "
     "signalling."},
    {"wait_idle", _PyCFunction_CAST(UringApiRing_wait_idle), URING_API_METH_KEYWORDS,
     "Host entry into the same reap loop as serve_completions(). While workers "
     "are running, this thread competes for the kernel harvest and runs callbacks. "
     "With no service thread it is the sole reaper: the receive slot stays "
     "WAITING until this call returns, so a service thread cannot start. "
     "It leaves on break_wait or when timeout elapses. Blocking sleeps "
     "are sliced to 100ms so a signal can be checked between them. SIGINT raises "
     "KeyboardInterrupt. A handler that returns does not end the call. "
     "Returns None. break_wait and the timeout are the same return. "
     "Requires a delivery callback. "
     "At most one of wait() and wait_idle() can be in the loop. "
     "A timeout of None or greater than zero latches driver_blocks. A zero timeout "
     "does not, and does not count as sleep."},
    {"note_driver_waiting", (PyCFunction)UringApiRing_note_driver_waiting, METH_O,
     "True or False. The host calls True before the submit that precedes a blocking "
     "wait_idle, and False after that wait returns. Nested with the mark wait_idle "
     "itself takes around the call. True also latches driver_blocks. This does not "
     "change the awake count: a worker still leaves the tail until the host "
     "reaches a sleep inside wait_idle. False without a matching True raises "
     "ValueError. False does not clear the latch."},
    {"poll", _PyCFunction_CAST(UringApiRing_poll), URING_API_METH_KEYWORDS,
     "Same park as wait() but does not harvest and does not submit. Prepared SQEs stay "
     "queued until submit() or wait(). timeout None blocks, 0 peeks, >0 is seconds. Same "
     "unique-waiter slot as wait(). A peek that does not enter does not fail a setup "
     "flag. An enter the kernel rejects is OSError."},
    {"wait", _PyCFunction_CAST(UringApiRing_wait), URING_API_METH_KEYWORDS,
     "If auto_submit is on, flush prepared SQEs, then wait for ready completions "
     "with the given timeout. A plain ring flushes before the first reap only "
     "when the queue holds a waitable SQE. A direct nowait stays queued until "
     "submit(), a full SQ, or a later waitable flush. SQPOLL publishes an "
     "unpublished tail before that reap, including a nowait-only queue. "
     "Requires a delivery callback. Invokes it once per user-visible CQE and "
     "returns None. Empty drains skip the callback. With no callback this "
     "raises RuntimeError. While serve_completions() is running, this thread "
     "joins that reap loop as another participant and returns None on "
     "break_wait or the deadline, not after one delivery. It is not a "
     "service worker. The reaper pushes a CQE copy when more than one participant "
     "is in the loop. "
     "After the burst, submit when this thread's "
     "publish count moved: a waitable SQE on a plain ring, and also a direct "
     "nowait under SQPOLL. A burst that prepared nothing does not enter. A "
     "blocking or timed wait that delivered nothing, and was not a break_wait, "
     "parks again after that flush. "
     "With auto_submit off that repark still happens when the burst filled "
     "housekeeping (a send-all next leg, or a parked copy). A caller prepare "
     "stays unpublished unless make_room or that housekeeping publish copies "
     "a tail it is already on. wait() does not flush merely because the "
     "queue is full. A timed "
     "wait keeps its original deadline and parks again with the time still "
     "left. A peek still returns."},
    {"__enter__", (PyCFunction)UringApiRing_enter, METH_NOARGS, NULL},
    {"__exit__", (PyCFunction)UringApiRing_exit, METH_VARARGS, NULL},
    {NULL, NULL, 0, NULL}};

static PyGetSetDef UringApiRing_getset[] = {
    {"fd", (getter)UringApiRing_get_fd, NULL, NULL, NULL},
    {"features", (getter)UringApiRing_get_features, NULL, NULL, NULL},
    {"sq_entries", (getter)UringApiRing_get_sq_entries, NULL, NULL, NULL},
    {"cq_entries", (getter)UringApiRing_get_cq_entries, NULL, NULL, NULL},
    {"closed", (getter)UringApiRing_get_closed, NULL, NULL, NULL},
    {"running", (getter)UringApiRing_get_running, NULL, NULL, NULL},
    {"driver_waiting", (getter)UringApiRing_get_driver_waiting, NULL,
     "True while the host is inside wait_idle or a note_driver_waiting span.", NULL},
    {"driver_blocks", (getter)UringApiRing_get_driver_blocks, NULL,
     "True after the host has blocked in wait_idle with a timeout other than zero, "
     "or has called note_driver_waiting(True). Stays true. A zero timeout does not set it.",
     NULL},
    {"auto_submit", (getter)UringApiRing_get_auto_submit, NULL,
     "Fixed at construction (default true). Independent of make_room. "
     "When true, a lone wait() publishes a caller prepare before the "
     "first reap and after its own burst. When false, that prepare stays "
     "unpublished until submit(), unless make_room or a housekeeping "
     "publish on that lone wait copies a tail it is already on. "
     "Housekeeping is a send-all next leg, or a copy off a per-fd FIFO. "
     "A serve_completions thread does not read this flag.",
     NULL},
    {"publish_threshold", (getter)UringApiRing_get_publish_threshold, NULL,
     "Fixed at construction (default 0). Stored only: the service loop "
     "and a lone wait() do not read it. A worker publishes when its sleep "
     "would leave nobody awake. An omitted argument reads "
     "URING_API_PUBLISH_THRESHOLD when that variable is set.",
     NULL},
    {"publish_interval", (getter)UringApiRing_get_publish_interval, NULL,
     "Fixed at construction (default 0). Seconds, so 1e-3 is a millisecond "
     "and 1e-6 is a microsecond. Stored only: the service loop and a lone "
     "wait() do not read it. A worker publishes when its sleep would leave "
     "nobody awake. An omitted argument reads "
     "URING_API_PUBLISH_INTERVAL when that variable is set.",
     NULL},
    {"make_room", (getter)UringApiRing_get_make_room, NULL,
     "Fixed at construction (default true). Independent of auto_submit. When "
     "true, prepare submits and waits until it can take a slot. A plain ring "
     "blocks inside that submit. SQPOLL publishes, then waits for the kernel "
     "thread to consume a slot. When false, a full SQ raises "
     "SubmissionQueueFull and does not enter. On a lone wait(), a send-all "
     "next leg and the FIFO copy that completion starts still flush. While "
     "serve_completions is running they follow this flag. "
     "An enter the kernel rejects is OSError.",
     NULL},
    {"skip_owner_break_wait", (getter)UringApiRing_get_skip_owner_break_wait, NULL,
     "Fixed at construction (default true). When true, break_wait() from the thread that "
     "created the ring does nothing unless that thread is already inside wait_idle(). "
     "It looks at queued work before it parks. Pass false when another thread will wait() "
     "or wait_idle() and this thread must arm that wake before the other thread parks. The "
     "latch sticks if it arrives first. stop_serving still posts a NOP for a worker.",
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
