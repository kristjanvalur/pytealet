/*
 * send_all drain: fill, next-leg re-arm, and CQE handling.
 */

#include "uring_api_send_all.h"
#include "uring_api_completion.h"
#include "uring_api_core.h"
#include "uring_api_fd_table.h"
#include "uring_api_park.h"
#include "uring_api_prepare.h"
#include "uring_api_probe.h"

#include <assert.h>

static Py_ssize_t send_all_remaining(const UringApiCompletionViewState *view_state) {
    if (view_state->offset >= (unsigned long long)view_state->view.len) {
        return 0;
    }
    return view_state->view.len - (Py_ssize_t)view_state->offset;
}

int send_all_fill_sqe(UringApiRing *self, UringApiCompletion *completion, struct io_uring_sqe *sqe, int later_leg) {
    UringApiCompletionViewState *view_state;
    unsigned int flags;
    Py_ssize_t remaining;

    view_state = UringApiCompletion_get_view_state(completion);
    assert(view_state != NULL && view_state->has_view);
    /* no leg has been submitted. the NOP CQE is what wait() and a
     * callback deliver for this send_all. abandon turns that CQE into
     * -ECANCELED and does not arm another leg. */
    if (!later_leg && completion_has_bit(completion, URING_API_C_SEND_ALL_ABANDON)) {
        io_uring_prep_nop(sqe);
        return 0;
    }
    remaining = send_all_remaining(view_state);
    flags = view_state->flags;
    /* later legs set POLL_FIRST only when the 5.19 probe says the ioprio bit exists. */
    if (later_leg && uring_api_recvsend_poll_first_capable()) {
        flags |= IORING_RECVSEND_POLL_FIRST;
    }
    io_uring_prep_send(sqe, completion_sqe_fd(completion, view_state->fd),
                       (char *)view_state->view.buf + (Py_ssize_t)view_state->offset, (size_t)remaining,
                       (int)recvsend_msg_flags(flags));
    recvsend_apply_ioprio(sqe, flags);
    return 0;
}

void send_all_commit_leg(UringApiRing *self, UringApiCompletion *completion, int later_leg) {
    /* a later leg is a real send, including one filled after abandon. */
    if (later_leg) {
        ring_note_next_leg(self);
    }
}

static int send_all_release_active(UringApiRing *self, UringApiCompletion *completion) {
    UringApiCompletionViewState *view_state;
    UringApiFdSlot *slot;
    UringApiCompletion **dropped = NULL;
    size_t dropped_count = 0;
    size_t i;
    int failed = 0;

    view_state = UringApiCompletion_get_view_state(completion);
    assert(view_state != NULL);
    URING_API_BEGIN_RING_LOCK(self);
    slot = fd_table_lookup(self, view_state->fd);
    if (slot != NULL && slot->active == completion) {
        slot->active = NULL;
        /* only a nowait drain. a waitable or skip_success failure
         * leaves a queued close graceful. the option stays, and an
         * empty queue keeps the slot so a later close can find it. */
        if (completion->res < 0 && completion_has_bit(completion, URING_API_C_SKIP_ALL)) {
            slot->abortive = 1;
            fd_arm_abortive(slot->fd);
        }
        if (slot->fifo.count > 0) {
            /* this is the only FIFO copy. a full SQ enters. */
            if (drain_fd_slot(self, slot, &dropped, &dropped_count) < 0) {
                failed = 1;
            }
        } else {
            fd_table_try_free(self, slot);
        }
    }
    URING_API_END_RING_LOCK();
    for (i = 0; i < dropped_count; i++) {
        Py_DECREF(dropped[i]);
    }
    PyMem_Free(dropped);
    if (failed) {
        (void)ring_raise_oserror();
    }
    return failed ? -1 : 0;
}

/* the leg was not submitted. finish the drain so the in-flight ref and
 * the fd slot can drop. MemoryError is recorded as -ENOMEM; any other
 * failure is -EIO. the Python exception is what wait() or
 * serve_completions raises. */
static int send_all_abort_unparked(UringApiRing *self, UringApiCompletion *completion) {
    PyObject *type, *value, *tb;
    int complete_res;

    pthread_mutex_lock(&self->completion_mu);
    completion_set_bit(completion, URING_API_C_AUX_DECREF);
    pthread_mutex_unlock(&self->completion_mu);
    PyErr_Fetch(&type, &value, &tb);
    if (type == PyExc_MemoryError) {
        complete_res = -ENOMEM;
    } else {
        complete_res = -EIO;
    }
    if (UringApiCompletion_complete(completion, complete_res, 0) < 0) {
        Py_XDECREF(type);
        Py_XDECREF(value);
        Py_XDECREF(tb);
    } else {
        PyErr_Restore(type, value, tb);
    }
    PyErr_Fetch(&type, &value, &tb);
    (void)send_all_release_active(self, completion);
    PyErr_Restore(type, value, tb);
    if (!PyErr_Occurred()) {
        PyErr_SetString(PyExc_RuntimeError, "could not submit send_all continuation");
    }
    return -1;
}

/* 0: next leg filled. 1: abandon is set, nothing armed.
 * -2: error, nothing filled. the caller completes the op.
 * the fill is prepare_one_constructed_ex in later-leg mode, under the
 * same ring_mu prepare_cancel holds while it sets abandon. a full SQ
 * enters. there is no caller to retry a shortfall. a free slot is
 * filled either way. the service publish still submits the leg with
 * the rest of the tail. */
static int send_all_try_next_leg(UringApiRing *self, UringApiCompletion *completion) {
    int rc;
    int flush_failed = 0;

    URING_API_BEGIN_RING_LOCK(self);
    rc = prepare_one_constructed_ex(self, completion, 0, 1, NULL);
    if (rc == 0 && ring_flush_if_always_submit(self, NULL) < 0) {
        /* the leg is filled. a flush error is not "nothing armed". */
        flush_failed = 1;
    }
    URING_API_END_RING_LOCK();
    if (flush_failed) {
        (void)ring_raise_oserror();
        return -1;
    }
    if (rc < 0) {
        (void)ring_raise_oserror();
    }
    if (rc > 0) {
        return 1;
    }
    /* a failure here did not attach an SQE. */
    if (rc < 0) {
        return -2;
    }
    return 0;
}

/* 0: the drain finished. completion->res is the value skip_success
 * should see, including a synthesised -ECANCELED. 1: a later leg was
 * armed, so this CQE is not delivered. -1: error. */
int send_all_on_cqe(UringApiRing *self, UringApiCompletion *completion, int res, unsigned int flags) {
    UringApiCompletionViewState *view_state;
    Py_ssize_t remaining;
    int complete_res;
    int status;

    view_state = UringApiCompletion_get_view_state(completion);
    assert(view_state != NULL && view_state->has_view);
    remaining = send_all_remaining(view_state);
    if (res > 0) {
        assert((Py_ssize_t)res <= remaining);
        view_state->offset += (unsigned long long)res;
        remaining = send_all_remaining(view_state);
    }
    if (res < 0) {
        complete_res = res;
    } else if (remaining == 0) {
        /* Completion.res is CQE-shaped int; clamp. result holds the full offset. */
        if (view_state->offset > (unsigned long long)INT_MAX) {
            complete_res = INT_MAX;
        } else {
            complete_res = (int)view_state->offset;
        }
    } else if (completion_has_bit(completion, URING_API_C_SEND_ALL_ABANDON)) {
        /* visible already: do not arm. the arm path below repeats this
         * under the ring section, which is what meets prepare_cancel. */
        complete_res = -ECANCELED;
        /* a partial success CQE was staged as non-terminal if abandon was set after drain. */
        if (res > 0) {
            pthread_mutex_lock(&self->completion_mu);
            completion_set_bit(completion, URING_API_C_AUX_DECREF);
            pthread_mutex_unlock(&self->completion_mu);
        }
    } else {
        /* a positive-length leg does not return 0. res < 0 and a
         * finished buffer already returned above. try_next_leg holds
         * the ring section across the abandon check and the arm.
         * 1 means cancel won: finish, do not publish a leg. */
        int next;

        assert(res > 0);
        next = send_all_try_next_leg(self, completion);

        if (next == -2) {
            return send_all_abort_unparked(self, completion);
        }
        if (next < 0) {
            return -1;
        }
        if (next == 0) {
            return 1;
        }
        complete_res = -ECANCELED;
        /* a partial success CQE was staged as non-terminal if abandon was set after drain. */
        if (res > 0) {
            pthread_mutex_lock(&self->completion_mu);
            completion_set_bit(completion, URING_API_C_AUX_DECREF);
            pthread_mutex_unlock(&self->completion_mu);
        }
    }
    status = UringApiCompletion_complete(completion, complete_res, flags);
    if (status < 0) {
        goto release_keep_err;
    }
    if (complete_res >= 0) {
        PyObject *payload = PyLong_FromUnsignedLongLong(view_state->offset);
        if (!payload) {
            goto release_keep_err;
        }
        Py_XSETREF(completion->result, payload);
    }
    if (send_all_release_active(self, completion) < 0) {
        return -1;
    }
    return 0;

release_keep_err:
    /* kernel CQE is already terminal; unstick the fd even if packaging failed. */
    {
        PyObject *type, *value, *tb;

        PyErr_Fetch(&type, &value, &tb);
        (void)send_all_release_active(self, completion);
        PyErr_Restore(type, value, tb);
    }
    return -1;
}
