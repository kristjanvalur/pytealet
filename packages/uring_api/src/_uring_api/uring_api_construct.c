/*
 * Construct factories and prepare_* sugar for the _uring_api Ring type.
 */

#include "uring_api_construct.h"
#include "uring_api_bufgroup.h"
#include "uring_api_completion.h"
#include "uring_api_core.h"
#include "uring_api_prepare.h"
#include "uring_api_probe.h"
#include "uring_api_statx.h"

static PyObject *prepare_after_construct(UringApiRing *self, PyObject *completion);
static PyObject *attach_sq_callback(PyObject *completion, PyObject *callback);

static int parse_socket_fd(PyObject *obj, int *fd_out) {
    long value = PyLong_AsLong(obj);

    if (value == -1 && PyErr_Occurred()) {
        return -1;
    }
    if (value < 0) {
        PyErr_SetString(PyExc_ValueError, "fd must be non-negative");
        return -1;
    }
    if (value > INT_MAX) {
        PyErr_SetString(PyExc_OverflowError, "fd out of range");
        return -1;
    }
    *fd_out = (int)value;
    return 0;
}

/* signed int for how/flags-like args (SHUT_RD etc.); no non-negative check */
static int parse_int_arg(PyObject *obj, int *value_out) {
    long value = PyLong_AsLong(obj);

    if (value == -1 && PyErr_Occurred()) {
        return -1;
    }
    if (value < INT_MIN || value > INT_MAX) {
        PyErr_SetString(PyExc_OverflowError, "integer out of range");
        return -1;
    }
    *value_out = (int)value;
    return 0;
}

static int parse_uint_arg(PyObject *obj, unsigned int *value_out) {
    unsigned long value = PyLong_AsUnsignedLong(obj);

    if (value == (unsigned long)-1 && PyErr_Occurred()) {
        return -1;
    }
    if (value > UINT_MAX) {
        PyErr_SetString(PyExc_OverflowError, "integer out of range");
        return -1;
    }
    *value_out = (unsigned int)value;
    return 0;
}

static int parse_ull_arg(PyObject *obj, unsigned long long *value_out) {
    unsigned long long value = PyLong_AsUnsignedLongLong(obj);

    if (value == (unsigned long long)-1 && PyErr_Occurred()) {
        return -1;
    }
    *value_out = value;
    return 0;
}

/* first-leg index is Completion.sequence, not SQE cargo. seed before prepare. */
static PyObject *seed_multishot_sequence(PyObject *completion, unsigned long long base_sequence) {
    if (completion != NULL) {
        ((UringApiCompletion *)completion)->sequence = base_sequence;
    }
    return completion;
}

static int parse_recv_multishot_args(const char *name, PyObject *const *args, Py_ssize_t nargs, int *fd_out,
                                     PyObject **buf_group_out, unsigned int *flags_out, PyObject **user_data_out,
                                     unsigned long long *sequence_out, PyObject **callback_out) {
    Py_ssize_t max_nargs = callback_out != NULL ? 6 : 5;

    if (callback_out != NULL) {
        *callback_out = NULL;
    }
    if (nargs < 2) {
        PyErr_Format(PyExc_TypeError, "%s() missing required arguments 'fd' and 'buf_group'", name);
        return -1;
    }
    if (nargs > max_nargs) {
        PyErr_Format(PyExc_TypeError, "%s() takes at most %zd positional arguments (%zd given)", name, max_nargs,
                     nargs);
        return -1;
    }

    if (parse_socket_fd(args[0], fd_out) < 0) {
        return -1;
    }
    if (!PyObject_TypeCheck(args[1], &UringApiBufGroup_Type)) {
        PyErr_SetString(PyExc_TypeError, "buf_group must be a BufGroup");
        return -1;
    }
    *buf_group_out = args[1];
    if (nargs > 2) {
        if (parse_uint_arg(args[2], flags_out) < 0) {
            return -1;
        }
    }
    if (nargs > 3) {
        *user_data_out = args[3];
    }
    if (nargs > 4) {
        if (parse_ull_arg(args[4], sequence_out) < 0) {
            return -1;
        }
    }
    /* callback stays after base_sequence so existing five-arg calls keep working. */
    if (callback_out != NULL && nargs > 5) {
        *callback_out = args[5];
    }
    return 0;
}

static int parse_send_args(const char *name, PyObject *const *args, Py_ssize_t nargs, Py_ssize_t max_nargs, int *fd_out,
                           Py_buffer *view_out, PyObject **user_data_out, unsigned int *flags_out,
                           unsigned int *zc_flags_out, int parse_zc_flags, PyObject **callback_out) {
    if (callback_out != NULL) {
        *callback_out = NULL;
    }
    if (nargs < 2) {
        PyErr_Format(PyExc_TypeError, "%s() missing required arguments 'fd' and 'data'", name);
        return -1;
    }
    if (nargs > max_nargs) {
        PyErr_Format(PyExc_TypeError, "%s() takes at most %zd positional arguments (%zd given)", name, max_nargs,
                     nargs);
        return -1;
    }
    if (parse_socket_fd(args[0], fd_out) < 0) {
        return -1;
    }
    if (PyObject_GetBuffer(args[1], view_out, PyBUF_STRIDED_RO) < 0) {
        return -1;
    }
    /* fd, data, [flags], [zc_flags], [user_data] */
    if (nargs > 2) {
        if (parse_uint_arg(args[2], flags_out) < 0) {
            PyBuffer_Release(view_out);
            return -1;
        }
    }
    if (parse_zc_flags) {
        if (nargs > 3) {
            if (parse_uint_arg(args[3], zc_flags_out) < 0) {
                PyBuffer_Release(view_out);
                return -1;
            }
        }
        if (nargs > 4) {
            *user_data_out = args[4];
        }
        /* prepare_send_zc: callback after user_data. construct_send_zc stops at user_data. */
        if (callback_out != NULL && nargs > 5) {
            *callback_out = args[5];
        }
    } else if (nargs > 3) {
        *user_data_out = args[3];
        /* optional callable beside the token. */
        if (callback_out != NULL && nargs > 4) {
            *callback_out = args[4];
        }
    }
    return 0;
}

static int parse_accept_listener_args(const char *name, PyObject *const *args, Py_ssize_t nargs, int *fd_out,
                                      unsigned int *flags_out, PyObject **user_data_out,
                                      unsigned long long *sequence_out, PyObject **callback_out) {
    Py_ssize_t max_nargs = sequence_out != NULL ? 4 : 3;

    if (callback_out != NULL) {
        *callback_out = NULL;
        max_nargs += 1;
    }
    if (nargs < 1) {
        PyErr_Format(PyExc_TypeError, "%s() missing required argument 'fd'", name);
        return -1;
    }
    if (nargs > max_nargs) {
        PyErr_Format(PyExc_TypeError, "%s() takes at most %zd positional arguments (%zd given)", name, max_nargs,
                     nargs);
        return -1;
    }
    if (parse_socket_fd(args[0], fd_out) < 0) {
        return -1;
    }
    if (nargs > 1) {
        if (parse_uint_arg(args[1], flags_out) < 0) {
            return -1;
        }
    }
    if (nargs > 2) {
        *user_data_out = args[2];
    }
    if (sequence_out != NULL && nargs > 3) {
        if (parse_ull_arg(args[3], sequence_out) < 0) {
            return -1;
        }
    }
    /* oneshot: callback after user_data. multishot: after base_sequence. */
    if (callback_out != NULL) {
        if (sequence_out != NULL && nargs > 4) {
            *callback_out = args[4];
        } else if (sequence_out == NULL && nargs > 3) {
            *callback_out = args[3];
        }
    }
    return 0;
}

static int parse_poll_multishot_args(const char *name, PyObject *const *args, Py_ssize_t nargs, int *fd_out,
                                     unsigned int *mask_out, PyObject **user_data_out, unsigned long long *sequence_out,
                                     PyObject **callback_out) {
    Py_ssize_t max_nargs = callback_out != NULL ? 5 : 4;

    if (callback_out != NULL) {
        *callback_out = NULL;
    }
    if (nargs < 2) {
        PyErr_Format(PyExc_TypeError, "%s() missing required arguments 'fd' and 'mask'", name);
        return -1;
    }
    if (nargs > max_nargs) {
        PyErr_Format(PyExc_TypeError, "%s() takes at most %zd positional arguments (%zd given)", name, max_nargs,
                     nargs);
        return -1;
    }
    if (parse_socket_fd(args[0], fd_out) < 0) {
        return -1;
    }
    if (parse_uint_arg(args[1], mask_out) < 0) {
        return -1;
    }
    if (nargs > 2) {
        *user_data_out = args[2];
    }
    if (nargs > 3) {
        if (parse_ull_arg(args[3], sequence_out) < 0) {
            return -1;
        }
    }
    /* callback stays after base_sequence so existing four-arg calls keep working. */
    if (callback_out != NULL && nargs > 4) {
        *callback_out = args[4];
    }
    return 0;
}

static int validate_file_io_buffer_length(Py_buffer *view) {
    if (view->len < 0 || (unsigned long long)view->len > UINT_MAX) {
        PyErr_SetString(PyExc_ValueError, "buffer length must fit in uint32_t");
        return -1;
    }
    return 0;
}

static int validate_statx_buffer(Py_buffer *view) {
    if (view->len < URING_API_STATX_BUFFER_SIZE) {
        PyErr_SetString(PyExc_ValueError, "statx buffer must be at least 256 bytes");
        return -1;
    }
    return 0;
}

PyObject *UringApiRing_prepare_recv_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                         PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_recv_impl(self, fd, view, flags, user_data));
}

static PyObject *construct_pending_buf_group(UringApiRing *self, UringApiPendingKind kind, int fd,
                                             PyObject *buf_group_obj, unsigned int flags, PyObject *user_data,
                                             int multishot) {
    UringApiBufGroup *buf_group;
    PyObject *completion;
    UringApiCompletionBufGroupState *buf_group_state;

    if (!buf_group_obj || !PyObject_TypeCheck(buf_group_obj, &UringApiBufGroup_Type)) {
        PyErr_SetString(PyExc_TypeError, "buf_group must be a BufGroup");
        return NULL;
    }
    buf_group = (UringApiBufGroup *)buf_group_obj;
    if (buf_group->ring != self) {
        PyErr_SetString(PyExc_ValueError, "buf_group was not created by this ring");
        return NULL;
    }
    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = UringApiCompletion_new_pending_buf_group(kind, user_data, buf_group_obj);
    if (!completion) {
        return NULL;
    }
    if (multishot) {
        completion_set_bit((UringApiCompletion *)completion, URING_API_C_MULTISHOT);
    }
    buf_group_state = UringApiCompletion_get_buf_group_state((UringApiCompletion *)completion);
    assert(buf_group_state != NULL);
    buf_group_state->fd = fd;
    buf_group_state->flags = flags;
    return completion;
}

PyObject *UringApiRing_construct_recv_buf_impl(UringApiRing *self, int fd, PyObject *buf_group_obj, unsigned int flags,
                                               PyObject *user_data) {
    return construct_pending_buf_group(self, URING_API_PENDING_RECV_BUF, fd, buf_group_obj, flags, user_data, 0);
}

PyObject *UringApiRing_construct_recv_multishot_impl(UringApiRing *self, int fd, PyObject *buf_group_obj,
                                                     unsigned int flags, PyObject *user_data) {
    return construct_pending_buf_group(self, URING_API_PENDING_RECV_MULTISHOT, fd, buf_group_obj, flags, user_data, 1);
}

PyObject *UringApiRing_prepare_recv_buf_impl(UringApiRing *self, int fd, PyObject *buf_group_obj, unsigned int flags,
                                             PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_recv_buf_impl(self, fd, buf_group_obj, flags, user_data));
}

PyObject *UringApiRing_prepare_recv_buf(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf_group", "flags", "user_data", "callback", NULL};
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;
    PyObject *buf_group_obj;

    if (!URING_API_PARSE_KEYWORDS("iO!|IOO", keywords, &fd, &UringApiBufGroup_Type, &buf_group_obj, &flags, &user_data,
                                  &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(UringApiRing_construct_recv_buf_impl(self, fd, buf_group_obj, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_recv_multishot_impl(UringApiRing *self, int fd, PyObject *buf_group_obj,
                                                   unsigned int flags, PyObject *user_data,
                                                   unsigned long long base_sequence) {
    return prepare_after_construct(self, seed_multishot_sequence(UringApiRing_construct_recv_multishot_impl(
                                                                     self, fd, buf_group_obj, flags, user_data),
                                                                 base_sequence));
}

static PyObject *construct_pending_view(UringApiRing *self, UringApiPendingKind kind, int fd, Py_buffer *view,
                                        unsigned int flags, unsigned int zc_flags, unsigned long long offset,
                                        PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionViewState *view_state;

    if (ring_check_open(self) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    completion = UringApiCompletion_new_pending_view(kind, user_data, view);
    if (!completion) {
        return NULL;
    }
    view_state = UringApiCompletion_get_view_state((UringApiCompletion *)completion);
    assert(view_state != NULL);
    view_state->fd = fd;
    view_state->flags = flags;
    view_state->zc_flags = zc_flags;
    view_state->offset = offset;
    return completion;
}

PyObject *UringApiRing_construct_send_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                           PyObject *user_data) {
    return construct_pending_view(self, URING_API_PENDING_SEND, fd, view, flags, 0, 0, user_data);
}

PyObject *UringApiRing_construct_send_all_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                               PyObject *user_data) {
    return construct_pending_view(self, URING_API_PENDING_SEND_ALL, fd, view, flags, 0, 0, user_data);
}

PyObject *UringApiRing_construct_send_zc_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                              unsigned int zc_flags, PyObject *user_data) {
    return construct_pending_view(self, URING_API_PENDING_SEND_ZC, fd, view, flags, zc_flags, 0, user_data);
}

PyObject *UringApiRing_construct_recv_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                           PyObject *user_data) {
    return construct_pending_view(self, URING_API_PENDING_RECV, fd, view, flags, 0, 0, user_data);
}

PyObject *UringApiRing_construct_read_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned long long offset,
                                           PyObject *user_data) {
    if (validate_file_io_buffer_length(view) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    return construct_pending_view(self, URING_API_PENDING_READ, fd, view, 0, 0, offset, user_data);
}

PyObject *UringApiRing_construct_write_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned long long offset,
                                            PyObject *user_data) {
    if (validate_file_io_buffer_length(view) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    return construct_pending_view(self, URING_API_PENDING_WRITE, fd, view, 0, 0, offset, user_data);
}

PyObject *UringApiRing_construct_sendto_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                             unsigned int flags, PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionViewSockaddrState *sendto_state;

    if (ring_check_open(self) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    completion = UringApiCompletion_new_pending_view_sockaddr(URING_API_PENDING_SENDTO, user_data, view);
    if (!completion) {
        return NULL;
    }
    sendto_state = UringApiCompletion_get_view_sockaddr_state((UringApiCompletion *)completion);
    assert(sendto_state != NULL);
    if (parse_numeric_sockaddr(fd, address, &sendto_state->addr, &sendto_state->addrlen) < 0) {
        Py_DECREF(completion);
        return NULL;
    }
    sendto_state->fd = fd;
    sendto_state->flags = flags;
    return completion;
}

static PyObject *construct_pending_msg(UringApiRing *self, UringApiPendingKind kind, int fd, Py_buffer *view,
                                       PyObject *address, unsigned int flags, PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionMsgState *msg_state;

    if (ring_check_open(self) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    if (kind == URING_API_PENDING_RECVMSG) {
        completion = UringApiCompletion_new_pending_recvmsg(kind, user_data, view);
    } else {
        completion = UringApiCompletion_new_pending_sendmsg(kind, user_data, view);
    }
    if (!completion) {
        return NULL;
    }
    msg_state = UringApiCompletion_get_msg_state((UringApiCompletion *)completion);
    assert(msg_state != NULL);
    if (address != NULL && address != Py_None) {
        if (parse_numeric_sockaddr(fd, address, &msg_state->addr, &msg_state->addrlen) < 0) {
            Py_DECREF(completion);
            return NULL;
        }
        msg_state->msg.msg_name = &msg_state->addr;
        msg_state->msg.msg_namelen = msg_state->addrlen;
    }
    msg_state->fd = fd;
    msg_state->flags = flags;
    return completion;
}

PyObject *UringApiRing_construct_recvmsg_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                              PyObject *user_data) {
    return construct_pending_msg(self, URING_API_PENDING_RECVMSG, fd, view, NULL, flags, user_data);
}

PyObject *UringApiRing_construct_sendmsg_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                              unsigned int flags, PyObject *user_data) {
    return construct_pending_msg(self, URING_API_PENDING_SENDMSG, fd, view, address, flags, user_data);
}

PyObject *UringApiRing_construct_sendmsg_zc_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                                 unsigned int flags, PyObject *user_data) {
    return construct_pending_msg(self, URING_API_PENDING_SENDMSG_ZC, fd, view, address, flags, user_data);
}

PyObject *UringApiRing_construct_connect_impl(UringApiRing *self, int fd, PyObject *address, PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionSockaddrState *sockaddr_state;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = UringApiCompletion_new_pending_sockaddr(URING_API_PENDING_CONNECT, user_data);
    if (!completion) {
        return NULL;
    }
    sockaddr_state = UringApiCompletion_get_sockaddr_state((UringApiCompletion *)completion);
    assert(sockaddr_state != NULL);
    if (parse_numeric_sockaddr(fd, address, &sockaddr_state->addr, &sockaddr_state->addrlen) < 0) {
        Py_DECREF(completion);
        return NULL;
    }
    sockaddr_state->fd = fd;
    return completion;
}

/* None or omitted: empty slot, ring fallback. False: skip_all, no callback.
 * A callable is stored on the completion. Kinds that reject skip_all raise. */
static PyObject *attach_sq_callback(PyObject *completion, PyObject *callback) {
    if (!completion || callback == NULL || callback == Py_None) {
        return completion;
    }
    if (callback == Py_False) {
        if (UringApiCompletion_set_skip_all_flag((UringApiCompletion *)completion, 1) < 0) {
            Py_DECREF(completion);
            return NULL;
        }
        return completion;
    }
    if (UringApiCompletion_assign_callback((UringApiCompletion *)completion, callback) < 0) {
        Py_DECREF(completion);
        return NULL;
    }
    return completion;
}

static PyObject *prepare_after_construct(UringApiRing *self, PyObject *completion) {
    int failed = 0;

    if (!completion) {
        return NULL;
    }
    URING_API_BEGIN_RING_LOCK(self);
    if (ring_check_open(self) < 0) {
        failed = 1;
    } else if (prepare_one_constructed(self, (UringApiCompletion *)completion) < 0) {
        failed = 1;
    } else if (ring_flush_if_always_submit(self, NULL) < 0) {
        /* the SQE is already filled and this handle is the only caller
         * reference. a C return cannot both yield it and raise, so keep
         * the accepted prepare. the next submit, wait, or poll publishes
         * and can raise without dropping that handle. */
        ring_clear_oserror();
    }
    URING_API_END_RING_LOCK();
    if (failed) {
        (void)ring_raise_oserror();
        Py_DECREF(completion);
        return NULL;
    }
    return completion;
}

PyObject *UringApiRing_prepare_send_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                         PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_send_impl(self, fd, view, flags, user_data));
}

PyObject *UringApiRing_prepare_send_all_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                             PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_send_all_impl(self, fd, view, flags, user_data));
}

PyObject *UringApiRing_prepare_read_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned long long offset,
                                         PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_read_impl(self, fd, view, offset, user_data));
}

PyObject *UringApiRing_prepare_write_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned long long offset,
                                          PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_write_impl(self, fd, view, offset, user_data));
}

PyObject *UringApiRing_construct_openat_impl(UringApiRing *self, int dfd, PyObject *path, int flags, unsigned int mode,
                                             PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionPathState *path_state;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = UringApiCompletion_new_pending_path(URING_API_PENDING_OPENAT, user_data, path);
    if (!completion) {
        return NULL;
    }
    path_state = UringApiCompletion_get_path_state((UringApiCompletion *)completion);
    assert(path_state != NULL && path_state->path != NULL);
    path_state->dfd = dfd;
    path_state->flags = flags;
    path_state->mode = mode;
    path_state->constructed = true;
    return completion;
}

PyObject *UringApiRing_construct_statx_impl(UringApiRing *self, int dfd, PyObject *path, int flags, unsigned int mask,
                                            Py_buffer *view, PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionStatxState *statx_state;

    if (validate_statx_buffer(view) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    if (ring_check_open(self) < 0) {
        PyBuffer_Release(view);
        return NULL;
    }
    completion = UringApiCompletion_new_pending_statx(URING_API_PENDING_STATX, user_data, path, view);
    if (!completion) {
        return NULL;
    }
    statx_state = UringApiCompletion_get_statx_state((UringApiCompletion *)completion);
    assert(statx_state != NULL && statx_state->path != NULL);
    statx_state->dfd = dfd;
    statx_state->flags = flags;
    statx_state->mask = mask;
    statx_state->constructed = true;
    return completion;
}

PyObject *UringApiRing_construct_statx_fdsize_impl(UringApiRing *self, int fd, PyObject *user_data) {
    PyObject *completion;
    UringApiCompletionStatxFdsizeState *statx_fdsize_state;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = UringApiCompletion_new_pending_statx_fdsize(user_data);
    if (!completion) {
        return NULL;
    }
    statx_fdsize_state = UringApiCompletion_get_statx_fdsize_state((UringApiCompletion *)completion);
    assert(statx_fdsize_state != NULL);
    statx_fdsize_state->fd = fd;
    statx_fdsize_state->constructed = true;
    return completion;
}

PyObject *UringApiRing_prepare_openat_impl(UringApiRing *self, int dfd, PyObject *path, int flags, unsigned int mode,
                                           PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_openat_impl(self, dfd, path, flags, mode, user_data));
}

PyObject *UringApiRing_prepare_statx_impl(UringApiRing *self, int dfd, PyObject *path, int flags, unsigned int mask,
                                          Py_buffer *view, PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_statx_impl(self, dfd, path, flags, mask, view, user_data));
}

PyObject *UringApiRing_prepare_send_zc_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                            unsigned int zc_flags, PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_send_zc_impl(self, fd, view, flags, zc_flags, user_data));
}

PyObject *UringApiRing_prepare_sendto_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                           unsigned int flags, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_sendto_impl(self, fd, view, address, flags, user_data));
}

PyObject *UringApiRing_prepare_recvmsg_impl(UringApiRing *self, int fd, Py_buffer *view, unsigned int flags,
                                            PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_recvmsg_impl(self, fd, view, flags, user_data));
}

PyObject *UringApiRing_prepare_sendmsg_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                            unsigned int flags, PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_sendmsg_impl(self, fd, view, address, flags, user_data));
}

PyObject *UringApiRing_prepare_sendmsg_zc_impl(UringApiRing *self, int fd, Py_buffer *view, PyObject *address,
                                               unsigned int flags, PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_sendmsg_zc_impl(self, fd, view, address, flags, user_data));
}

static PyObject *construct_pending_scalar(UringApiRing *self, UringApiPendingKind kind, PyObject *user_data,
                                          int multishot) {
    PyObject *completion;
    UringApiCompletionScalarState *scalar_state;

    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = UringApiCompletion_new_pending_scalar(kind, user_data);
    if (!completion) {
        return NULL;
    }
    if (multishot) {
        completion_set_bit((UringApiCompletion *)completion, URING_API_C_MULTISHOT);
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    assert(scalar_state != NULL);
    scalar_state->constructed = true;
    return completion;
}

PyObject *UringApiRing_construct_accept_impl(UringApiRing *self, int fd, unsigned int flags, PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_ACCEPT, user_data, 0);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    scalar_state->flags = flags;
    return completion;
}

PyObject *UringApiRing_construct_accept_multishot_impl(UringApiRing *self, int fd, unsigned int flags,
                                                       PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_ACCEPT, user_data, 1);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    scalar_state->flags = flags;
    return completion;
}

PyObject *UringApiRing_construct_poll_impl(UringApiRing *self, int fd, unsigned int poll_mask, PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_POLL, user_data, 0);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    scalar_state->poll_mask = poll_mask;
    return completion;
}

PyObject *UringApiRing_construct_poll_multishot_impl(UringApiRing *self, int fd, unsigned int poll_mask,
                                                     PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_POLL_MULTISHOT, user_data, 1);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    scalar_state->poll_mask = poll_mask;
    return completion;
}

PyObject *UringApiRing_construct_shutdown_impl(UringApiRing *self, int fd, int how, PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_SHUTDOWN, user_data, 0);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    scalar_state->how = how;
    return completion;
}

PyObject *UringApiRing_construct_close_impl(UringApiRing *self, int fd, PyObject *user_data, int abortive) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_CLOSE, user_data, 0);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->fd = fd;
    /* records the caller's one-shot. the option is set when this close
     * is accepted onto the conflict FIFO or an SQE, and the flag is
     * cleared then. this does not mark the per-fd slot. */
    if (abortive) {
        scalar_state->flags |= URING_API_CLOSE_ABORTIVE;
    }
    return completion;
}

PyObject *UringApiRing_construct_socket_impl(UringApiRing *self, int domain, int type, int protocol, unsigned int flags,
                                             PyObject *user_data) {
    PyObject *completion = construct_pending_scalar(self, URING_API_PENDING_SOCKET, user_data, 0);
    UringApiCompletionScalarState *scalar_state;

    if (!completion) {
        return NULL;
    }
    scalar_state = UringApiCompletion_get_scalar_state((UringApiCompletion *)completion);
    scalar_state->domain = domain;
    scalar_state->type = type;
    scalar_state->protocol = protocol;
    scalar_state->flags = flags;
    return completion;
}

PyObject *UringApiRing_prepare_accept_impl(UringApiRing *self, int fd, unsigned int flags, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_accept_impl(self, fd, flags, user_data));
}

PyObject *UringApiRing_prepare_accept_multishot_impl(UringApiRing *self, int fd, unsigned int flags,
                                                     PyObject *user_data, unsigned long long base_sequence) {
    return prepare_after_construct(
        self, seed_multishot_sequence(UringApiRing_construct_accept_multishot_impl(self, fd, flags, user_data),
                                      base_sequence));
}

PyObject *UringApiRing_prepare_connect_impl(UringApiRing *self, int fd, PyObject *address, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_connect_impl(self, fd, address, user_data));
}

PyObject *UringApiRing_prepare_poll_impl(UringApiRing *self, int fd, unsigned int poll_mask, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_poll_impl(self, fd, poll_mask, user_data));
}

PyObject *UringApiRing_prepare_poll_multishot_impl(UringApiRing *self, int fd, unsigned int poll_mask,
                                                   PyObject *user_data, unsigned long long base_sequence) {
    return prepare_after_construct(
        self, seed_multishot_sequence(UringApiRing_construct_poll_multishot_impl(self, fd, poll_mask, user_data),
                                      base_sequence));
}

static int poll_remove_target_is_valid(UringApiCompletion *target) {
    if (target->kind != URING_API_PENDING_POLL && target->kind != URING_API_PENDING_POLL_MULTISHOT) {
        PyErr_SetString(PyExc_ValueError,
                        "poll_remove target must be a pending poll or poll_multishot completion handle");
        return 0;
    }
    if (target->result != NULL) {
        PyErr_SetString(PyExc_ValueError,
                        "poll_remove target must be the original submit handle, not a delivered completion");
        return 0;
    }
    return 1;
}

static PyObject *construct_pending_cancel(UringApiRing *self, UringApiPendingKind kind, PyObject *target_completion,
                                          PyObject *user_data) {
    UringApiCompletion *completion;

    if (!PyObject_TypeCheck(target_completion, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    if (kind == URING_API_PENDING_POLL_REMOVE &&
        !poll_remove_target_is_valid((UringApiCompletion *)target_completion)) {
        return NULL;
    }
    if (ring_check_open(self) < 0) {
        return NULL;
    }
    completion = (UringApiCompletion *)UringApiCompletion_new_pending(kind, user_data);
    if (!completion) {
        return NULL;
    }
    completion->cancel_target = Py_NewRef(target_completion);
    return (PyObject *)completion;
}

PyObject *UringApiRing_construct_poll_remove_impl(UringApiRing *self, PyObject *target_completion,
                                                  PyObject *user_data) {
    return construct_pending_cancel(self, URING_API_PENDING_POLL_REMOVE, target_completion, user_data);
}

PyObject *UringApiRing_construct_cancel_impl(UringApiRing *self, PyObject *target_completion, PyObject *user_data) {
    return construct_pending_cancel(self, URING_API_PENDING_CANCEL, target_completion, user_data);
}

PyObject *UringApiRing_prepare_poll_remove_impl(UringApiRing *self, PyObject *target_completion, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_poll_remove_impl(self, target_completion, user_data));
}

PyObject *UringApiRing_prepare_cancel_impl(UringApiRing *self, PyObject *target_completion, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_cancel_impl(self, target_completion, user_data));
}

PyObject *UringApiRing_prepare_shutdown_impl(UringApiRing *self, int fd, int how, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_shutdown_impl(self, fd, how, user_data));
}

PyObject *UringApiRing_prepare_close_impl(UringApiRing *self, int fd, PyObject *user_data, int abortive) {
    return prepare_after_construct(self, UringApiRing_construct_close_impl(self, fd, user_data, abortive));
}

static PyObject *mark_constructed_nowait(PyObject *completion) {
    if (!completion) {
        return NULL;
    }
    if (UringApiCompletion_set_skip_all_flag((UringApiCompletion *)completion, 1) < 0) {
        Py_DECREF(completion);
        return NULL;
    }
    return completion;
}

static PyObject *prepare_nowait_after_construct(UringApiRing *self, PyObject *completion) {
    completion = prepare_after_construct(self, completion);
    if (!completion) {
        return NULL;
    }
    Py_DECREF(completion);
    Py_RETURN_NONE;
}

static PyObject *construct_close_nowait_impl(UringApiRing *self, int fd, int abortive) {
    return mark_constructed_nowait(UringApiRing_construct_close_impl(self, fd, Py_None, abortive));
}

static PyObject *construct_shutdown_nowait_impl(UringApiRing *self, int fd, int how) {
    return mark_constructed_nowait(UringApiRing_construct_shutdown_impl(self, fd, how, Py_None));
}

static PyObject *construct_cancel_nowait_impl(UringApiRing *self, PyObject *target_completion) {
    return mark_constructed_nowait(UringApiRing_construct_cancel_impl(self, target_completion, Py_None));
}

static PyObject *construct_poll_remove_nowait_impl(UringApiRing *self, PyObject *target_completion) {
    return mark_constructed_nowait(UringApiRing_construct_poll_remove_impl(self, target_completion, Py_None));
}

/* Direct SQE when nothing has to be parked. A skip_all Completion is
 * allocated only when the op must sit on the conflict FIFO. A full SQ
 * enters. An enter the kernel rejects fails instead of parking. */
PyObject *UringApiRing_prepare_close_nowait_impl(UringApiRing *self, int fd, int abortive) {
    int posted = try_direct_close_nowait(self, fd, abortive);

    if (posted > 0) {
        Py_RETURN_NONE;
    }
    if (posted < 0) {
        return NULL;
    }
    return prepare_nowait_after_construct(self, construct_close_nowait_impl(self, fd, abortive));
}

PyObject *UringApiRing_prepare_shutdown_nowait_impl(UringApiRing *self, int fd, int how) {
    int posted = try_direct_shutdown_nowait(self, fd, how);

    if (posted > 0) {
        Py_RETURN_NONE;
    }
    if (posted < 0) {
        return NULL;
    }
    return prepare_nowait_after_construct(self, construct_shutdown_nowait_impl(self, fd, how));
}

PyObject *UringApiRing_prepare_cancel_nowait_impl(UringApiRing *self, PyObject *target_completion) {
    int posted;

    if (!PyObject_TypeCheck(target_completion, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    posted = try_direct_cancel_nowait(self, (UringApiCompletion *)target_completion);
    if (posted > 0) {
        Py_RETURN_NONE;
    }
    if (posted < 0) {
        return NULL;
    }
    return prepare_nowait_after_construct(self, construct_cancel_nowait_impl(self, target_completion));
}

PyObject *UringApiRing_prepare_poll_remove_nowait_impl(UringApiRing *self, PyObject *target_completion) {
    int posted;

    if (!PyObject_TypeCheck(target_completion, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    if (!poll_remove_target_is_valid((UringApiCompletion *)target_completion)) {
        return NULL;
    }
    posted = try_direct_poll_remove_nowait(self, (UringApiCompletion *)target_completion);
    if (posted > 0) {
        Py_RETURN_NONE;
    }
    if (posted < 0) {
        return NULL;
    }
    return prepare_nowait_after_construct(self, construct_poll_remove_nowait_impl(self, target_completion));
}

PyObject *UringApiRing_prepare_socket_impl(UringApiRing *self, int domain, int type, int protocol, unsigned int flags,
                                           PyObject *user_data) {
    return prepare_after_construct(self,
                                   UringApiRing_construct_socket_impl(self, domain, type, protocol, flags, user_data));
}

PyObject *UringApiRing_prepare_read(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "offset", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    long long offset;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iw*L|OO", keywords, &fd, &view, &offset, &user_data, &callback)) {
        return NULL;
    }
    if (offset < 0) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError, "offset must be non-negative");
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(
                  UringApiRing_construct_read_impl(self, fd, &view, (unsigned long long)offset, user_data), callback));
}

PyObject *UringApiRing_prepare_write(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "offset", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    long long offset;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iy*L|OO", keywords, &fd, &view, &offset, &user_data, &callback)) {
        return NULL;
    }
    if (offset < 0) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError, "offset must be non-negative");
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(
                  UringApiRing_construct_write_impl(self, fd, &view, (unsigned long long)offset, user_data), callback));
}

PyObject *UringApiRing_prepare_openat(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"dfd", "path", "flags", "mode", "user_data", "callback", NULL};
    PyObject *path;
    int flags;
    unsigned int mode = 0;
    int dfd;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iOi|IOO", keywords, &dfd, &path, &flags, &mode, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(UringApiRing_construct_openat_impl(self, dfd, path, flags, mode, user_data), callback));
}

PyObject *UringApiRing_prepare_statx(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"dfd", "path", "flags", "mask", "buf", "user_data", "callback", NULL};
    Py_buffer view;
    PyObject *path;
    int dfd;
    int flags;
    unsigned int mask;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iOIIw*|OO", keywords, &dfd, &path, &flags, &mask, &view, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_statx_impl(self, dfd, path, flags, mask, &view, user_data),
                                 callback));
}

PyObject *UringApiRing_prepare_statx_fdsize_impl(UringApiRing *self, int fd, PyObject *user_data) {
    return prepare_after_construct(self, UringApiRing_construct_statx_fdsize_impl(self, fd, user_data));
}

PyObject *UringApiRing_prepare_statx_fdsize(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "user_data", "callback", NULL};
    int fd;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("i|OO", keywords, &fd, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_statx_fdsize_impl(self, fd, user_data), callback));
}

/* timeout= on construct/prepare is Completion.timeout. omitted or None leaves it clear. */
static PyObject *arm_recv_link_timeout(PyObject *completion, PyObject *timeout) {
    if (!completion) {
        return NULL;
    }
    if (timeout == NULL || timeout == Py_None) {
        return completion;
    }
    if (UringApiCompletion_assign_timeout((UringApiCompletion *)completion, timeout) < 0) {
        Py_DECREF(completion);
        return NULL;
    }
    return completion;
}

PyObject *UringApiRing_prepare_recv(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "flags", "user_data", "callback", "timeout", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;
    PyObject *timeout = NULL;
    PyObject *completion;

    if (!URING_API_PARSE_KEYWORDS("iw*|IOO$O", keywords, &fd, &view, &flags, &user_data, &callback, &timeout)) {
        return NULL;
    }
    completion = arm_recv_link_timeout(UringApiRing_construct_recv_impl(self, fd, &view, flags, user_data), timeout);
    return prepare_after_construct(self, attach_sq_callback(completion, callback));
}

PyObject *UringApiRing_prepare_recv_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;
    PyObject *buf_group_obj;
    PyObject *callback = NULL;

    if (parse_recv_multishot_args("prepare_recv_multishot", args, nargs, &fd, &buf_group_obj, &flags, &user_data,
                                  &base_sequence, &callback) < 0) {
        return NULL;
    }

    return prepare_after_construct(
        self, attach_sq_callback(seed_multishot_sequence(UringApiRing_construct_recv_multishot_impl(
                                                             self, fd, buf_group_obj, flags, user_data),
                                                         base_sequence),
                                 callback));
}

PyObject *UringApiRing_construct_send(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd = -1;
    Py_buffer view;
    PyObject *user_data = Py_None;
    unsigned int flags = 0;

    if (parse_send_args("construct_send", args, nargs, 4, &fd, &view, &user_data, &flags, NULL, 0, NULL) < 0) {
        return NULL;
    }
    return UringApiRing_construct_send_impl(self, fd, &view, flags, user_data);
}

PyObject *UringApiRing_construct_send_all(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd = -1;
    Py_buffer view;
    PyObject *user_data = Py_None;
    unsigned int flags = 0;

    if (parse_send_args("construct_send_all", args, nargs, 4, &fd, &view, &user_data, &flags, NULL, 0, NULL) < 0) {
        return NULL;
    }
    return UringApiRing_construct_send_all_impl(self, fd, &view, flags, user_data);
}

PyObject *UringApiRing_construct_send_zc(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd = -1;
    Py_buffer view;
    PyObject *user_data = Py_None;
    unsigned int flags = 0;
    unsigned int zc_flags = 0;

    if (parse_send_args("construct_send_zc", args, nargs, 5, &fd, &view, &user_data, &flags, &zc_flags, 1, NULL) < 0) {
        return NULL;
    }
    return UringApiRing_construct_send_zc_impl(self, fd, &view, flags, zc_flags, user_data);
}

PyObject *UringApiRing_construct_recv(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "flags", "user_data", "timeout", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *timeout = NULL;

    if (!URING_API_PARSE_KEYWORDS("iw*|IO$O", keywords, &fd, &view, &flags, &user_data, &timeout)) {
        return NULL;
    }
    return arm_recv_link_timeout(UringApiRing_construct_recv_impl(self, fd, &view, flags, user_data), timeout);
}

PyObject *UringApiRing_construct_recv_buf(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf_group", "flags", "user_data", NULL};
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *buf_group_obj;

    if (!URING_API_PARSE_KEYWORDS("iO!|IO", keywords, &fd, &UringApiBufGroup_Type, &buf_group_obj, &flags,
                                  &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_recv_buf_impl(self, fd, buf_group_obj, flags, user_data);
}

PyObject *UringApiRing_construct_recv_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;
    PyObject *buf_group_obj;

    if (parse_recv_multishot_args("construct_recv_multishot", args, nargs, &fd, &buf_group_obj, &flags, &user_data,
                                  &base_sequence, NULL) < 0) {
        return NULL;
    }
    return seed_multishot_sequence(
        UringApiRing_construct_recv_multishot_impl(self, fd, buf_group_obj, flags, user_data), base_sequence);
}

PyObject *UringApiRing_construct_read(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "offset", "user_data", NULL};
    Py_buffer view;
    int fd;
    long long offset;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iw*L|O", keywords, &fd, &view, &offset, &user_data)) {
        return NULL;
    }
    if (offset < 0) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError, "offset must be non-negative");
        return NULL;
    }
    return UringApiRing_construct_read_impl(self, fd, &view, (unsigned long long)offset, user_data);
}

PyObject *UringApiRing_construct_write(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "offset", "user_data", NULL};
    Py_buffer view;
    int fd;
    long long offset;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iy*L|O", keywords, &fd, &view, &offset, &user_data)) {
        return NULL;
    }
    if (offset < 0) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError, "offset must be non-negative");
        return NULL;
    }
    return UringApiRing_construct_write_impl(self, fd, &view, (unsigned long long)offset, user_data);
}

PyObject *UringApiRing_construct_openat(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"dfd", "path", "flags", "mode", "user_data", NULL};
    PyObject *path;
    int flags;
    unsigned int mode = 0;
    int dfd;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iOi|IO", keywords, &dfd, &path, &flags, &mode, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_openat_impl(self, dfd, path, flags, mode, user_data);
}

PyObject *UringApiRing_construct_statx(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"dfd", "path", "flags", "mask", "buf", "user_data", NULL};
    Py_buffer view;
    PyObject *path;
    int dfd;
    int flags;
    unsigned int mask;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iOIIw*|O", keywords, &dfd, &path, &flags, &mask, &view, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_statx_impl(self, dfd, path, flags, mask, &view, user_data);
}

PyObject *UringApiRing_construct_statx_fdsize(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "user_data", NULL};
    int fd;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("i|O", keywords, &fd, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_statx_fdsize_impl(self, fd, user_data);
}

PyObject *UringApiRing_construct_sendto(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iy*O|IO", keywords, &fd, &view, &address, &flags, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_sendto_impl(self, fd, &view, address, flags, user_data);
}

PyObject *UringApiRing_construct_recvmsg(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "flags", "user_data", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iw*|IO", keywords, &fd, &view, &flags, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_recvmsg_impl(self, fd, &view, flags, user_data);
}

PyObject *UringApiRing_construct_sendmsg(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address = Py_None;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iy*|OIO", keywords, &fd, &view, &address, &flags, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_sendmsg_impl(self, fd, &view, address, flags, user_data);
}

PyObject *UringApiRing_construct_sendmsg_zc(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address = Py_None;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iy*|OIO", keywords, &fd, &view, &address, &flags, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_sendmsg_zc_impl(self, fd, &view, address, flags, user_data);
}

PyObject *UringApiRing_construct_connect(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "address", "user_data", NULL};
    int fd;
    PyObject *address;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("iO|O", keywords, &fd, &address, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_connect_impl(self, fd, address, user_data);
}

PyObject *UringApiRing_construct_accept(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;

    if (parse_accept_listener_args("construct_accept", args, nargs, &fd, &flags, &user_data, NULL, NULL) < 0) {
        return NULL;
    }
    return UringApiRing_construct_accept_impl(self, fd, flags, user_data);
}

PyObject *UringApiRing_construct_accept_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;

    if (parse_accept_listener_args("construct_accept_multishot", args, nargs, &fd, &flags, &user_data, &base_sequence,
                                   NULL) < 0) {
        return NULL;
    }
    return seed_multishot_sequence(UringApiRing_construct_accept_multishot_impl(self, fd, flags, user_data),
                                   base_sequence);
}

PyObject *UringApiRing_construct_poll(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int poll_mask;
    PyObject *user_data = Py_None;

    if (nargs < 2) {
        PyErr_SetString(PyExc_TypeError, "construct_poll() missing required arguments 'fd' and 'mask'");
        return NULL;
    }
    if (nargs > 3) {
        PyErr_Format(PyExc_TypeError, "construct_poll() takes at most 3 positional arguments (%zd given)", nargs);
        return NULL;
    }
    if (parse_socket_fd(args[0], &fd) < 0) {
        return NULL;
    }
    if (parse_uint_arg(args[1], &poll_mask) < 0) {
        return NULL;
    }
    if (nargs > 2) {
        user_data = args[2];
    }
    return UringApiRing_construct_poll_impl(self, fd, poll_mask, user_data);
}

PyObject *UringApiRing_construct_poll_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int poll_mask;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;

    if (parse_poll_multishot_args("construct_poll_multishot", args, nargs, &fd, &poll_mask, &user_data, &base_sequence,
                                  NULL) < 0) {
        return NULL;
    }
    return seed_multishot_sequence(UringApiRing_construct_poll_multishot_impl(self, fd, poll_mask, user_data),
                                   base_sequence);
}

PyObject *UringApiRing_construct_shutdown(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    int how;
    PyObject *user_data = Py_None;

    if (nargs < 2) {
        PyErr_SetString(PyExc_TypeError, "construct_shutdown() missing required arguments 'fd' and 'how'");
        return NULL;
    }
    if (nargs > 3) {
        PyErr_Format(PyExc_TypeError, "construct_shutdown() takes at most 3 positional arguments (%zd given)", nargs);
        return NULL;
    }
    if (parse_socket_fd(args[0], &fd) < 0) {
        return NULL;
    }
    if (parse_int_arg(args[1], &how) < 0) {
        return NULL;
    }
    if (nargs > 2) {
        user_data = args[2];
    }
    return UringApiRing_construct_shutdown_impl(self, fd, how, user_data);
}

static int parse_close_args(const char *format, char **keywords, int nowait, int *fd, PyObject **user_data,
                            PyObject **callback, int *abortive, URING_API_PARSE_ARGS) {
    PyObject *fd_obj;
    PyObject *data = Py_None;
    PyObject *cb = NULL;
    int abort = 0;

    if (nowait) {
        if (!URING_API_PARSE_KEYWORDS(format, keywords, &fd_obj, &abort)) {
            return -1;
        }
    } else if (callback != NULL) {
        if (!URING_API_PARSE_KEYWORDS(format, keywords, &fd_obj, &data, &cb, &abort)) {
            return -1;
        }
    } else if (!URING_API_PARSE_KEYWORDS(format, keywords, &fd_obj, &data, &abort)) {
        return -1;
    }
    if (parse_socket_fd(fd_obj, fd) < 0) {
        return -1;
    }
    if (user_data) {
        *user_data = data;
    }
    if (callback) {
        *callback = cb;
    }
    *abortive = abort;
    return 0;
}

PyObject *UringApiRing_construct_close(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "user_data", "abortive", NULL};
    int fd;
    int abortive = 0;
    PyObject *user_data = Py_None;

    if (parse_close_args("O|O$p:construct_close", keywords, 0, &fd, &user_data, NULL, &abortive, URING_API_PARSE_PASS) <
        0) {
        return NULL;
    }
    return UringApiRing_construct_close_impl(self, fd, user_data, abortive);
}

PyObject *UringApiRing_construct_socket(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"domain", "type", "protocol", "flags", "user_data", NULL};
    int domain;
    int type;
    int protocol = 0;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;

    if (!URING_API_PARSE_KEYWORDS("ii|iIO", keywords, &domain, &type, &protocol, &flags, &user_data)) {
        return NULL;
    }
    return UringApiRing_construct_socket_impl(self, domain, type, protocol, flags, user_data);
}

PyObject *UringApiRing_construct_poll_remove(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    PyObject *user_data = Py_None;

    if (nargs < 1) {
        PyErr_SetString(PyExc_TypeError, "construct_poll_remove() missing required argument 'completion'");
        return NULL;
    }
    if (nargs > 2) {
        PyErr_Format(PyExc_TypeError, "construct_poll_remove() takes at most 2 positional arguments (%zd given)",
                     nargs);
        return NULL;
    }
    if (nargs > 1) {
        user_data = args[1];
    }
    return UringApiRing_construct_poll_remove_impl(self, args[0], user_data);
}

/* 1 = this call set the bit, 0 = nothing to undo, -1 = error.
 * no_deliver_multi false, or a bit already set, must not be cleared on failure.
 */
static int mark_target_no_deliver_multi(PyObject *target, int no_deliver_multi) {
    UringApiCompletion *completion;

    if (!no_deliver_multi) {
        return 0;
    }
    if (!PyObject_TypeCheck(target, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return -1;
    }
    completion = (UringApiCompletion *)target;
    if (completion_has_bit(completion, URING_API_C_NO_DELIVER_MULTI)) {
        return 0;
    }
    completion_set_bit(completion, URING_API_C_NO_DELIVER_MULTI);
    return 1;
}

/* A failed helper did not submit a cancel. Drop only a bit this call set. */
static PyObject *finish_no_deliver_multi(PyObject *target, int marked, PyObject *result) {
    if (result == NULL && marked) {
        completion_clear_bit((UringApiCompletion *)target, URING_API_C_NO_DELIVER_MULTI);
    }
    return result;
}

PyObject *UringApiRing_construct_cancel(UringApiRing *self, URING_API_PARSE_ARGS) {
    PyObject *completion;
    PyObject *user_data = Py_None;
    int no_deliver_multi = 0;
    int marked;
    static char *keywords[] = {"completion", "user_data", "no_deliver_multi", NULL};

    if (!URING_API_PARSE_KEYWORDS("O|O$p:construct_cancel", keywords, &completion, &user_data, &no_deliver_multi)) {
        return NULL;
    }
    marked = mark_target_no_deliver_multi(completion, no_deliver_multi);
    if (marked < 0) {
        return NULL;
    }
    return finish_no_deliver_multi(completion, marked, UringApiRing_construct_cancel_impl(self, completion, user_data));
}

PyObject *UringApiRing_prepare(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int prepared = 0;

    if (nargs != 1) {
        PyErr_SetString(PyExc_TypeError, "prepare() takes exactly 1 positional argument");
        return NULL;
    }
    if (UringApiRing_prepare_impl(self, args[0], &prepared) < 0) {
        return NULL;
    }
    return PyLong_FromLong(prepared);
}

PyObject *UringApiRing_prepare_send(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_send_args("prepare_send", args, nargs, 5, &fd, &view, &user_data, &flags, NULL, 0, &callback) < 0) {
        return NULL;
    }
    /* attach before the SQE is filled. a service thread can reap as soon
     * as prepare publishes. */
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_send_impl(self, fd, &view, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_send_all(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_send_args("prepare_send_all", args, nargs, 5, &fd, &view, &user_data, &flags, NULL, 0, &callback) < 0) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_send_all_impl(self, fd, &view, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_send_zc(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    unsigned int zc_flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_send_args("prepare_send_zc", args, nargs, 6, &fd, &view, &user_data, &flags, &zc_flags, 1, &callback) <
        0) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(UringApiRing_construct_send_zc_impl(self, fd, &view, flags, zc_flags, user_data), callback));
}

PyObject *UringApiRing_prepare_sendto(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iy*O|IOO", keywords, &fd, &view, &address, &flags, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(UringApiRing_construct_sendto_impl(self, fd, &view, address, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_recvmsg(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "buf", "flags", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iw*|IOO", keywords, &fd, &view, &flags, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_recvmsg_impl(self, fd, &view, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_sendmsg(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address = Py_None;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iy*|OIOO", keywords, &fd, &view, &address, &flags, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(UringApiRing_construct_sendmsg_impl(self, fd, &view, address, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_sendmsg_zc(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "data", "address", "flags", "user_data", "callback", NULL};
    Py_buffer view;
    int fd;
    unsigned int flags = 0;
    PyObject *address = Py_None;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iy*|OIOO", keywords, &fd, &view, &address, &flags, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_sendmsg_zc_impl(self, fd, &view, address, flags, user_data),
                                 callback));
}

PyObject *UringApiRing_prepare_accept(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_accept_listener_args("prepare_accept", args, nargs, &fd, &flags, &user_data, NULL, &callback) < 0) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_accept_impl(self, fd, flags, user_data), callback));
}

PyObject *UringApiRing_prepare_accept_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int flags = 0;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_accept_listener_args("prepare_accept_multishot", args, nargs, &fd, &flags, &user_data, &base_sequence,
                                   &callback) < 0) {
        return NULL;
    }
    return prepare_after_construct(
        self,
        attach_sq_callback(seed_multishot_sequence(
                               UringApiRing_construct_accept_multishot_impl(self, fd, flags, user_data), base_sequence),
                           callback));
}

PyObject *UringApiRing_prepare_connect(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "address", "user_data", "callback", NULL};
    int fd;
    PyObject *address;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("iO|OO", keywords, &fd, &address, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_connect_impl(self, fd, address, user_data), callback));
}

PyObject *UringApiRing_prepare_poll(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int poll_mask;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (nargs < 2) {
        PyErr_SetString(PyExc_TypeError, "prepare_poll() missing required arguments 'fd' and 'mask'");
        return NULL;
    }
    if (nargs > 4) {
        PyErr_Format(PyExc_TypeError, "prepare_poll() takes at most 4 positional arguments (%zd given)", nargs);
        return NULL;
    }
    if (parse_socket_fd(args[0], &fd) < 0) {
        return NULL;
    }
    if (parse_uint_arg(args[1], &poll_mask) < 0) {
        return NULL;
    }
    if (nargs > 2) {
        user_data = args[2];
    }
    if (nargs > 3) {
        callback = args[3];
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_poll_impl(self, fd, poll_mask, user_data), callback));
}

PyObject *UringApiRing_prepare_poll_multishot(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    unsigned int poll_mask;
    unsigned long long base_sequence = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_poll_multishot_args("prepare_poll_multishot", args, nargs, &fd, &poll_mask, &user_data, &base_sequence,
                                  &callback) < 0) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(
                  seed_multishot_sequence(UringApiRing_construct_poll_multishot_impl(self, fd, poll_mask, user_data),
                                          base_sequence),
                  callback));
}

PyObject *UringApiRing_prepare_poll_remove(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (nargs < 1) {
        PyErr_SetString(PyExc_TypeError, "prepare_poll_remove() missing required argument 'completion'");
        return NULL;
    }
    if (nargs > 3) {
        PyErr_Format(PyExc_TypeError, "prepare_poll_remove() takes at most 3 positional arguments (%zd given)", nargs);
        return NULL;
    }
    if (!PyObject_TypeCheck(args[0], &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    if (nargs > 1) {
        user_data = args[1];
    }
    if (nargs > 2) {
        callback = args[2];
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_poll_remove_impl(self, args[0], user_data), callback));
}

PyObject *UringApiRing_prepare_poll_remove_nowait(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    if (nargs != 1) {
        PyErr_SetString(PyExc_TypeError, "prepare_poll_remove_nowait() takes exactly 1 positional argument");
        return NULL;
    }
    if (!PyObject_TypeCheck(args[0], &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    return UringApiRing_prepare_poll_remove_nowait_impl(self, args[0]);
}

PyObject *UringApiRing_prepare_cancel(UringApiRing *self, URING_API_PARSE_ARGS) {
    PyObject *completion;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;
    int no_deliver_multi = 0;
    int marked;
    static char *keywords[] = {"completion", "user_data", "callback", "no_deliver_multi", NULL};

    if (!URING_API_PARSE_KEYWORDS("O|OO$p:prepare_cancel", keywords, &completion, &user_data, &callback,
                                  &no_deliver_multi)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(completion, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    /* before the cancel SQE is filled. failure before that SQE exists clears a bit this call set. */
    marked = mark_target_no_deliver_multi(completion, no_deliver_multi);
    if (marked < 0) {
        return NULL;
    }
    return finish_no_deliver_multi(
        completion, marked,
        prepare_after_construct(
            self, attach_sq_callback(UringApiRing_construct_cancel_impl(self, completion, user_data), callback)));
}

PyObject *UringApiRing_prepare_cancel_nowait(UringApiRing *self, URING_API_PARSE_ARGS) {
    PyObject *completion;
    int no_deliver_multi = 0;
    int marked;
    static char *keywords[] = {"completion", "no_deliver_multi", NULL};

    if (!URING_API_PARSE_KEYWORDS("O|$p:prepare_cancel_nowait", keywords, &completion, &no_deliver_multi)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(completion, &UringApiCompletion_Type)) {
        PyErr_SetString(PyExc_TypeError, "completion must be a Completion");
        return NULL;
    }
    /* direct nowait posts the SQE inside impl; the bit has to be visible first. */
    marked = mark_target_no_deliver_multi(completion, no_deliver_multi);
    if (marked < 0) {
        return NULL;
    }
    return finish_no_deliver_multi(completion, marked, UringApiRing_prepare_cancel_nowait_impl(self, completion));
}

PyObject *UringApiRing_prepare_shutdown(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    int how;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (nargs < 2) {
        PyErr_SetString(PyExc_TypeError, "prepare_shutdown() missing required arguments 'fd' and 'how'");
        return NULL;
    }
    if (nargs > 4) {
        PyErr_Format(PyExc_TypeError, "prepare_shutdown() takes at most 4 positional arguments (%zd given)", nargs);
        return NULL;
    }
    if (parse_socket_fd(args[0], &fd) < 0) {
        return NULL;
    }
    if (parse_int_arg(args[1], &how) < 0) {
        return NULL;
    }
    if (nargs > 2) {
        user_data = args[2];
    }
    if (nargs > 3) {
        callback = args[3];
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_shutdown_impl(self, fd, how, user_data), callback));
}

PyObject *UringApiRing_prepare_shutdown_nowait(UringApiRing *self, PyObject *const *args, Py_ssize_t nargs) {
    int fd;
    int how;

    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "prepare_shutdown_nowait() takes exactly 2 positional arguments");
        return NULL;
    }
    if (parse_socket_fd(args[0], &fd) < 0) {
        return NULL;
    }
    if (parse_int_arg(args[1], &how) < 0) {
        return NULL;
    }
    return UringApiRing_prepare_shutdown_nowait_impl(self, fd, how);
}

PyObject *UringApiRing_prepare_close(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "user_data", "callback", "abortive", NULL};
    int fd;
    int abortive = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (parse_close_args("O|OO$p:prepare_close", keywords, 0, &fd, &user_data, &callback, &abortive,
                         URING_API_PARSE_PASS) < 0) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_close_impl(self, fd, user_data, abortive), callback));
}

PyObject *UringApiRing_prepare_close_nowait(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"fd", "abortive", NULL};
    int fd;
    int abortive = 0;

    if (parse_close_args("O|$p:prepare_close_nowait", keywords, 1, &fd, NULL, NULL, &abortive, URING_API_PARSE_PASS) <
        0) {
        return NULL;
    }
    return UringApiRing_prepare_close_nowait_impl(self, fd, abortive);
}

PyObject *UringApiRing_prepare_socket(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"domain", "type", "protocol", "flags", "user_data", "callback", NULL};
    int domain;
    int type;
    int protocol = 0;
    unsigned int flags = 0;
    PyObject *user_data = Py_None;
    PyObject *callback = NULL;

    if (!URING_API_PARSE_KEYWORDS("ii|iIOO", keywords, &domain, &type, &protocol, &flags, &user_data, &callback)) {
        return NULL;
    }
    return prepare_after_construct(
        self, attach_sq_callback(UringApiRing_construct_socket_impl(self, domain, type, protocol, flags, user_data),
                                 callback));
}
