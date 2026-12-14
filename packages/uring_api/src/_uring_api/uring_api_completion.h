#ifndef URING_API_COMPLETION_H
#define URING_API_COMPLETION_H

/* private implementation header; not part of the public C API. */

#include "uring_api_common.h"

typedef struct {
    UringApiCompletionStateKind tag;
} UringApiCompletionStateHeader;

typedef struct {
    UringApiCompletionStateKind tag;
    Py_buffer view;
    bool has_view;
    int fd;
    unsigned int flags;
    unsigned int zc_flags;
    unsigned long long offset;
} UringApiCompletionViewState;

typedef struct {
    UringApiCompletionStateKind tag;
    PyObject *buf_group;
    int fd;
    unsigned int flags;
} UringApiCompletionBufGroupState;

typedef struct {
    UringApiCompletionStateKind tag;
    struct sockaddr_storage addr;
    socklen_t addrlen;
    int fd;
} UringApiCompletionSockaddrState;

typedef struct {
    UringApiCompletionStateKind tag;
    Py_buffer view;
    bool has_view;
    struct sockaddr_storage addr;
    socklen_t addrlen;
    int fd;
    unsigned int flags;
} UringApiCompletionViewSockaddrState;

typedef struct {
    UringApiCompletionStateKind tag;
    Py_buffer view;
    bool has_view;
    struct iovec iov;
    struct msghdr msg;
    struct sockaddr_storage addr;
    socklen_t addrlen;
    int fd;
    unsigned int flags;
} UringApiCompletionMsgState;

typedef struct {
    UringApiCompletionStateKind tag;
    char *path;
    int dfd;
    int flags;
    unsigned int mode;
    bool constructed;
} UringApiCompletionPathState;

typedef struct {
    UringApiCompletionStateKind tag;
    char *path;
    Py_buffer view;
    bool has_view;
    int dfd;
    int flags;
    unsigned int mask;
    bool constructed;
} UringApiCompletionStatxState;

typedef struct {
    UringApiCompletionStateKind tag;
    unsigned char buf[256];
    int fd;
    bool constructed;
} UringApiCompletionStatxFdsizeState;

typedef struct {
    UringApiCompletionStateKind tag;
    int fd;
    unsigned int flags;
    unsigned int poll_mask;
    int how;
    int domain;
    int type;
    int protocol;
    bool constructed;
} UringApiCompletionScalarState;

/* Caller's abortive=True. Not a kernel close flag, and not the per-fd
 * slot mark. Applied once when this close is accepted onto the conflict
 * FIFO or an SQE, then cleared. A setsockopt failure is ignored.
 * The option is not cleared. */
#define URING_API_CLOSE_ABORTIVE 1u

/* SQE fd becomes -1. the stored fd stays. close and cancel are not
 * poisoned. asserts on a kind that has no fd to submit. */
void completion_poison_fd(UringApiCompletion *completion);

int completion_type_check(PyObject *completion);
UringApiCompletionViewState *UringApiCompletion_get_view_state(UringApiCompletion *self);
UringApiCompletionBufGroupState *UringApiCompletion_get_buf_group_state(UringApiCompletion *self);
PyObject *UringApiCompletion_new_pending(UringApiPendingKind kind, PyObject *user_data);
PyObject *UringApiCompletion_new_pending_buf_group(UringApiPendingKind kind, PyObject *user_data, PyObject *buf_group);
PyObject *UringApiCompletion_new_pending_view(UringApiPendingKind kind, PyObject *user_data, Py_buffer *view);
/* before the SQE is filled. relative monotonic link timeout, stored for
 * prepare of any kind. None clears. does not update a prepared timer. */
int UringApiCompletion_arm_link_timeout(UringApiCompletion *self, int64_t tv_sec, int64_t tv_nsec);
int UringApiCompletion_assign_timeout(UringApiCompletion *self, PyObject *value);
PyObject *UringApiCompletion_new_pending_view_sockaddr(UringApiPendingKind kind, PyObject *user_data, Py_buffer *view);
PyObject *UringApiCompletion_new_pending_sockaddr(UringApiPendingKind kind, PyObject *user_data);
PyObject *UringApiCompletion_new_pending_path(UringApiPendingKind kind, PyObject *user_data, PyObject *path);
PyObject *UringApiCompletion_new_pending_statx(UringApiPendingKind kind, PyObject *user_data, PyObject *path,
                                               Py_buffer *view);
PyObject *UringApiCompletion_new_pending_statx_fdsize(PyObject *user_data);
UringApiCompletionStatxFdsizeState *UringApiCompletion_get_statx_fdsize_state(UringApiCompletion *self);
PyObject *UringApiCompletion_new_pending_scalar(UringApiPendingKind kind, PyObject *user_data);
UringApiCompletionScalarState *UringApiCompletion_get_scalar_state(UringApiCompletion *self);
int UringApiCompletion_set_skip_success_flag(UringApiCompletion *self, int on);
int UringApiCompletion_set_skip_all_flag(UringApiCompletion *self, int on);
PyObject *UringApiCompletion_new_pending_recvmsg(UringApiPendingKind kind, PyObject *user_data, Py_buffer *view);
PyObject *UringApiCompletion_new_pending_sendmsg(UringApiPendingKind kind, PyObject *user_data, Py_buffer *view);
PyObject *UringApiCompletion_new_multishot_delivered_shell(UringApiCompletion *source, unsigned long long leg_index);
void completion_prep_in_flight_ref(UringApiRing *ring, UringApiCompletion *completion, int res, unsigned int flags);
bool completion_finish_in_flight_ref(UringApiRing *ring, UringApiCompletion *completion);
PyObject *UringApiCompletion_take_user_data(UringApiCompletion *self);
int UringApiCompletion_assign_user_data(UringApiCompletion *self, PyObject *value);
/* py is a new reference when the slot holds a callable. c is the native
 * function when CALLBACK_NATIVE is set. both NULL when the slot is empty.
 * an occupied slot sets exactly one of the two. */
typedef struct UringApiCallbackView {
    PyObject *py;
    UringApiSqCallback c;
} UringApiCallbackView;

UringApiCallbackView UringApiCompletion_read_callback(UringApiCompletion *self);
/* NULL or Py_None clears either kind. any other value must be callable.
 * replaces a native function. */
int UringApiCompletion_assign_callback(UringApiCompletion *self, PyObject *value);
/* NULL clears either kind. replaces a Python callable. */
int UringApiCompletion_assign_c_callback(UringApiCompletion *self, UringApiSqCallback callback);
int UringApiCompletion_complete(UringApiCompletion *self, int res, unsigned int flags);
/* Drop the submitted Py_buffer before a user callback. Zero-copy keeps it
 * until NOTIF. Safe to call when this completion holds no buffer. */
void UringApiCompletion_release_buffer_before_callback(UringApiCompletion *self);
/* no_deliver_multi MORE leg. republish a provided buffer, if this cqe selected one.
 * other kinds do nothing. does not write res or flags on the armed handle.
 * 0, or -1 with the same errors a delivered provided-buffer leg would raise. */
int UringApiCompletion_discard_provided_buffer(UringApiCompletion *self, int res, unsigned int flags);
UringApiCompletionSockaddrState *UringApiCompletion_get_sockaddr_state(UringApiCompletion *self);
UringApiCompletionViewSockaddrState *UringApiCompletion_get_view_sockaddr_state(UringApiCompletion *self);
UringApiCompletionMsgState *UringApiCompletion_get_msg_state(UringApiCompletion *self);
UringApiCompletionPathState *UringApiCompletion_get_path_state(UringApiCompletion *self);
UringApiCompletionStatxState *UringApiCompletion_get_statx_state(UringApiCompletion *self);

#endif
