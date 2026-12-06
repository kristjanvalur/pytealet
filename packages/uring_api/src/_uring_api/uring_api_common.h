#ifndef URING_API_COMMON_H
#define URING_API_COMMON_H

/* private implementation header; not part of the public C API. */

#define PY_SSIZE_T_CLEAN

#include <Python.h>
#include <arpa/inet.h>
#include <errno.h>
#include <liburing.h>
#include <limits.h>
#include <netinet/in.h>
#include <pthread.h>
#include <pythread.h>
#include <stdatomic.h>
#include <stdbool.h>

#include "uring_api_completion_kinds.h"
#include <assert.h>
#include <stdint.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#if !defined(IO_URING_VERSION_MAJOR) || !defined(IO_URING_VERSION_MINOR)
#error "uring-api requires liburing >= 2.4 development headers"
#elif IO_URING_VERSION_MAJOR < 2 || (IO_URING_VERSION_MAJOR == 2 && IO_URING_VERSION_MINOR < 4)
#error "uring-api requires liburing >= 2.4 development headers"
#endif

typedef struct UringApiRing UringApiRing;
typedef struct UringApiFdSlot UringApiFdSlot;
typedef int (*UringApiCompletionCallback)(PyObject *ring, PyObject *completion, void *user_data);

#ifndef Py_BEGIN_CRITICAL_SECTION
#define URING_API_USE_PYTHREAD_RING_LOCK 1
#define Py_BEGIN_CRITICAL_SECTION(op)                                                                                  \
    {                                                                                                                  \
        PyThread_type_lock _uring_api_critical_section_lock = ((UringApiRing *)(op))->ring_lock;                       \
        PyThread_acquire_lock(_uring_api_critical_section_lock, WAIT_LOCK);
#define Py_END_CRITICAL_SECTION()                                                                                      \
    PyThread_release_lock(_uring_api_critical_section_lock);                                                           \
    }
#endif

#ifndef Py_BEGIN_CRITICAL_SECTION_MUTEX
#define URING_API_USE_PYTHREAD_MUTEX 1
typedef PyThread_type_lock UringApiMutex;
#define Py_BEGIN_CRITICAL_SECTION_MUTEX(mutex)                                                                         \
    {                                                                                                                  \
        PyThread_type_lock _uring_api_mutex = *(mutex);                                                                \
        PyThread_acquire_lock(_uring_api_mutex, WAIT_LOCK);
#else
typedef PyMutex UringApiMutex;
#endif

#ifdef URING_API_USE_PYTHREAD_MUTEX
#define Py_END_CRITICAL_SECTION_MUTEX()                                                                                \
    PyThread_release_lock(_uring_api_mutex);                                                                           \
    }
#elif !defined(Py_END_CRITICAL_SECTION_MUTEX)
#define Py_END_CRITICAL_SECTION_MUTEX() Py_END_CRITICAL_SECTION()
#endif

/* refcount_mutex may be touched from Py_BEGIN_ALLOW_THREADS drain paths where the
 * thread is detached and PyCriticalSection_* cannot run (free-threaded builds). */
#if defined(URING_API_USE_PYTHREAD_MUTEX)
static inline void uring_api_refcount_mutex_lock(UringApiMutex *mutex) { PyThread_acquire_lock(*mutex, WAIT_LOCK); }

static inline void uring_api_refcount_mutex_unlock(UringApiMutex *mutex) { PyThread_release_lock(*mutex); }
#else
static inline void uring_api_refcount_mutex_lock(UringApiMutex *mutex) { PyMutex_Lock(mutex); }

static inline void uring_api_refcount_mutex_unlock(UringApiMutex *mutex) { PyMutex_Unlock(mutex); }
#endif

/* New reference to *slot.
 *
 * Py_XNewRef only bumps the refcount. On a free-threaded build that bump is
 * atomic, but the pointer was already loaded, and the object can be freed
 * before the incref. CPython has no helper that loads a shared PyObject *
 * and increfs it: the caller has to supply the protocol that keeps the
 * object alive. This one is the mutex form. mutex may be NULL when the slot
 * is not shared. A NULL slot returns NULL and sets no exception.
 *
 * The writer must hold the same mutex across its store and Py_DECREF the old
 * object only after releasing it. Do not call this while mutex is held:
 * the mutex is not recursive, and Py_XNewRef must not run Python under it.
 */
static inline PyObject *uring_api_xnewref_locked(UringApiMutex *mutex, PyObject **slot) {
    PyObject *value;

    if (mutex != NULL) {
        uring_api_refcount_mutex_lock(mutex);
    }
    value = Py_XNewRef(*slot);
    if (mutex != NULL) {
        uring_api_refcount_mutex_unlock(mutex);
    }
    return value;
}

#include "uring_api_idle.h"

#ifndef _PyCFunction_CAST
#define _PyCFunction_CAST(func) ((PyCFunction)(void (*)(void))(func))
#endif

/* 3.15 added PyArg_ParseArrayAndKeywords for METH_FASTCALL | METH_KEYWORDS.
 * tp_new / tp_init still take a tuple+dict and keep PyArg_ParseTupleAndKeywords.
 */
#if PY_VERSION_HEX >= 0x030F0000
#define URING_API_HAS_PARSEARRAY 1
#define URING_API_METH_KEYWORDS (METH_FASTCALL | METH_KEYWORDS)
#define URING_API_PARSE_ARGS PyObject *const *args, Py_ssize_t nargs, PyObject *kwnames
#define URING_API_PARSE_PASS args, nargs, kwnames
#define URING_API_PARSE_KEYWORDS(fmt, kwlist, ...)                                                                     \
    PyArg_ParseArrayAndKeywords(args, nargs, kwnames, (fmt), (const char *const *)(kwlist), __VA_ARGS__)
#else
#define URING_API_HAS_PARSEARRAY 0
#define URING_API_METH_KEYWORDS (METH_VARARGS | METH_KEYWORDS)
#define URING_API_PARSE_ARGS PyObject *args, PyObject *kwargs
#define URING_API_PARSE_PASS args, kwargs
#define URING_API_PARSE_KEYWORDS(fmt, kwlist, ...)                                                                     \
    PyArg_ParseTupleAndKeywords(args, kwargs, (fmt), (kwlist), __VA_ARGS__)
#endif

typedef enum {
    URING_API_RECEIVE_IDLE = 0,
    URING_API_RECEIVE_WAITING = 1,
    URING_API_RECEIVE_DELIVERING = 2,
} UringApiReceiveState;

typedef enum {
    URING_API_PENDING_RECV = URING_API_COMPLETION_KIND_RECV,
    URING_API_PENDING_SEND = URING_API_COMPLETION_KIND_SEND,
    URING_API_PENDING_WAKE = URING_API_COMPLETION_KIND_WAKE,
    URING_API_PENDING_SENDTO = URING_API_COMPLETION_KIND_SENDTO,
    URING_API_PENDING_RECVMSG = URING_API_COMPLETION_KIND_RECVMSG,
    URING_API_PENDING_ACCEPT = URING_API_COMPLETION_KIND_ACCEPT,
    URING_API_PENDING_CONNECT = URING_API_COMPLETION_KIND_CONNECT,
    URING_API_PENDING_CANCEL = URING_API_COMPLETION_KIND_CANCEL,
    URING_API_PENDING_SHUTDOWN = URING_API_COMPLETION_KIND_SHUTDOWN,
    URING_API_PENDING_CLOSE = URING_API_COMPLETION_KIND_CLOSE,
    URING_API_PENDING_SENDMSG = URING_API_COMPLETION_KIND_SENDMSG,
    URING_API_PENDING_SOCKET = URING_API_COMPLETION_KIND_SOCKET,
    URING_API_PENDING_RECV_MULTISHOT = URING_API_COMPLETION_KIND_RECV_MULTISHOT,
    URING_API_PENDING_SEND_ZC = URING_API_COMPLETION_KIND_SEND_ZC,
    URING_API_PENDING_SENDMSG_ZC = URING_API_COMPLETION_KIND_SENDMSG_ZC,
    URING_API_PENDING_RECV_BUF = URING_API_COMPLETION_KIND_RECV_BUF,
    URING_API_PENDING_POLL = URING_API_COMPLETION_KIND_POLL,
    URING_API_PENDING_POLL_MULTISHOT = URING_API_COMPLETION_KIND_POLL_MULTISHOT,
    URING_API_PENDING_POLL_REMOVE = URING_API_COMPLETION_KIND_POLL_REMOVE,
    URING_API_PENDING_READ = URING_API_COMPLETION_KIND_READ,
    URING_API_PENDING_WRITE = URING_API_COMPLETION_KIND_WRITE,
    URING_API_PENDING_OPENAT = URING_API_COMPLETION_KIND_OPENAT,
    URING_API_PENDING_STATX = URING_API_COMPLETION_KIND_STATX,
    URING_API_PENDING_STATX_FDSIZE = URING_API_COMPLETION_KIND_STATX_FDSIZE,
    URING_API_PENDING_SEND_ALL = URING_API_COMPLETION_KIND_SEND_ALL,
} UringApiPendingKind;

typedef enum {
    URING_API_COMPLETION_STATE_NONE = 0,
    URING_API_COMPLETION_STATE_VIEW,
    URING_API_COMPLETION_STATE_BUF_GROUP,
    URING_API_COMPLETION_STATE_SOCKADDR,
    URING_API_COMPLETION_STATE_VIEW_SOCKADDR,
    URING_API_COMPLETION_STATE_MSG,
    URING_API_COMPLETION_STATE_PATH,
    URING_API_COMPLETION_STATE_STATX,
    URING_API_COMPLETION_STATE_STATX_FDSIZE,
    URING_API_COMPLETION_STATE_SCALAR,
} UringApiCompletionStateKind;

typedef struct UringApiCompletion {
    PyObject_HEAD UringApiPendingKind kind;
    PyObject *user_data;
    PyObject *cancel_target;
    int res;
    unsigned int flags;
    PyObject *result;
    unsigned long long sequence;
    int aux_refcount;
    /* borrowed ring->refcount_mutex; set at prepare. NULL on shells / unprepared. */
    UringApiMutex *aux_lock;
    /* packed: MULTISHOT | AUX_DECREF | PREPARED | SKIP_SUCCESS | USER_DATA_CLEAR |
     * SEND_ALL_ABANDON | CONFLICT_QUEUED | SKIP_ALL | NO_DELIVER_MULTI.
     * bit 5 was SEND_ALL_CONT. bit 8 was FILL_WAIT. both left unused.
     * atomic: cancel sets ABANDON under the ring CS while CQE drain may set
     * AUX_DECREF under refcount_mutex. */
    atomic_uint_least16_t bits;
    /* configured link timeout. prepare copies it; the timeout SQE owns
     * that copy. this field is only what Completion.timeout reads. */
    struct __kernel_timespec link_ts;
    uint8_t has_link_timeout;
    void *state;
} UringApiCompletion;

typedef struct UringApiStagedCQE {
    int res;
    unsigned int flags;
    UringApiCompletion *completion;
    unsigned long long leg_index;
} UringApiStagedCQE;

/* extra serve workers: copied CQEs, not the kernel CQ. */
typedef struct UringApiCqeFifo {
    UringApiStagedCQE *items;
    size_t head;
    size_t count;
    size_t cap;
} UringApiCqeFifo;

typedef struct UringApiCompletionFifo {
    UringApiCompletion **items;
    size_t head;
    size_t count;
    size_t cap;
} UringApiCompletionFifo;

struct UringApiFdSlot {
    int fd;
    /* send-all whose SQE is filled or in-kernel. borrowed. */
    UringApiCompletion *active;
    /* set when a nowait send_all fails, or by abort_queue. stays until
     * a close of this fd has its SQE taken. SO_LINGER is set with the
     * flag and is not cleared here. abortive=True on a close does not
     * set this. */
    int abortive;
    UringApiCompletionFifo fifo;
    struct UringApiFdSlot *hash_next;
};

/* solo wait() publish rule. auto_submit must also be on.
 * service threads do not read this. they publish only when the
 * unblocked count would hit zero, and an empty publish does not
 * enter on a plain ring.
 * WHEN_WAITER_HELD is the stored value for a plain ring. nothing reads
 * it. the solo flush uses the per-thread publish count directly.
 * END_OF_TURN: SQPOLL. the solo flush publishes when the count moved,
 * including a direct nowait. publishing that tail is not an
 * io_uring_enter from this thread. */
enum {
    URING_API_CALLBACK_SUBMIT_OFF = 0,
    URING_API_CALLBACK_SUBMIT_WHEN_WAITER_HELD = 1,
    URING_API_CALLBACK_SUBMIT_END_OF_TURN = 2
};

/* automatic io_uring_enter decisions. ring_submission_policy_apply fills
 * this from auto_submit, make_room, and SQPOLL. the same flags apply on
 * every thread. setup flags such as SINGLE_ISSUER and DEFER_TASKRUN are
 * not read here: a thread that must not enter finds out from
 * io_uring_enter, as OSError. a path that does not enter does not raise.
 * before_reap follows auto_submit and is the lone wait() flush. on_sq_full
 * follows make_room. the two are independent and both default on.
 * service threads ignore both. they publish when cqe_unblocked would
 * hit zero, which includes the driving thread until it parks.
 * SQPOLL uses the same lone-wait points. io_uring_submit copies the tail
 * and the kernel thread issues. callback_submit is END_OF_TURN in that
 * mode, so a direct nowait moves the solo publish count.
 * a full SQ with make_room off returns
 * without entering and the caller raises SubmissionQueueFull. a lone
 * wait() publishes before the first reap, and again after a burst when
 * this thread's publish count moved. under SQPOLL that before-reap
 * publish includes a nowait-only queue. liburing copies the
 * tail when its userspace head is behind and skips the enter when that
 * copy published nothing. a plain ring moves the count for a waitable
 * SQE. SQPOLL also moves it for a direct nowait. submit stats
 * in that mode count sqe_tail minus liburing's userspace head, not SQEs
 * the kernel thread has not issued. housekeeping is a next leg, or a
 * copy off a per-fd FIFO. on a lone wait() both flush when the SQ is
 * full even if make_room is off, and the post-burst publish ignores
 * auto_submit. that publish copies the whole unpublished tail, so an
 * application SQE already queued can ride along. while
 * serve_completions is running they follow make_room, the same as a
 * caller prepare, and go out on the service publish. the send_all
 * completion is the only FIFO drain. a failed copy leaves the head
 * queued and raises. the library does not complete those parked ops.
 * see docs/AUTO_SUBMIT.md. */
typedef struct UringApiSubmissionPolicy {
    bool auto_submit;
    /* prepare submits to free a slot. independent of auto_submit. */
    bool make_room;
    unsigned char callback_submit;
} UringApiSubmissionPolicy;

/* ring_flush_pending bucket. 0 is the owning thread so a zeroed ring needs
 * no init: submit(), the wait() flush, and the submit before wait_idle.
 * Nested flushes keep the pushed bucket. A full-SQ make-room flush pushes
 * SQ_FULL so it is not counted as that deliberate enter. poll() never submits. */
enum {
    URING_API_SUBMIT_MAIN = 0,
    URING_API_SUBMIT_WORKER = 1,
    URING_API_SUBMIT_SQ_FULL = 2,
    URING_API_SUBMIT_KIND_COUNT = 3
};

/* Live counters, embedded in the ring (not a separate allocation). Plain
 * fields are written under the ring critical section. The atomics are written
 * only by the unique waiter. cq_overflow is not stored here: stats() copies
 * the kernel counter into the public snapshot. */
typedef struct UringApiStatCounters {
    uint64_t sqe;
    uint64_t sq_full;
    uint64_t next_leg;
    uint64_t submit_events[URING_API_SUBMIT_KIND_COUNT];
    uint64_t submit_sqes[URING_API_SUBMIT_KIND_COUNT];
    _Atomic uint64_t cqe;
    /* one reap that returned a CQE, plus how many CQEs that drain consumed.
     * empty timeout / peek is not an event. unique waiter only.
     * wait_calls counts every Ring.wait() that reached the reap, empty or
     * not. poll() and serve_completions are not included. */
    _Atomic uint64_t wait_calls;
    _Atomic uint64_t wait_front_events;
    _Atomic uint64_t wait_front_cqes;
    _Atomic uint64_t wait_back_events;
    _Atomic uint64_t wait_back_cqes;
} UringApiStatCounters;

/* omitted Ring(publish_threshold=) and an empty URING_API_PUBLISH_THRESHOLD.
 * stored only. the service loop publishes when cqe_unblocked would hit
 * zero and does not read this. */
#define URING_API_DEFAULT_PUBLISH_THRESHOLD 0u

struct UringApiRing {
    PyObject_HEAD struct io_uring ring;
    PyObject *delivery_callback;
    PyObject *delivery_exception_handler;
    /* optional: hook(context) when a nowait CQE fails (res < 0) */
    PyObject *nowait_error_handler;
    UringApiCompletionCallback c_delivery_callback;
    void *c_delivery_callback_user_data;
#ifdef URING_API_USE_PYTHREAD_RING_LOCK
    PyThread_type_lock ring_lock;
#endif
    /* completion workers: one kernel waiter dumps CQEs; the rest pack one each. */
    pthread_mutex_t cqe_mu;
    pthread_cond_t cqe_cv;
    UringApiCqeFifo cqe_queue;
    int cqe_waiting;
    /* threads that can still publish later. starts at 1 for the driving
     * thread. each serve_completions thread adds one on entry and drops
     * it on the way out. a thread drops it while blocked in cond_wait or
     * in the kernel reap. wait_idle uses those same sleeps, including
     * when it is the sole reaper. the thread that would hit zero
     * publishes first. a host that only polls never drops its count:
     * workers then never publish, and a later switch can take that
     * thread out of the count. protected by cqe_mu. */
    int cqe_unblocked;
    /* stored from the constructor. the service loop does not read it:
     * a thread publishes only when cqe_unblocked would hit zero.
     * lone wait() does not read it either. */
    unsigned int publish_threshold;
    /* stored from the constructor, in nanoseconds. the service loop
     * does not read it. lone wait() does not read it either. */
    uint64_t publish_interval_ns;
    /* CLOCK_MONOTONIC of the last publish that copied SQEs, or of ring
     * open when nothing has been copied yet. 0 if that clock read failed.
     * an empty flush does not move it. */
    uint64_t last_publish_ns;
    /* poll(), and the latch a wait() consumes before it parks. break_wait
     * sets cqe_wake_sticky; the next blocking poll/wait consumes it.
     * cqe_waiter_in_enter is poll() inside io_uring_enter. break_wait posts
     * a wake NOP for that enter. poll() does not join the reap loop. */
    int cqe_wake_sticky;
    int cqe_waiter_in_enter;
    /* wait() or wait_idle() in the shared reap loop. Not a service
     * worker. With no other participant this thread is the reaper.
     * The unique reaper adds it to the participant count and pushes a
     * CQE copy when that count is more than one. wait_leave is sticky
     * until that call returns. wait_in_enter is 1 only while that
     * thread is inside io_uring_enter. break_wait also NOPs poll()
     * (cqe_waiter_in_enter). */
    int wait_in_loop;
    /* 1 while the creating thread is inside wait_idle(). break_wait from
     * that thread sets wait_leave even when skip_owner_break_wait is on.
     * a call before the wait, or while another thread is the waiter,
     * still heeds the flag. cleared with wait_in_loop. */
    int owner_in_wait_idle;
    int wait_leave;
    int wait_in_enter;
    UringApiMutex refcount_mutex;
    UringApiIdlePark idle;
    unsigned int delivery_active_workers;
    unsigned int receive_state;
    unsigned short next_buf_group;
    unsigned short *free_buf_group_ids;
    unsigned int free_buf_group_id_count;
    unsigned int free_buf_group_id_capacity;
    unsigned int setup_flags;
    /* 0 = unset (closed). creating thread, latched at queue_init.
     * submit stats and skip_owner_break_wait use it. a setup flag that
     * forbids io_uring_enter is the kernel's EEXIST, not a check here. */
    unsigned long long owner_thread_id;
    bool delivery_stop_requested;
    bool initialized;
    /* automatic enters. filled from auto_submit, make_room, and the setup flags. */
    UringApiSubmissionPolicy submission_policy;
    /* SQ holds an SQE the next wait() should submit. set when a Completion
     * is attached to an SQE, and when a cancel is queued, except a nowait
     * cancel of a recv_multishot with no_deliver_multi (nothing to wait for).
     * a direct close, shutdown, or poll_remove does not set it. one that was
     * parked on a conflict FIFO does, so the wait that releases
     * the tail also submits it. cleared once a submit publishes the SQ.
     * under SQPOLL that is the tail copy, not the kernel thread consuming
     * the SQE. a non-waitable SQE already ahead of a waitable one still
     * rides that submit: the SQ is ordered. */
    bool sq_waitable;
    /* fixed at init (default true). break_wait from the creating thread
     * does nothing, so that thread does not latch an empty wait. false
     * when another thread waits: the owner's break_wait must stick even
     * if it arrives before that wait parks. */
    bool skip_owner_break_wait;
    /* waitable Completions with an in-flight prepare ref (not construct-only;
     * ordinary nowait is excluded, nowait send_all is counted until terminal).
     * ++ at that INCREF, -- when the ref is dropped. */
    unsigned int pending_count;
    /* per-fd send-all busy slots. a send_all completion drains that fd. */
    UringApiFdSlot **fd_slots;
    size_t fd_slot_cap;
    size_t fd_slot_count;
    /* monotonic counters. no reset. embedded so the ring's own fields stay
     * the operational state. */
    UringApiStatCounters stats;
    /* ring_flush_pending bucket. not a counter. */
    unsigned char submit_kind;
};

/* Caller holds the ring critical section. */
static inline unsigned char ring_submit_kind_push(UringApiRing *self, unsigned char kind) {
    unsigned char saved = self->submit_kind;

    self->submit_kind = kind;
    return saved;
}

static inline void ring_submit_kind_pop(UringApiRing *self, unsigned char saved) { self->submit_kind = saved; }

static inline void ring_note_sqe(UringApiRing *self) { self->stats.sqe++; }

static inline void ring_note_sq_full(UringApiRing *self) { self->stats.sq_full++; }

static inline void ring_note_next_leg(UringApiRing *self) { self->stats.next_leg++; }

/* 0 when the clock read fails. caller may hold the ring CS: this is a vDSO call. */
static inline uint64_t ring_monotonic_ns(void) {
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static inline void ring_note_submit(UringApiRing *self, int submitted) {
    unsigned int kind;
    uint64_t now;

    if (submitted <= 0) {
        return;
    }
    /* an empty flush must not restart the publish interval. */
    now = ring_monotonic_ns();
    if (now != 0) {
        self->last_publish_ns = now;
    }
    kind = self->submit_kind;
    assert(kind < URING_API_SUBMIT_KIND_COUNT);
    self->stats.submit_events[kind]++;
    self->stats.submit_sqes[kind] += (uint64_t)submitted;
}

/* Single writer: the unique CQ waiter. Relaxed load/store is defined for a
 * concurrent stats() read and cheaper than a locked fetch-add. */
static inline void ring_note_relaxed(_Atomic uint64_t *slot, uint64_t n) {
    uint64_t cur = atomic_load_explicit(slot, memory_order_relaxed);

    atomic_store_explicit(slot, cur + n, memory_order_relaxed);
}

static inline void ring_note_cqe(UringApiRing *self) { ring_note_relaxed(&self->stats.cqe, 1); }

/* n == 0 is an empty reap: not an event, so it does not dilute cqes/events. */
static inline void ring_note_wait_burst(_Atomic uint64_t *events, _Atomic uint64_t *cqes, uint64_t n) {
    if (n == 0) {
        return;
    }
    ring_note_relaxed(events, 1);
    ring_note_relaxed(cqes, n);
}

extern PyTypeObject UringApiRing_Type;
extern PyTypeObject UringApiCompletion_Type;

#define URING_API_C_MULTISHOT ((uint16_t)(1u << 0))
#define URING_API_C_AUX_DECREF ((uint16_t)(1u << 1))
#define URING_API_C_PREPARED ((uint16_t)(1u << 2))
#define URING_API_C_SKIP_SUCCESS ((uint16_t)(1u << 3))
#define URING_API_C_USER_DATA_CLEAR ((uint16_t)(1u << 4))
/* bit 5 was SEND_ALL_CONT. left unused so later bits stay put. */
#define URING_API_C_SEND_ALL_ABANDON ((uint16_t)(1u << 6))
#define URING_API_C_CONFLICT_QUEUED ((uint16_t)(1u << 7))
/* bit 8 was FILL_WAIT. left unused so later bits stay put. */
#define URING_API_C_SKIP_ALL ((uint16_t)(1u << 9))
/* multishot only. further CQEs of that operation are not delivered.
 * settable after prepare. ignored when the completion is not multishot. */
#define URING_API_C_NO_DELIVER_MULTI ((uint16_t)(1u << 10))
/* SQE uses fd -1. set when the op leaves an abortive slot. the stored
 * fd stays the descriptor the caller passed. close does not set this.
 * a zero-copy kind prepped as a copying send drops its in-flight ref
 * on that one CQE. */
#define URING_API_C_FD_POISON ((uint16_t)(1u << 11))

static inline int completion_has_bit(const UringApiCompletion *c, uint16_t bit) {
    return (atomic_load_explicit(&c->bits, memory_order_acquire) & bit) != 0;
}

/* stored fd stays the caller's descriptor. a poisoned op submits -1. */
static inline int completion_sqe_fd(const UringApiCompletion *c, int fd) {
    if (completion_has_bit(c, URING_API_C_FD_POISON)) {
        return -1;
    }
    return fd;
}

static inline void completion_set_bit(UringApiCompletion *c, uint16_t bit) {
    atomic_fetch_or_explicit(&c->bits, bit, memory_order_acq_rel);
}

static inline void completion_clear_bit(UringApiCompletion *c, uint16_t bit) {
    atomic_fetch_and_explicit(&c->bits, (uint_least16_t)~bit, memory_order_acq_rel);
}

static inline int completion_is_accepted(const UringApiCompletion *c) {
    return completion_has_bit(c, URING_API_C_PREPARED) || completion_has_bit(c, URING_API_C_CONFLICT_QUEUED);
}

#define URING_API_CAPI_FEATURES (URING_API_CAPI_FEATURE_CORE)

extern PyObject *UringApiSubmissionQueueFullError;

#endif
