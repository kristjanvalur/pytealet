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
/* per-SQ native callback. the token is completion.user_data. the ring is
 * an argument because the completion has no back-pointer. */
typedef int (*UringApiSqCallback)(PyObject *ring, PyObject *completion);

/* ring_mu is the exclusive hold for SQ fill, submit, the conflict FIFO,
 * close/unmap, callback pointers, and serving flags. It stays held across
 * Py_BEGIN_ALLOW_THREADS. A Python critical section cannot do that: on a
 * GIL build from 3.13 the macro is a no-op, and on a free-threaded build
 * detach suspends the section. The mutex is not recursive. Do not
 * GC-allocate or drop the last BufView or BufGroup reference while it is
 * held: that teardown takes ring_mu again. Do not call PyErr_SetFromErrno
 * while it is held: that helper can run cyclic GC. Record the errno and
 * raise after the mutex is dropped. Lock order is ring_mu, then
 * completion_mu. BufView takes its own object critical section first,
 * then ring_mu. */
static inline void uring_api_ring_mu_lock(pthread_mutex_t *mu) {
    /* trylock keeps the GIL on the uncontended path. a contended wait
     * drops the GIL: the holder may already have dropped it while keeping
     * ring_mu, and a waiter blocked with the GIL held would stop that
     * holder from taking the GIL back. the caller holds the GIL. */
    if (pthread_mutex_trylock(mu) == 0) {
        return;
    }
    Py_BEGIN_ALLOW_THREADS;
    pthread_mutex_lock(mu);
    Py_END_ALLOW_THREADS;
}

#define URING_API_BEGIN_RING_LOCK(ring)                                                                                \
    {                                                                                                                  \
        pthread_mutex_t *_uring_api_ring_mu = &(ring)->ring_mu;                                                        \
        uring_api_ring_mu_lock(_uring_api_ring_mu);
#define URING_API_END_RING_LOCK()                                                                                      \
    pthread_mutex_unlock(_uring_api_ring_mu);                                                                          \
    }

/* completion_mu and BufGroup.close_mu are pthread mutexes. They stay
 * lockable from a detached thread, and a contended wait parks without
 * dropping ring_mu. */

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
static inline PyObject *uring_api_xnewref_locked(pthread_mutex_t *mutex, PyObject **slot) {
    PyObject *value;

    if (mutex != NULL) {
        pthread_mutex_lock(mutex);
    }
    value = Py_XNewRef(*slot);
    if (mutex != NULL) {
        pthread_mutex_unlock(mutex);
    }
    return value;
}

#include "uring_api_host_wait.h"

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
    /* one callback word. CALLBACK_NATIVE selects a UringApiSqCallback.
     * clear selects a PyObject * callable, or empty when the word is 0.
     * a kind change stores 0, then the bit, then the pointer. MORE shells
     * copy the bit and the word. not cleared with user_data. */
    atomic_uintptr_t callback;
    PyObject *cancel_target;
    int res;
    unsigned int flags;
    PyObject *result;
    unsigned long long sequence;
    int aux_refcount;
    /* borrowed ring->completion_mu; set at prepare. NULL on shells / unprepared. */
    pthread_mutex_t *aux_lock;
    /* packed: MULTISHOT | AUX_DECREF | PREPARED | SKIP_SUCCESS | USER_DATA_CLEAR |
     * SEND_ALL_ABANDON | CONFLICT_QUEUED | SKIP_ALL | NO_DELIVER_MULTI |
     * FD_POISON | CALLBACK_NATIVE.
     * bit 5 was SEND_ALL_CONT. bit 8 was FILL_WAIT. both left unused.
     * atomic: cancel sets ABANDON under ring_mu while CQE drain may set
     * AUX_DECREF under completion_mu. */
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

/* staged copies of ready CQEs. the unique waiter pushes; every participant
 * pulls, including a lone reaper. not the kernel CQ. */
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

/* ring_flush_pending bucket. 0 is the owning thread so a zeroed ring needs
 * no init: submit(), and a blocking wait() whose sleep publishes.
 * Nested flushes keep the pushed bucket. A full-SQ make-room flush pushes
 * SQ_FULL so it is not counted as that deliberate enter. wait() and
 * poll() publish the unpublished tail and count as that thread's publish. */
enum {
    URING_API_SUBMIT_MAIN = 0,
    URING_API_SUBMIT_WORKER = 1,
    URING_API_SUBMIT_SQ_FULL = 2,
    URING_API_SUBMIT_KIND_COUNT = 3
};

/* Live counters, embedded in the ring (not a separate allocation). Plain
 * fields are written under ring_mu. The atomics are written
 * only by the unique waiter. cq_overflow is not stored here: stats() copies
 * the kernel counter into the public snapshot. */
typedef struct UringApiStatCounters {
    uint64_t sqe;
    uint64_t sq_full;
    uint64_t next_leg;
    uint64_t submit_events[URING_API_SUBMIT_KIND_COUNT];
    uint64_t submit_sqes[URING_API_SUBMIT_KIND_COUNT];
    _Atomic uint64_t cqe;
    /* wait_calls counts every Ring.wait() that reached the reap, empty or
     * not. poll() and serve_completions are not included.
     * reap_* is one reap that returned a CQE, plus how many CQEs that
     * drain consumed. empty timeout / peek is not an event. the unique
     * waiter writes both, whether that waiter is wait() or a service
     * thread. */
    _Atomic uint64_t wait_calls;
    _Atomic uint64_t reap_events;
    _Atomic uint64_t reap_cqes;
} UringApiStatCounters;

struct UringApiRing {
    PyObject_HEAD struct io_uring ring;
    PyObject *delivery_callback;
    PyObject *delivery_exception_handler;
    /* optional: hook(context) when a nowait CQE fails (res < 0) */
    PyObject *nowait_error_handler;
    UringApiCompletionCallback c_delivery_callback;
    void *c_delivery_callback_user_data;
    /* ring_mu guards SQ fill, submit, the conflict FIFO, close/unmap,
     * callback pointers, and serving flags. it stays held across
     * Py_BEGIN_ALLOW_THREADS. */
    pthread_mutex_t ring_mu;
    /* cqe_mu and cqe_cv guard the copy queue and the unique waiter.
     * cqe_cv is CLOCK_MONOTONIC, the same clock as the wait deadlines. */
    pthread_mutex_t cqe_mu;
    pthread_cond_t cqe_cv;
    UringApiCqeFifo cqe_queue;
    int cqe_waiting;
    /* threads that can still publish later. starts at 1 for the driving
     * thread. each serve_completions thread adds one on entry and drops
     * it on the way out. a thread drops it while blocked in cond_wait or
     * in the kernel reap. wait() uses those same sleeps, including
     * when it is the sole reaper. publish when the decrement lands on
     * min_sleeping. that floor starts at 1: the owner is counted and is
     * not yet a sleeper, so the last worker publishes. the first blocking
     * wait() drops the floor to 0 and leaves it there. wait() and poll()
     * publish the unpublished tail. a zero timeout does not drop the
     * floor. poll() does not either. note_driver_waiting does
     * not. after the drop, a
     * sleep publishes only when it would leave nobody awake. both fields
     * are protected by cqe_mu. */
    int cqe_unblocked;
    int min_sleeping;
    /* host participant in the shared reap loop: wait() or poll().
     * not a service worker. with no other participant this thread is
     * the reaper. wait_leave is the one break_wait latch. it ends
     * whichever of those calls is in the loop, or the next one if that
     * call has not entered yet. stop_serving does not set it. the host
     * stack leaves on the latch or its deadline, not on the stop flag.
     * the call that sees it clears the latch on the way out, including
     * a zero timeout. it does not stick for
     * a later call. wait_in_enter is 1 while that call is inside
     * io_uring_enter. break_wait posts a wake NOP for that enter. */
    int wait_in_loop;
    /* 1 while the creating thread is inside wait() or poll(). break_wait from
     * that thread sets wait_leave even when skip_owner_break_wait is on.
     * a call before the wait, or while another thread is the waiter,
     * still heeds the flag. cleared with wait_in_loop. */
    int owner_in_wait;
    int wait_leave;
    /* a user-visible callback has run since the host last cleared
     * wait_leave. auto_break latches once the copy queue is empty,
     * including when a later silent copy is what emptied it, and
     * when that callback raised. */
    int auto_break_seen;
    int wait_in_enter;
    /* guards aux_refcount, user_data, and the callback word.
     * taken from attached and detached threads. pending_count is atomic. */
    pthread_mutex_t completion_mu;
    UringApiHostWait host_wait;
    unsigned int delivery_active_workers;
    unsigned short next_buf_group;
    unsigned short *free_buf_group_ids;
    unsigned int free_buf_group_id_count;
    unsigned int free_buf_group_id_capacity;
    /* bumped under ring_mu after a successful unmap. a BufGroup records
     * the value at register, so teardown can tell a later re-init from
     * the mapping that group still points at. */
    unsigned int map_generation;
    unsigned int setup_flags;
    /* 0 = unset (closed). creating thread, latched at queue_init.
     * submit stats and skip_owner_break_wait use it. a setup flag that
     * forbids io_uring_enter is the kernel's EEXIST, not a check here. */
    unsigned long long owner_thread_id;
    /* sticky until reset_serving. a serve that has not entered yet
     * still sees it and returns. */
    bool delivery_stop_requested;
    bool initialized;
    /* fixed at init (default true). break_wait from the creating thread
     * does nothing, so that thread does not latch an empty wait. false
     * when another thread waits: the owner's break_wait must stick even
     * if it arrives before that wait parks. */
    bool skip_owner_break_wait;
    /* fixed at init (default false). after a user-visible callback,
     * latch wait_leave the same way break_wait does once the copy
     * queue is empty. a later silent copy can be the one that empties
     * it. a silent-only burst does not latch. */
    bool auto_break;
    /* fixed at init. omitted follows SQPOLL: on when that bit is set.
     * after an SQE is filled, publish the unpublished tail. an explicit
     * false keeps lazy publish even on SQPOLL. an explicit true publishes
     * after each fill on either ring. */
    bool always_submit;
    /* waitable Completions with an in-flight prepare ref (not construct-only;
     * ordinary nowait is excluded, nowait send_all is counted until terminal).
     * ++ at that INCREF, -- when the ref is dropped. prepare and drain can
     * overlap, so the count is atomic. */
    atomic_uint pending_count;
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

/* Caller holds ring_mu. */
static inline unsigned char ring_submit_kind_push(UringApiRing *self, unsigned char kind) {
    unsigned char saved = self->submit_kind;

    self->submit_kind = kind;
    return saved;
}

static inline void ring_submit_kind_pop(UringApiRing *self, unsigned char saved) { self->submit_kind = saved; }

static inline void ring_note_sqe(UringApiRing *self) { self->stats.sqe++; }

static inline void ring_note_sq_full(UringApiRing *self) { self->stats.sq_full++; }

static inline void ring_note_next_leg(UringApiRing *self) { self->stats.next_leg++; }

static inline void ring_note_submit(UringApiRing *self, int submitted) {
    unsigned int kind;

    if (submitted <= 0) {
        return;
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
/* callback word is a UringApiSqCallback, not a PyObject *. bit 12.
 * not the pointer low bit: a function pointer need not be even. */
#define URING_API_C_CALLBACK_NATIVE ((uint16_t)(1u << 12))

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

/* one successful waitable prepare() → one pending_count, wherever the handle
 * lands (SQ or conflict FIFO). skip_all (tagged SQE) is excluded: success
 * may skip the CQE, so there is nothing to decrement later. send_all always
 * counts (re-arm, in-flight ref). skip_success keeps the Completion* and
 * counts until the CQE retires that ref. */
static inline int completion_counts_pending(const UringApiCompletion *completion) {
    if (completion->kind == URING_API_PENDING_SEND_ALL) {
        return 1;
    }
    return !completion_has_bit(completion, URING_API_C_SKIP_ALL);
}

#define URING_API_CAPI_FEATURES (URING_API_CAPI_FEATURE_CORE)

#endif
