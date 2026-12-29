/*
 * Provided-buffer group support for the _uring_api extension.
 */

#include "uring_api_bufgroup.h"
#include "uring_api_core.h"

static void buf_group_lock(UringApiBufGroup *self);
static void buf_group_unlock(UringApiBufGroup *self);

static bool buf_group_is_power_of_two(unsigned long value) { return value != 0 && (value & (value - 1)) == 0; }

void UringApiRing_clear_free_buf_group_ids(UringApiRing *ring) {
    PyMem_Free(ring->free_buf_group_ids);
    ring->free_buf_group_ids = NULL;
    ring->free_buf_group_id_count = 0;
    ring->free_buf_group_id_capacity = 0;
}

unsigned short UringApiRing_alloc_buf_group_id(UringApiRing *ring) {
    if (ring->free_buf_group_id_count > 0) {
        return ring->free_buf_group_ids[--ring->free_buf_group_id_count];
    }
    if (ring->next_buf_group == 0) {
        return 0;
    }
    return ring->next_buf_group++;
}

static void UringApiRing_shrink_free_buf_group_tail(UringApiRing *ring) {
    while (ring->free_buf_group_id_count > 0) {
        unsigned short tail_id = ring->free_buf_group_ids[ring->free_buf_group_id_count - 1];

        if (tail_id != (unsigned short)(ring->next_buf_group - 1)) {
            break;
        }
        ring->free_buf_group_id_count--;
        ring->next_buf_group--;
    }
}

/*
 * Return a buffer-group ID to the per-ring pool after io_uring_free_buf_ring().
 * Returns 0 on success. Returns -1 when freelist growth hits PyMem_Realloc OOM;
 * the ID is then lost for the rest of this ring session (effective pool shrinks).
 * BufGroup create paths must treat -1 as PyErr_NoMemory(). Teardown may ignore
 * -1: the kernel buf ring is already gone and losing reuse of one numeric ID is
 * acceptable best-effort behaviour under memory pressure.
 */
int UringApiRing_release_buf_group_id(UringApiRing *ring, unsigned short group_id) {
    unsigned int new_capacity;
    unsigned short *new_ids;

    if (group_id == 0) {
        return 0;
    }
    if (group_id == (unsigned short)(ring->next_buf_group - 1)) {
        ring->next_buf_group--;
        UringApiRing_shrink_free_buf_group_tail(ring);
        return 0;
    }
    if (ring->free_buf_group_id_count >= ring->free_buf_group_id_capacity) {
        new_capacity = ring->free_buf_group_id_capacity == 0 ? 16 : ring->free_buf_group_id_capacity * 2;
        new_ids = (unsigned short *)PyMem_Realloc(ring->free_buf_group_ids, new_capacity * sizeof(unsigned short));
        if (!new_ids) {
            return -1;
        }
        ring->free_buf_group_ids = new_ids;
        ring->free_buf_group_id_capacity = new_capacity;
    }
    ring->free_buf_group_ids[ring->free_buf_group_id_count++] = group_id;
    return 0;
}

static PyObject *UringApiBufGroup_get_buffer_size(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->buffer_size);
}

static PyObject *UringApiBufGroup_get_buffer_count(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->buffer_count);
}

static PyObject *UringApiBufGroup_get_leased_count(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(atomic_load_explicit(&self->leased_count, memory_order_acquire));
}

static PyObject *UringApiBufGroup_get_inflight_count(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(atomic_load_explicit(&self->inflight, memory_order_acquire));
}

/* true when a receive is armed or a BufView is still leased. not a lock. */
static PyObject *UringApiBufGroup_in_use(UringApiBufGroup *self, PyObject *Py_UNUSED(ignored)) {
    if (atomic_load_explicit(&self->inflight, memory_order_acquire) != 0 ||
        atomic_load_explicit(&self->leased_count, memory_order_acquire) != 0) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *UringApiBufGroup_get_group_id(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->group_id);
}

static PyObject *UringApiBufGroup_get_ring(UringApiBufGroup *self, void *Py_UNUSED(closure)) {
    if (!self->ring) {
        Py_RETURN_NONE;
    }
    return Py_NewRef(self->ring);
}

static void buf_group_lock(UringApiBufGroup *self) { pthread_mutex_lock(&self->close_mu); }

static void buf_group_unlock(UringApiBufGroup *self) { pthread_mutex_unlock(&self->close_mu); }

static int buf_group_mutex_init(UringApiBufGroup *self) {
    if (pthread_mutex_init(&self->close_mu, NULL) != 0) {
        PyErr_NoMemory();
        return -1;
    }
    return 0;
}

static void buf_group_mutex_fini(UringApiBufGroup *self) { pthread_mutex_destroy(&self->close_mu); }

static int UringApiBufGroup_traverse(UringApiBufGroup *self, visitproc visit, void *arg) {
    Py_VISIT(self->ring);
    return 0;
}

/* Caller holds ring_mu. A later re-init sets initialized again, so the
 * generation recorded at register is what still names this mapping. */
int UringApiBufGroup_mapping_live(UringApiBufGroup *self) {
    return self->ring && self->ring->initialized && self->ring_buffer &&
           self->map_generation == self->ring->map_generation;
}

static void UringApiBufGroup_free_buf_ring(UringApiBufGroup *self) {
    unsigned short group_id;
    UringApiRing *ring;

    ring = self->ring;
    group_id = self->group_id;
    if (!ring || !ring->initialized || group_id == 0) {
        self->ring_buffer = NULL;
        return;
    }

    URING_API_BEGIN_RING_LOCK(ring);
    /* a contended acquire drops the GIL. close or re-init can unmap
     * while this thread waits, and re-init can map a new ring before
     * the wait ends. */
    if (!UringApiBufGroup_mapping_live(self)) {
        self->ring_buffer = NULL;
        self->group_id = 0;
    } else {
        (void)io_uring_free_buf_ring(&ring->ring, self->ring_buffer, self->buffer_count, group_id);
        self->ring_buffer = NULL;
        /* Teardown OOM while queueing the ID is non-fatal: the kernel ring is gone. */
        (void)UringApiRing_release_buf_group_id(ring, group_id);
        self->group_id = 0;
    }
    URING_API_END_RING_LOCK();
}

/*
 * Unregister this group. close() is not thread-safe. close_mu pairs this
 * with the terminal CQE so the inflight drop and close_requested agree.
 * Idle unregisters now. Armed sets close_requested and the last terminal
 * CQE unregisters, so the bgid stays put until the kernel is done. That
 * path does not call Python. A second close() before that CQE does nothing.
 */
static PyObject *UringApiBufGroup_close(UringApiBufGroup *self, PyObject *Py_UNUSED(args)) {
    int free_now = 0;

    buf_group_lock(self);
    if (atomic_load_explicit(&self->inflight, memory_order_acquire) > 0) {
        self->close_requested = 1;
    } else {
        free_now = 1;
    }
    buf_group_unlock(self);
    if (free_now) {
        UringApiBufGroup_free_buf_ring(self);
    }
    Py_RETURN_NONE;
}

static int UringApiBufGroup_clear(UringApiBufGroup *self) {
    UringApiBufGroup_free_buf_ring(self);
    Py_CLEAR(self->ring);
    return 0;
}

static void UringApiBufGroup_dealloc(UringApiBufGroup *self) {
    PyObject_GC_UnTrack(self);
    UringApiBufGroup_free_buf_ring(self);
    PyMem_Free(self->storage);
    self->storage = NULL;
    (void)UringApiBufGroup_clear(self);
    buf_group_mutex_fini(self);
    PyObject_GC_Del(self);
}

/* Caller holds ring_mu. On failure group_id is 0, so dealloc does not
 * take ring_mu again. */
static int UringApiBufGroup_register(UringApiBufGroup *self) {
    UringApiRing *ring = self->ring;
    int ret = 0;
    unsigned int index;

    self->group_id = UringApiRing_alloc_buf_group_id(ring);
    if (self->group_id == 0) {
        PyErr_SetString(PyExc_RuntimeError, "buffer group ID space exhausted (max 65535 live groups per ring)");
        return -1;
    }
    self->mask = io_uring_buf_ring_mask(self->buffer_count);
    self->ring_buffer = io_uring_setup_buf_ring(&ring->ring, self->buffer_count, self->group_id, 0, &ret);
    if (!self->ring_buffer) {
        int errnum = normalize_ret_errno(ret);

        if (UringApiRing_release_buf_group_id(ring, self->group_id) < 0) {
            self->group_id = 0;
            PyErr_NoMemory();
            return -1;
        }
        self->group_id = 0;
        ring_note_oserror(errnum);
        return -1;
    }

    for (index = 0; index < self->buffer_count; index++) {
        io_uring_buf_ring_add(self->ring_buffer, self->storage + ((size_t)index * self->buffer_size), self->buffer_size,
                              (unsigned short)index, self->mask, (int)index);
    }
    io_uring_buf_ring_advance(self->ring_buffer, (int)self->buffer_count);
    self->map_generation = ring->map_generation;
    return 0;
}

PyObject *UringApiBufGroup_create(UringApiRing *ring, unsigned int buffer_size, unsigned int buffer_count) {
    UringApiBufGroup *self;
    size_t total_size;
    int failed = 0;

    if (buffer_size == 0) {
        PyErr_SetString(PyExc_ValueError, "buffer_size must be positive");
        return NULL;
    }
    if (!buf_group_is_power_of_two(buffer_count) || buffer_count > USHRT_MAX + 1U) {
        PyErr_SetString(PyExc_ValueError, "buffer_count must be a power of two no larger than 65536");
        return NULL;
    }
    if ((size_t)buffer_count > SIZE_MAX / (size_t)buffer_size) {
        PyErr_SetString(PyExc_ValueError, "buffer pool is too large");
        return NULL;
    }

    /* allocate before ring_mu. GC_New can collect a BufView or BufGroup,
     * and that teardown takes the same non-recursive mutex. */
    self = PyObject_GC_New(UringApiBufGroup, &UringApiBufGroup_Type);
    if (!self) {
        return NULL;
    }
    self->close_requested = 0;
    if (buf_group_mutex_init(self) < 0) {
        PyObject_GC_Del(self);
        return NULL;
    }
    self->ring = ring;
    Py_INCREF(ring);
    self->ring_buffer = NULL;
    self->storage = NULL;
    self->buffer_size = buffer_size;
    self->buffer_count = buffer_count;
    atomic_init(&self->leased_count, 0);
    atomic_init(&self->inflight, 0);
    self->group_id = 0;
    self->mask = 0;
    self->map_generation = 0;

    total_size = (size_t)buffer_count * (size_t)buffer_size;
    self->storage = PyMem_Malloc(total_size);
    if (!self->storage) {
        Py_DECREF(self);
        PyErr_NoMemory();
        return NULL;
    }
    PyObject_GC_Track(self);

    URING_API_BEGIN_RING_LOCK(ring);
    if (ring_check_open(ring) < 0) {
        failed = 1;
    } else if (UringApiBufGroup_register(self) < 0) {
        failed = 1;
    }
    URING_API_END_RING_LOCK();

    if (failed) {
        (void)ring_raise_oserror();
        Py_DECREF(self);
        return NULL;
    }
    return (PyObject *)self;
}

void UringApiBufGroup_recycle(UringApiBufGroup *self, unsigned int buffer_id) {
    /* caller holds ring_mu. a dead mapping must not be republished. */
    if (!UringApiBufGroup_mapping_live(self)) {
        return;
    }
    io_uring_buf_ring_add(self->ring_buffer, self->storage + ((size_t)buffer_id * self->buffer_size), self->buffer_size,
                          (unsigned short)buffer_id, self->mask, 0);
    io_uring_buf_ring_advance(self->ring_buffer, 1);
}

void UringApiBufGroup_note_leased(UringApiBufGroup *self) {
    atomic_fetch_add_explicit(&self->leased_count, 1, memory_order_acq_rel);
}

void UringApiBufGroup_note_unleased(UringApiBufGroup *self) {
    unsigned int previous;

    previous = atomic_fetch_sub_explicit(&self->leased_count, 1, memory_order_acq_rel);
    /* an unlease without a matching lease is our bug. */
    assert(previous > 0);
}

void UringApiBufGroup_note_request(UringApiBufGroup *self) {
    /* not paired with close_requested. prepare after a hard close is misuse. */
    atomic_fetch_add_explicit(&self->inflight, 1, memory_order_acq_rel);
}

void UringApiBufGroup_note_request_done(UringApiBufGroup *self) {
    unsigned int previous;
    int free_now = 0;

    buf_group_lock(self);
    previous = atomic_fetch_sub_explicit(&self->inflight, 1, memory_order_acq_rel);
    /* a terminal CQE without a matching SQE fill is our bug. */
    assert(previous > 0);
    if (previous == 1 && self->close_requested) {
        self->close_requested = 0;
        free_now = 1;
    }
    buf_group_unlock(self);
    (void)previous;
    if (free_now) {
        UringApiBufGroup_free_buf_ring(self);
    }
}

PyObject *UringApiRing_create_buf_group(UringApiRing *self, URING_API_PARSE_ARGS) {
    static char *keywords[] = {"buffer_size", "buffer_count", NULL};
    unsigned long buffer_size;
    unsigned long buffer_count;
    if (!URING_API_PARSE_KEYWORDS("kk", keywords, &buffer_size, &buffer_count)) {
        return NULL;
    }
    if (buffer_size > UINT_MAX || buffer_count > UINT_MAX) {
        PyErr_SetString(PyExc_ValueError, "buffer_size and buffer_count must fit in uint32_t");
        return NULL;
    }

    return UringApiBufGroup_create(self, (unsigned int)buffer_size, (unsigned int)buffer_count);
}

static PyObject *UringApiBufGroup_new(PyTypeObject *Py_UNUSED(type), PyObject *args, PyObject *kwargs) {
    (void)args;
    (void)kwargs;
    PyErr_SetString(PyExc_TypeError, "BufGroup cannot be instantiated directly");
    return NULL;
}

static PyGetSetDef UringApiBufGroup_getset[] = {
    {"buffer_size", (getter)UringApiBufGroup_get_buffer_size, NULL, NULL, NULL},
    {"buffer_count", (getter)UringApiBufGroup_get_buffer_count, NULL, NULL, NULL},
    {"leased_count", (getter)UringApiBufGroup_get_leased_count, NULL, NULL, NULL},
    {"inflight_count", (getter)UringApiBufGroup_get_inflight_count, NULL,
     "Armed recv_buf and recv_multishot requests. One per filled SQE, dropped "
     "on the terminal !MORE CQE. Not the number of leased BufViews.",
     NULL},
    {"group_id", (getter)UringApiBufGroup_get_group_id, NULL, NULL, NULL},
    {"ring", (getter)UringApiBufGroup_get_ring, NULL, NULL, NULL},
    {NULL, NULL, NULL, NULL, NULL},
};

static PyMethodDef UringApiBufGroup_methods[] = {
    {"in_use", (PyCFunction)UringApiBufGroup_in_use, METH_NOARGS,
     "True when inflight_count or leased_count is non-zero.\n"
     "An armed receive that has not selected a buffer is in use.\n"
     "A leased BufView is in use after that receive has completed."},
    {"close", (PyCFunction)UringApiBufGroup_close, METH_NOARGS,
     "Unregister this group.\n"
     "An idle group frees the buf ring now.\n"
     "An armed group waits for the last terminal CQE.\n"
     "A second close() before that CQE does nothing."},
    {NULL, NULL, 0, NULL},
};

PyTypeObject UringApiBufGroup_Type = {
    PyVarObject_HEAD_INIT(NULL, 0).tp_name = "_uring_api.BufGroup",
    .tp_basicsize = sizeof(UringApiBufGroup),
    .tp_dealloc = (destructor)UringApiBufGroup_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC,
    .tp_traverse = (traverseproc)UringApiBufGroup_traverse,
    .tp_clear = (inquiry)UringApiBufGroup_clear,
    .tp_doc = "io_uring provided-buffer group",
    .tp_methods = UringApiBufGroup_methods,
    .tp_getset = UringApiBufGroup_getset,
    .tp_new = UringApiBufGroup_new,
};
