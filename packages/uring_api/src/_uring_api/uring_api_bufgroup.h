#ifndef URING_API_BUFGROUP_H
#define URING_API_BUFGROUP_H

/* private implementation header; not part of the public C API. */

#include "uring_api_common.h"

typedef struct {
    PyObject_HEAD UringApiRing *ring;
    struct io_uring_buf_ring *ring_buffer;
    unsigned char *storage;
    unsigned int buffer_size;
    unsigned int buffer_count;
    /* leased BufView objects. create and recycle can overlap without ring_mu. */
    atomic_uint leased_count;
    /* armed recv_buf / recv_multishot SQEs. terminal !MORE drops one. */
    atomic_uint inflight;
    /*
     * close() while a receive is armed. The terminal drop unregisters.
     * Not consulted by prepare: closing and then arming again is misuse.
     */
    int close_requested;
    pthread_mutex_t close_mu;
    unsigned short group_id;
    int mask;
    /* ring map_generation at register. caller holds ring_mu to compare. */
    unsigned int map_generation;
} UringApiBufGroup;

extern PyTypeObject UringApiBufGroup_Type;

void UringApiRing_clear_free_buf_group_ids(UringApiRing *ring);
unsigned short UringApiRing_alloc_buf_group_id(UringApiRing *ring);
int UringApiRing_release_buf_group_id(UringApiRing *ring, unsigned short group_id);
PyObject *UringApiBufGroup_create(UringApiRing *ring, unsigned int buffer_size, unsigned int buffer_count);
int UringApiBufGroup_mapping_live(UringApiBufGroup *self);
void UringApiBufGroup_recycle(UringApiBufGroup *self, unsigned int buffer_id);
void UringApiBufGroup_note_leased(UringApiBufGroup *self);
void UringApiBufGroup_note_unleased(UringApiBufGroup *self);
void UringApiBufGroup_note_request(UringApiBufGroup *self);
void UringApiBufGroup_note_request_done(UringApiBufGroup *self);
PyObject *UringApiRing_create_buf_group(UringApiRing *self, URING_API_PARSE_ARGS);

#endif
