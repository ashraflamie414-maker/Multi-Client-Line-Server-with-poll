#ifndef RING_BUFFER_H
#define RING_BUFFER_H

#include <stddef.h>

/*
 * Module 2: O(1) Circular Ring Buffer
 *
 * Eliminates O(N) memmove shifts on partial TCP reads and writes.
 * Supports wrap-around writes and zero-copy contiguous peeks for send().
 */
typedef struct {
    char *data;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
} RingBuffer;

/* Allocate internal storage of `capacity` bytes. Returns 0 on success, -1 on error. */
int rb_init(RingBuffer *rb, size_t capacity);

/* Free internal storage and zero all fields. */
void rb_free(RingBuffer *rb);

/* Return number of readable bytes currently stored. */
size_t rb_size(const RingBuffer *rb);

/* Return number of free writable bytes remaining. */
size_t rb_space(const RingBuffer *rb);

/* Write up to min(len, rb_space(rb)) bytes in at most two memcpy calls. */
size_t rb_write(RingBuffer *rb, const char *src, size_t len);

/*
 * Set *ptr to the first readable byte (rb->data + rb->head) and return
 * the contiguous readable byte count before buffer wrap-around.
 */
size_t rb_peek_contiguous(const RingBuffer *rb, const char **ptr);

/* Advance head modulo capacity and decrement count in O(1). */
void rb_consume(RingBuffer *rb, size_t len);

/*
 * Scan for '\n' in the ring buffer:
 *  - Returns  0 if no '\n' is present yet (leaves bytes untouched).
 *  - Returns -1 if line length (excluding '\r\n') >= dst_size (line too long).
 *  - Returns  1 on complete line: copies payload into dst, strips trailing '\n'
 *    and optional preceding '\r', null-terminates dst, and consumes the line.
 */
int rb_extract_line(RingBuffer *rb, char *dst, size_t dst_size);

/*
 * Return 1 if an unterminated partial line in `rb` already exceeds `max_line_len`
 * characters (accounting for an optional trailing '\r' before '\n'), else 0.
 */
int rb_has_oversized_partial(const RingBuffer *rb, size_t max_line_len);

#endif /* RING_BUFFER_H */
