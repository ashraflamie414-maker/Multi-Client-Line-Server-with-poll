#include "ring_buffer.h"

#include <stdlib.h>
#include <string.h>

int rb_init(RingBuffer *rb, size_t capacity) {
    if (!rb || capacity == 0) {
        return -1;
    }
    rb->data = (char *)malloc(capacity);
    if (!rb->data) {
        rb->capacity = 0;
        rb->head = 0;
        rb->tail = 0;
        rb->count = 0;
        return -1;
    }
    rb->capacity = capacity;
    rb->head = 0;
    rb->tail = 0;
    rb->count = 0;
    return 0;
}

void rb_free(RingBuffer *rb) {
    if (!rb) {
        return;
    }
    free(rb->data);
    rb->data = NULL;
    rb->capacity = 0;
    rb->head = 0;
    rb->tail = 0;
    rb->count = 0;
}

size_t rb_size(const RingBuffer *rb) {
    return rb ? rb->count : 0;
}

size_t rb_space(const RingBuffer *rb) {
    return rb ? (rb->capacity - rb->count) : 0;
}

size_t rb_write(RingBuffer *rb, const char *src, size_t len) {
    if (!rb || !src || len == 0) {
        return 0;
    }
    size_t space = rb_space(rb);
    size_t to_write = (len < space) ? len : space;
    if (to_write == 0) {
        return 0;
    }

    size_t first_chunk = rb->capacity - rb->tail;
    if (first_chunk > to_write) {
        first_chunk = to_write;
    }
    memcpy(rb->data + rb->tail, src, first_chunk);

    size_t second_chunk = to_write - first_chunk;
    if (second_chunk > 0) {
        memcpy(rb->data, src + first_chunk, second_chunk);
    }

    rb->tail = (rb->tail + to_write) % rb->capacity;
    rb->count += to_write;
    return to_write;
}

size_t rb_peek_contiguous(const RingBuffer *rb, const char **ptr) {
    if (!rb || !ptr) {
        return 0;
    }
    *ptr = rb->data + rb->head;
    if (rb->count == 0) {
        return 0;
    }
    size_t to_end = rb->capacity - rb->head;
    return (rb->count < to_end) ? rb->count : to_end;
}

void rb_consume(RingBuffer *rb, size_t len) {
    if (!rb || len == 0) {
        return;
    }
    if (len > rb->count) {
        len = rb->count;
    }
    rb->head = (rb->head + len) % rb->capacity;
    rb->count -= len;
}

int rb_extract_line(RingBuffer *rb, char *dst, size_t dst_size) {
    if (!rb || !dst || dst_size == 0) {
        return -1;
    }

    for (size_t i = 0; i < rb->count; i++) {
        size_t idx = (rb->head + i) % rb->capacity;
        if (rb->data[idx] == '\n') {
            size_t consume_len = i + 1;
            size_t line_len = i;

            /* Strip optional preceding '\r' for CRLF framing */
            if (line_len > 0) {
                size_t prev_idx = (rb->head + line_len - 1) % rb->capacity;
                if (rb->data[prev_idx] == '\r') {
                    line_len--;
                }
            }

            if (line_len >= dst_size) {
                rb_consume(rb, consume_len);
                return -1;
            }

            if (line_len > 0) {
                size_t first_chunk = rb->capacity - rb->head;
                if (first_chunk > line_len) {
                    first_chunk = line_len;
                }
                memcpy(dst, rb->data + rb->head, first_chunk);

                size_t second_chunk = line_len - first_chunk;
                if (second_chunk > 0) {
                    memcpy(dst + first_chunk, rb->data, second_chunk);
                }
            }

            dst[line_len] = '\0';
            rb_consume(rb, consume_len);
            return 1;
        }
    }

    return 0;
}

int rb_has_oversized_partial(const RingBuffer *rb, size_t max_line_len) {
    if (!rb) {
        return 0;
    }
    if (rb->count > max_line_len + 1) {
        return 1;
    }
    if (rb->count == max_line_len + 1) {
        size_t last_idx = (rb->head + rb->count - 1) % rb->capacity;
        return rb->data[last_idx] != '\r';
    }
    return 0;
}
