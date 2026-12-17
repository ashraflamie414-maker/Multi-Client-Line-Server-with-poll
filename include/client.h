#ifndef CLIENT_H
#define CLIENT_H

#include <stddef.h>
#include <stdint.h>

#include "rate_limiter.h"
#include "ring_buffer.h"

/*
 * Module 4: Client State & Lifecycle
 */
#define CLIENT_IN_BUF_SIZE      8192
#define CLIENT_OUT_BUF_SIZE     16384
#define MAX_LINE_LEN            4096
#define CLIENT_IDLE_TIMEOUT_SEC 60

typedef struct {
    int fd;
    uint64_t id;
    RingBuffer in_buf;
    RingBuffer out_buf;
    RateLimiter limiter;
    double last_active_sec;
    int closing; /* 1 = stop reading, flush out_buf via POLLOUT, then close */
    int drop;    /* 1 = close immediately (EOF, I/O error, or backpressure overflow) */
} Client;

/* Allocate and initialize a new Client struct and its I/O ring buffers. */
Client *client_create(int fd, uint64_t id, double burst_capacity, double refill_rate);

/* Close client fd (if open), free ring buffers, and free Client struct. */
void client_destroy(Client *c);

/*
 * Queue `len` bytes atomically into `c->out_buf`.
 * Returns 0 on success, or -1 if `rb_space(&c->out_buf) < len` (backpressure limit).
 */
int client_queue_output(Client *c, const char *data, size_t len);

/* Return 1 if client has been inactive for at least `timeout_sec` seconds, else 0. */
int client_is_idle(const Client *c, double now_sec, double timeout_sec);

#endif /* CLIENT_H */
