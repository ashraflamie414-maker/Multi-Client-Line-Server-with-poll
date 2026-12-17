#include "client.h"

#include <stdlib.h>
#include <unistd.h>

Client *client_create(int fd, uint64_t id, double burst_capacity, double refill_rate) {
    Client *c = (Client *)calloc(1, sizeof(Client));
    if (!c) {
        return NULL;
    }

    c->fd = fd;
    c->id = id;

    if (rb_init(&c->in_buf, CLIENT_IN_BUF_SIZE) != 0) {
        free(c);
        return NULL;
    }
    if (rb_init(&c->out_buf, CLIENT_OUT_BUF_SIZE) != 0) {
        rb_free(&c->in_buf);
        free(c);
        return NULL;
    }

    rl_init(&c->limiter, burst_capacity, refill_rate);
    c->last_active_sec = monotonic_now_sec();
    c->closing = 0;
    c->drop = 0;
    return c;
}

void client_destroy(Client *c) {
    if (!c) {
        return;
    }
    if (c->fd >= 0) {
        close(c->fd);
        c->fd = -1;
    }
    rb_free(&c->in_buf);
    rb_free(&c->out_buf);
    free(c);
}

int client_queue_output(Client *c, const char *data, size_t len) {
    if (!c || !data) {
        return -1;
    }
    if (len == 0) {
        return 0;
    }
    /* Atomic message check: never write a half-corrupted line on backpressure */
    if (rb_space(&c->out_buf) < len) {
        return -1;
    }
    rb_write(&c->out_buf, data, len);
    return 0;
}

int client_is_idle(const Client *c, double now_sec, double timeout_sec) {
    if (!c || timeout_sec <= 0.0) {
        return 0;
    }
    return (now_sec - c->last_active_sec) >= timeout_sec;
}
