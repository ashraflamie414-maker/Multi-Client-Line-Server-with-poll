#ifndef SERVER_H
#define SERVER_H

#include <poll.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>

#include "client.h"
#include "protocol.h"

/*
 * Module 7: Single-Threaded poll() Event Loop & Dynamic Client Table
 */
#define DEFAULT_SERVER_PORT   8080
#define INITIAL_POLL_CAPACITY 64
#define POLL_TICK_MS          1000

typedef struct {
    uint16_t port;
    double idle_timeout_sec;
    double rate_burst;
    double rate_refill;
} ServerConfig;

typedef struct Server {
    int listen_fd;
    uint16_t port;
    struct pollfd *pfds;
    Client **clients;
    size_t nfds;
    size_t capacity;
    uint64_t next_client_id;
    double idle_timeout_sec;
    double rate_burst;
    double rate_refill;
    double last_sweep_sec;
    ServerStats stats;
} Server;

/* Initialize listening socket and dynamic pollfd/client arrays. Returns 0 on success. */
int server_init(Server *srv, const ServerConfig *cfg);

/* Run the main poll() loop until `*running` becomes 0. Returns 0 on clean exit. */
int server_run(Server *srv, const volatile sig_atomic_t *running);

/* Close all active client sockets, close listen_fd, and free all heap allocations. */
void server_shutdown(Server *srv);

#endif /* SERVER_H */
