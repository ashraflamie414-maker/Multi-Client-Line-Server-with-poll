#include "server.h"
#include "net_utils.h"

#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

static int server_ensure_capacity(Server *srv) {
    if (srv->nfds < srv->capacity) {
        return 0;
    }

    size_t new_cap = srv->capacity * 2;
    struct pollfd *new_pfds =
        (struct pollfd *)realloc(srv->pfds, new_cap * sizeof(struct pollfd));
    if (!new_pfds) {
        return -1;
    }
    srv->pfds = new_pfds;

    Client **new_clients =
        (Client **)realloc(srv->clients, new_cap * sizeof(Client *));
    if (!new_clients) {
        return -1;
    }
    srv->clients = new_clients;
    srv->capacity = new_cap;
    return 0;
}

static int server_add_client(Server *srv, int client_fd) {
    if (server_ensure_capacity(srv) != 0) {
        return -1;
    }

    uint64_t id = ++srv->next_client_id;
    Client *c = client_create(client_fd, id, srv->rate_burst, srv->rate_refill);
    if (!c) {
        return -1;
    }

    size_t idx = srv->nfds;
    srv->pfds[idx].fd = client_fd;
    srv->pfds[idx].events = POLLIN;
    srv->pfds[idx].revents = 0;
    srv->clients[idx] = c;
    srv->nfds++;
    srv->stats.total_connections++;
    return 0;
}

/*
 * Drain any unread bytes queued in the kernel receive buffer before closing
 * a connection after graceful response flush (e.g., ERR line_too_long or QUIT).
 * Prevents Linux tcp_close() from emitting a TCP RST that could discard the
 * flushed response before the client reads it.
 */
static void drain_before_graceful_close(int fd) {
    char discard[4096];
    for (int attempt = 0; attempt < 8; attempt++) {
        ssize_t n = recv(fd, discard, sizeof(discard), 0);
        if (n <= 0) {
            break;
        }
    }
}

/*
 * O(1) swap-with-last removal keeps pfds[] and clients[] compact
 * without O(N) array shifts when a client disconnects.
 */
static void server_remove_client(Server *srv, size_t idx) {
    if (idx == 0 || idx >= srv->nfds) {
        return;
    }

    Client *c = srv->clients[idx];
    if (c && c->closing && !c->drop && c->fd >= 0) {
        drain_before_graceful_close(c->fd);
    }
    client_destroy(c);

    size_t last = srv->nfds - 1;
    if (idx != last) {
        srv->pfds[idx] = srv->pfds[last];
        srv->clients[idx] = srv->clients[last];
    }

    srv->pfds[last].fd = -1;
    srv->pfds[last].events = 0;
    srv->pfds[last].revents = 0;
    srv->clients[last] = NULL;
    srv->nfds--;
}

static void server_accept_clients(Server *srv) {
    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);
        int client_fd =
            accept(srv->listen_fd, (struct sockaddr *)&client_addr, &addr_len);
        if (client_fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            perror("accept");
            break;
        }

        if (set_nonblocking(client_fd) < 0) {
            close(client_fd);
            continue;
        }

        if (server_add_client(srv, client_fd) < 0) {
            close(client_fd);
            continue;
        }
    }
}

static void server_handle_read(Server *srv, Client *c) {
    char read_buf[4096];
    char line_buf[MAX_LINE_LEN + 1];

    while (!c->closing && !c->drop) {
        size_t space = rb_space(&c->in_buf);
        if (space == 0) {
            break;
        }

        size_t to_read = (space < sizeof(read_buf)) ? space : sizeof(read_buf);
        ssize_t n = recv(c->fd, read_buf, to_read, 0);
        if (n > 0) {
            rb_write(&c->in_buf, read_buf, (size_t)n);
            srv->stats.bytes_in += (uint64_t)n;
            c->last_active_sec = monotonic_now_sec();

            while (!c->closing && !c->drop) {
                int rc = rb_extract_line(&c->in_buf, line_buf, sizeof(line_buf));
                if (rc == 1) {
                    srv->stats.total_lines++;
                    if (rl_allow(&c->limiter)) {
                        protocol_handle_line(srv, c, line_buf);
                    } else {
                        srv->stats.rate_limited++;
                        if (client_queue_output(
                                c, "ERR rate_limit_exceeded\n", 24) != 0) {
                            c->drop = 1;
                        }
                    }
                } else if (rc == -1) {
                    if (client_queue_output(c, "ERR line_too_long\n", 18) != 0) {
                        c->drop = 1;
                    }
                    c->closing = 1;
                } else {
                    /* No '\n' yet: verify partial line has not exceeded 4096 bytes */
                    if (rb_space(&c->in_buf) == 0 ||
                        rb_has_oversized_partial(&c->in_buf, MAX_LINE_LEN)) {
                        if (client_queue_output(
                                c, "ERR line_too_long\n", 18) != 0) {
                            c->drop = 1;
                        }
                        c->closing = 1;
                    }
                    break;
                }
            }
        } else if (n == 0) {
            /* Peer closed connection cleanly (EOF) */
            c->drop = 1;
            break;
        } else {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            c->drop = 1;
            break;
        }
    }
}

static void server_handle_write(Server *srv, Client *c) {
    while (rb_size(&c->out_buf) > 0) {
        const char *ptr = NULL;
        size_t contiguous_len = rb_peek_contiguous(&c->out_buf, &ptr);
        if (contiguous_len == 0 || !ptr) {
            break;
        }

        ssize_t n = send(c->fd, ptr, contiguous_len, MSG_NOSIGNAL);
        if (n > 0) {
            rb_consume(&c->out_buf, (size_t)n);
            srv->stats.bytes_out += (uint64_t)n;
            c->last_active_sec = monotonic_now_sec();
        } else if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                /* Kernel send buffer full; remaining bytes stay in out_buf */
                break;
            }
            c->drop = 1;
            break;
        } else {
            break;
        }
    }
}

static void server_sweep_idle(Server *srv, double now_sec) {
    size_t i = 1;
    while (i < srv->nfds) {
        Client *c = srv->clients[i];
        if (client_is_idle(c, now_sec, srv->idle_timeout_sec)) {
            srv->stats.idle_timeouts++;
            server_remove_client(srv, i);
            continue;
        }
        i++;
    }
}

int server_init(Server *srv, const ServerConfig *cfg) {
    if (!srv || !cfg) {
        return -1;
    }

    memset(srv, 0, sizeof(*srv));
    srv->listen_fd = -1;
    srv->port = cfg->port;
    srv->idle_timeout_sec = cfg->idle_timeout_sec;
    srv->rate_burst = cfg->rate_burst;
    srv->rate_refill = cfg->rate_refill;

    srv->listen_fd = create_listen_socket(cfg->port, SOMAXCONN);
    if (srv->listen_fd < 0) {
        return -1;
    }

    srv->capacity = INITIAL_POLL_CAPACITY;
    srv->pfds =
        (struct pollfd *)calloc(srv->capacity, sizeof(struct pollfd));
    srv->clients = (Client **)calloc(srv->capacity, sizeof(Client *));
    if (!srv->pfds || !srv->clients) {
        server_shutdown(srv);
        return -1;
    }

    srv->pfds[0].fd = srv->listen_fd;
    srv->pfds[0].events = POLLIN;
    srv->pfds[0].revents = 0;
    srv->clients[0] = NULL;
    srv->nfds = 1;
    srv->last_sweep_sec = monotonic_now_sec();
    return 0;
}

int server_run(Server *srv, const volatile sig_atomic_t *running) {
    if (!srv || !running) {
        return -1;
    }

    while (*running) {
        /*
         * Prepare pollfd interest masks dynamically before every poll() call:
         *  - Remove clients marked for drop or finished draining on closing.
         *  - Enable POLLIN only if !closing and input ring buffer has space.
         *  - Enable POLLOUT ONLY if output ring buffer has pending bytes (prevents 100% CPU spin).
         */
        srv->pfds[0].events = POLLIN;
        srv->pfds[0].revents = 0;

        size_t i = 1;
        while (i < srv->nfds) {
            Client *c = srv->clients[i];
            if (c->drop || (c->closing && rb_size(&c->out_buf) == 0)) {
                server_remove_client(srv, i);
                continue;
            }

            short events = 0;
            if (!c->closing && rb_space(&c->in_buf) > 0) {
                events |= POLLIN;
            }
            if (rb_size(&c->out_buf) > 0) {
                events |= POLLOUT;
            }

            srv->pfds[i].events = events;
            srv->pfds[i].revents = 0;
            i++;
        }

        int ready = poll(srv->pfds, (nfds_t)srv->nfds, POLL_TICK_MS);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("poll");
            return -1;
        }

        /* Process ready client events first across existing nfds */
        if (ready > 0) {
            i = 1;
            while (i < srv->nfds) {
                short rev = srv->pfds[i].revents;
                Client *c = srv->clients[i];

                if (c->drop || (rev & (POLLERR | POLLNVAL))) {
                    server_remove_client(srv, i);
                    continue;
                }

                if ((rev & POLLIN) && !c->closing) {
                    server_handle_read(srv, c);
                }

                if (!c->drop && (rev & POLLOUT) && rb_size(&c->out_buf) > 0) {
                    server_handle_write(srv, c);
                }

                if (c->drop || (rev & POLLHUP) ||
                    (c->closing && rb_size(&c->out_buf) == 0)) {
                    server_remove_client(srv, i);
                    continue;
                }

                i++;
            }

            /* Accept any new incoming TCP connections in non-blocking drain loop */
            if (srv->pfds[0].revents & POLLIN) {
                server_accept_clients(srv);
            }
        }

        /* Once per second (monotonic clock), sweep idle connections */
        double now = monotonic_now_sec();
        if (now - srv->last_sweep_sec >= 1.0) {
            srv->last_sweep_sec = now;
            server_sweep_idle(srv, now);
        }
    }

    return 0;
}

void server_shutdown(Server *srv) {
    if (!srv) {
        return;
    }

    if (srv->clients) {
        for (size_t i = 1; i < srv->nfds; i++) {
            client_destroy(srv->clients[i]);
            srv->clients[i] = NULL;
        }
        free(srv->clients);
        srv->clients = NULL;
    }

    if (srv->pfds) {
        free(srv->pfds);
        srv->pfds = NULL;
    }

    if (srv->listen_fd >= 0) {
        close(srv->listen_fd);
        srv->listen_fd = -1;
    }

    srv->nfds = 0;
    srv->capacity = 0;
}
