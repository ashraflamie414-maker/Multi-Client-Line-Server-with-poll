#include "protocol.h"
#include "server.h"

#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static void send_reply(Client *c, const char *msg, size_t len) {
    if (client_queue_output(c, msg, len) != 0) {
        c->drop = 1;
    }
}

static size_t count_active_clients(const Server *srv) {
    size_t active = 0;
    for (size_t i = 1; i < srv->nfds; i++) {
        if (srv->clients[i] && !srv->clients[i]->drop) {
            active++;
        }
    }
    return active;
}

void protocol_handle_line(Server *srv, Client *c, const char *line) {
    if (!srv || !c || !line) {
        return;
    }

    if (strcmp(line, "PING") == 0) {
        send_reply(c, "PONG\n", 5);
        return;
    }

    if (strcmp(line, "ECHO") == 0 || strncmp(line, "ECHO ", 5) == 0) {
        const char *payload = (line[4] == ' ') ? (line + 5) : "";
        size_t plen = strlen(payload);
        if (plen > MAX_LINE_LEN) {
            plen = MAX_LINE_LEN;
        }
        char out[MAX_LINE_LEN + 2];
        if (plen > 0) {
            memcpy(out, payload, plen);
        }
        out[plen] = '\n';
        send_reply(c, out, plen + 1);
        return;
    }

    if (strcmp(line, "BROADCAST") == 0 || strncmp(line, "BROADCAST ", 10) == 0) {
        const char *payload = (line[9] == ' ') ? (line + 10) : "";
        size_t plen = strlen(payload);
        if (plen > MAX_LINE_LEN) {
            plen = MAX_LINE_LEN;
        }

        char msg[MAX_LINE_LEN + 64];
        int prefix_len = snprintf(msg, 64, "[client #%" PRIu64 "]: ", c->id);
        if (prefix_len < 0 || prefix_len >= 64) {
            return;
        }
        if (plen > 0) {
            memcpy(msg + (size_t)prefix_len, payload, plen);
        }
        size_t msg_len = (size_t)prefix_len + plen;
        msg[msg_len++] = '\n';

        size_t delivered = 0;
        for (size_t i = 1; i < srv->nfds; i++) {
            Client *other = srv->clients[i];
            if (other && other != c && !other->closing && !other->drop) {
                if (client_queue_output(other, msg, msg_len) == 0) {
                    delivered++;
                } else {
                    /* Stalled reader exceeded output buffer cap; disconnect it */
                    other->drop = 1;
                }
            }
        }

        char ack[64];
        int ack_len = snprintf(ack, sizeof(ack), "OK broadcast %zu\n", delivered);
        if (ack_len > 0 && (size_t)ack_len < sizeof(ack)) {
            send_reply(c, ack, (size_t)ack_len);
        }
        return;
    }

    if (strcmp(line, "STATS") == 0) {
        char buf[256];
        size_t active = count_active_clients(srv);
        int len = snprintf(
            buf,
            sizeof(buf),
            "STATS active=%zu total_connections=%" PRIu64 " total_lines=%" PRIu64
            " rate_limited=%" PRIu64 " idle_timeouts=%" PRIu64
            " bytes_in=%" PRIu64 " bytes_out=%" PRIu64 "\n",
            active,
            srv->stats.total_connections,
            srv->stats.total_lines,
            srv->stats.rate_limited,
            srv->stats.idle_timeouts,
            srv->stats.bytes_in,
            srv->stats.bytes_out
        );
        if (len > 0 && (size_t)len < sizeof(buf)) {
            send_reply(c, buf, (size_t)len);
        }
        return;
    }

    if (strcmp(line, "QUIT") == 0) {
        send_reply(c, "BYE\n", 4);
        c->closing = 1;
        return;
    }

    send_reply(c, "ERR unknown_command\n", 20);
}
