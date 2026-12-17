#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>

#include "client.h"

/*
 * Module 5: Line Protocol Parser & Server Telemetry
 */
typedef struct {
    uint64_t total_connections;
    uint64_t total_lines;
    uint64_t rate_limited;
    uint64_t idle_timeouts;
    uint64_t bytes_in;
    uint64_t bytes_out;
} ServerStats;

struct Server;

/* Parse and execute a single null-terminated command line (without '\r' or '\n'). */
void protocol_handle_line(struct Server *srv, Client *c, const char *line);

#endif /* PROTOCOL_H */
