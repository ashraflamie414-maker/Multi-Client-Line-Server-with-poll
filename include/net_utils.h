#ifndef NET_UTILS_H
#define NET_UTILS_H

#include <stdint.h>

/*
 * Module 6: Non-Blocking Socket Setup & Helpers
 */

/* Put file descriptor `fd` into non-blocking mode (O_NONBLOCK) via fcntl(). */
int set_nonblocking(int fd);

/* Create, configure (SO_REUSEADDR, O_NONBLOCK), bind, and listen on TCP `port`. */
int create_listen_socket(uint16_t port, int backlog);

#endif /* NET_UTILS_H */
