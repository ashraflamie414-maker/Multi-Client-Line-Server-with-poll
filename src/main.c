#include "server.h"

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static volatile sig_atomic_t g_running = 1;

static void handle_shutdown_signal(int sig) {
    (void)sig;
    g_running = 0;
}

static void print_usage(const char *prog) {
    fprintf(
        stderr,
        "Usage: %s [port] [--idle-timeout SEC] [--rate-burst N] [--rate-refill N]\n"
        "  port               TCP port in range 1..65535 (default: %d)\n"
        "  --idle-timeout SEC Idle disconnect timeout in seconds (default: %d)\n"
        "  --rate-burst N     Token bucket burst capacity (default: %.1f)\n"
        "  --rate-refill N    Token bucket refill rate/sec (default: %.1f)\n",
        prog,
        DEFAULT_SERVER_PORT,
        CLIENT_IDLE_TIMEOUT_SEC,
        RL_BURST_CAPACITY,
        RL_REFILL_RATE
    );
}

static int parse_port(const char *arg, uint16_t *out_port) {
    if (!arg || *arg == '\0') {
        return -1;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(arg, &end, 10);
    if (errno != 0 || *end != '\0' || val < 1 || val > 65535) {
        return -1;
    }
    *out_port = (uint16_t)val;
    return 0;
}

static int parse_positive_double(const char *arg, double *out_val) {
    if (!arg || *arg == '\0') {
        return -1;
    }
    errno = 0;
    char *end = NULL;
    double val = strtod(arg, &end);
    if (errno != 0 || *end != '\0' || val <= 0.0) {
        return -1;
    }
    *out_val = val;
    return 0;
}

static int install_signal_handlers(void) {
    /* Ignore SIGPIPE so writes to abruptly closed sockets never kill the server */
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
        perror("signal(SIGPIPE)");
        return -1;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; /* Do not set SA_RESTART so poll() wakes immediately on EINTR */

    if (sigaction(SIGINT, &sa, NULL) < 0) {
        perror("sigaction(SIGINT)");
        return -1;
    }
    if (sigaction(SIGTERM, &sa, NULL) < 0) {
        perror("sigaction(SIGTERM)");
        return -1;
    }
    return 0;
}

int main(int argc, char **argv) {
    /* Line-buffer stdout so logs appear immediately under pipes and test harnesses */
    setvbuf(stdout, NULL, _IOLBF, 0);

    ServerConfig cfg;
    cfg.port = DEFAULT_SERVER_PORT;
    cfg.idle_timeout_sec = (double)CLIENT_IDLE_TIMEOUT_SEC;
    cfg.rate_burst = RL_BURST_CAPACITY;
    cfg.rate_refill = RL_REFILL_RATE;

    int port_set = 0;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(argv[0]);
            return 0;
        } else if (strcmp(argv[i], "--idle-timeout") == 0) {
            if (i + 1 >= argc ||
                parse_positive_double(argv[++i], &cfg.idle_timeout_sec) != 0) {
                fprintf(stderr, "Error: invalid --idle-timeout value.\n");
                print_usage(argv[0]);
                return EXIT_FAILURE;
            }
        } else if (strcmp(argv[i], "--rate-burst") == 0) {
            if (i + 1 >= argc ||
                parse_positive_double(argv[++i], &cfg.rate_burst) != 0) {
                fprintf(stderr, "Error: invalid --rate-burst value.\n");
                print_usage(argv[0]);
                return EXIT_FAILURE;
            }
        } else if (strcmp(argv[i], "--rate-refill") == 0) {
            if (i + 1 >= argc ||
                parse_positive_double(argv[++i], &cfg.rate_refill) != 0) {
                fprintf(stderr, "Error: invalid --rate-refill value.\n");
                print_usage(argv[0]);
                return EXIT_FAILURE;
            }
        } else if (!port_set && argv[i][0] != '-') {
            if (parse_port(argv[i], &cfg.port) != 0) {
                fprintf(stderr, "Error: invalid port '%s' (must be 1..65535).\n", argv[i]);
                print_usage(argv[0]);
                return EXIT_FAILURE;
            }
            port_set = 1;
        } else {
            fprintf(stderr, "Error: unrecognized argument '%s'.\n", argv[i]);
            print_usage(argv[0]);
            return EXIT_FAILURE;
        }
    }

    if (install_signal_handlers() != 0) {
        return EXIT_FAILURE;
    }

    Server srv;
    if (server_init(&srv, &cfg) != 0) {
        fprintf(stderr, "Failed to initialize server on port %u.\n", cfg.port);
        return EXIT_FAILURE;
    }

    printf(
        "Server listening on port %u (idle_timeout=%.0fs, burst=%.1f, refill=%.1f/s)\n",
        srv.port,
        srv.idle_timeout_sec,
        srv.rate_burst,
        srv.rate_refill
    );

    int rc = server_run(&srv, &g_running);
    server_shutdown(&srv);

    printf("Server shut down cleanly.\n");
    return (rc == 0) ? EXIT_SUCCESS : EXIT_FAILURE;
}
