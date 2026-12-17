# Multi-Client TCP Line Server with POSIX `poll()` (C11)

A single-threaded, strictly non-blocking TCP line server written in **POSIX C11** using `poll()`. Designed for the University System Programming course, the engine handles 500+ concurrent clients in a single event loop with **$O(1)$ Circular Ring Buffers**, **dynamic `POLLOUT` interest toggling**, **per-client Token Bucket rate limiting (`CLOCK_MONOTONIC`)**, **idle connection sweeping**, and **zero memory leaks** verified under Valgrind.

---

## 1. Repository Structure & 9-Module Map

```text
poll-line-server/
├── Makefile                    # Strict C11 build (-Wall -Wextra -Werror) + clean/test/benchmark
├── system_spec.md              # Authoritative system specification & rubric reference
├── README.md                   # Architecture, build/demo guide, and measured IEEE benchmarks
├── include/
│   ├── ring_buffer.h           # Module 2: O(1) Circular Ring Buffer API
│   ├── rate_limiter.h          # Module 3: Token Bucket Rate Limiter API (CLOCK_MONOTONIC)
│   ├── client.h                # Module 4: Per-client state, I/O buffers & backpressure
│   ├── protocol.h              # Module 5: Line command parser & ServerStats telemetry
│   ├── net_utils.h             # Module 6: Non-blocking socket setup & listen helpers
│   └── server.h                # Module 7: Dynamic pollfd table & event loop API
├── src/
│   ├── main.c                  # Module 1: CLI parser, SIGPIPE/SIGINT/SIGTERM, lifecycle
│   ├── ring_buffer.c           # Module 2: Wrap-around memcpy & zero-copy contiguous peek
│   ├── rate_limiter.c          # Module 3: Monotonic token refill & burst enforcement
│   ├── client.c                # Module 4: Client allocation, atomic output queue, idle check
│   ├── protocol.c              # Module 5: PING, ECHO, BROADCAST, STATS, QUIT handlers
│   ├── net_utils.c             # Module 6: socket/SO_REUSEADDR/bind/listen/O_NONBLOCK
│   └── server.c                # Module 7: poll() event loop, partial I/O, swap-with-last removal
└── tests/
    ├── test_server.py          # Module 8: 8-test functional, partial I/O, flood & 500-client suite
    └── benchmark.py            # Module 9: Asyncio throughput & p50/p95/p99 latency benchmark
```

---

## 2. Core Systems Programming Architecture

### 2.1 Single-Threaded `poll()` Loop & Dynamic `POLLOUT` Toggling
- All sockets (listening `fd` at `pfds[0]` and active clients at `pfds[1..nfds-1]`) are placed in non-blocking mode (`O_NONBLOCK`) via `fcntl()`.
- **Dynamic `POLLOUT` interest mask:** Because a TCP socket's kernel send buffer almost always has free space, leaving `POLLOUT` permanently enabled causes `poll()` to return immediately on every iteration and spin at 100% CPU. This server enables `POLLOUT` **only** when `rb_size(&c->out_buf) > 0` and clears `POLLOUT` the moment the client's output ring buffer drains to `0`.
- **$O(1)$ Swap-with-Last Compaction:** Parallel heap arrays `struct pollfd *pfds` and `Client **clients` start at capacity `64` and double via `realloc()` (supporting `1024+` clients without `select()`'s `FD_SETSIZE` limit). When client `i` disconnects, `pfds[nfds - 1]` and `clients[nfds - 1]` are swapped into slot `i` in $O(1)$ time without shifting array elements.

### 2.2 Bonus Algorithm #1 — $O(1)$ Circular Ring Buffer (`ring_buffer.c`)
- Each client owns an `8 KB` input ring buffer and a `16 KB` output ring buffer.
- Incoming TCP chunks are appended in at most two `memcpy()` operations across the wrap boundary, eliminating $O(N)$ `memmove()` shifts on partial reads and partial writes.
- Outgoing responses flush directly from ring buffer memory into `send(fd, ptr, len, MSG_NOSIGNAL)` via `rb_peek_contiguous()` and `rb_consume()` with zero intermediate buffer copies.

### 2.3 Bonus Algorithm #2 — Per-Client Token Bucket Rate Limiter & Idle Timeout (`rate_limiter.c`)
- Uses `clock_gettime(CLOCK_MONOTONIC, &ts)` so token replenishment (`5.0` tokens/sec, burst capacity `10.0` lines) is immune to wall-clock changes or NTP jumps.
- When a client floods commands faster than its bucket allows, excess lines receive `ERR rate_limit_exceeded\n` without blocking or penalizing any other connected client.
- Once per second on the monotonic clock, the event loop sweeps active clients and disconnects connections inactive for `>= 60` seconds (incrementing `stats.idle_timeouts`).

### 2.4 Partial I/O, Backpressure & Signal Safety
- **Partial Reads & Framing:** Arbitrary TCP byte boundaries (1 byte at a time or multi-line pipelined bursts) accumulate in `in_buf` until `\n` (or `\r\n`) arrives. Lines exceeding `4096` bytes trigger `ERR line_too_long\n`, graceful output flush (`closing = 1`), kernel receive-queue drain (preventing premature TCP `RST`), and clean disconnect.
- **Bounded Backpressure:** `client_queue_output()` verifies `rb_space(&c->out_buf) >= len` atomically so slow or stalled readers cannot cause half-written frames or unbounded heap growth.
- **Signal Safety:** `SIGPIPE` is ignored (`SIG_IGN`) alongside `MSG_NOSIGNAL` on `send()`. `SIGINT` and `SIGTERM` use `sigaction` to clear a `volatile sig_atomic_t g_running` flag (no unsafe functions inside the signal handler), exiting the `poll()` loop cleanly and freeing every heap block.

---

## 3. Line Protocol Commands

All commands end with `\n` (or `\r\n`). All server responses end with `\n`.

| Command | Server Response | Description |
| :--- | :--- | :--- |
| `PING` | `PONG\n` | Liveness and round-trip latency probe. |
| `ECHO <text>` | `<text>\n` | Echoes exact payload after `ECHO ` (empty payload returns `\n`). |
| `BROADCAST <text>` | Others: `[client #<id>]: <text>\n`<br>Sender: `OK broadcast <count>\n` | Queues message to all other connected, non-closing clients. |
| `STATS` | `STATS active=<N> total_connections=<C> total_lines=<L> rate_limited=<R> idle_timeouts=<T> bytes_in=<BI> bytes_out=<BO>\n` | Returns real-time server counters. |
| `QUIT` | `BYE\n` | Flushes `BYE\n`, drains output buffer, and closes connection cleanly. |
| *(Flood > burst)* | `ERR rate_limit_exceeded\n` | Throttles flooding client while keeping connection alive. |
| *(Line > 4096 B)* | `ERR line_too_long\n` | Flushes error and closes connection cleanly. |
| *(Invalid verb)* | `ERR unknown_command\n` | Rejects unrecognized command while keeping connection alive. |

---

## 4. Build, Run, Test & Verification (Ubuntu WSL2 / Linux)

### 4.1 Strict C11 Build
```bash
make clean && make
```
Compiles with:
```makefile
CC = gcc
CFLAGS = -Wall -Wextra -Werror -std=c11 -D_POSIX_C_SOURCE=200809L -g -Iinclude
```

### 4.2 Run the Server & Interactive `nc` Demo
```bash
# Terminal 1: Start server (default port 8080)
./server 8080

# Terminal 2: Connect interactively with netcat
nc 127.0.0.1 8080
PING
ECHO system programming with poll()
STATS
BROADCAST hello everyone
QUIT
```

Optional tuning flags for testing and benchmarking:
```bash
./server [port] [--idle-timeout SEC] [--rate-burst N] [--rate-refill N]
```

### 4.3 Run Automated 8-Test Verification Suite
```bash
python3 tests/test_server.py
```
Covers:
1. Basic commands (`PING`, `ECHO`, CRLF framing, `UNKNOWN`, `STATS`, `QUIT` + EOF)
2. Byte-by-byte partial read (`1` byte every `10 ms`, verifying response waits for `\n`)
3. Pipelined multi-line `sendall()` ordering
4. Non-blocking concurrency & `BROADCAST` while a peer holds an incomplete half-line
5. Per-client Token Bucket burst, throttling, peer isolation, `STATS` telemetry, and `1 s` refill
6. Oversized line (`5,000` bytes without `\n`) protection (`ERR line_too_long` + clean close)
7. Abrupt `TCP RST` mid-stream & write-after-close (`SIGPIPE` / `MSG_NOSIGNAL`) resilience
8. `500` simultaneous concurrent TCP clients stress test

### 4.4 Run Valgrind Memory Leak & Error Verification
```bash
python3 tests/test_server.py --valgrind
```
Or manually across two terminals:
```bash
valgrind --leak-check=full --show-leak-kinds=all --error-exitcode=1 ./server 9090
python3 tests/test_server.py --external --port 9090
# Send SIGINT (Ctrl+C) to Valgrind server -> verifies 0 bytes lost, 0 errors
```

---

## 5. Measured Concurrency Benchmark Results

Generated inside Ubuntu WSL2 (GCC 15.2.0, Linux loopback `127.0.0.1`, `TCP_NODELAY=1`, `20,000` synchronous request-response `ECHO` lines per concurrency tier) via:

```bash
python3 tests/benchmark.py
```

| Concurrent Clients | Total Lines | Throughput (lines/sec) | p50 Latency (ms) | p95 Latency (ms) | p99 Latency (ms) |
| :---: | :---: | :---: | :---: | :---: | :---: |
| 10 | 20,000 | 7,025.4 | 1.135 | 2.278 | 4.150 |
| 50 | 20,000 | 10,302.7 | 4.574 | 6.503 | 8.420 |
| 100 | 20,000 | 9,947.6 | 9.414 | 14.048 | 18.503 |
| 250 | 20,000 | 11,293.9 | 21.291 | 26.470 | 32.230 |
| 500 | 20,000 | 10,289.5 | 48.576 | 57.730 | 59.059 |

### Key Observations for IEEE Paper Evaluation
- **Sustained Single-Thread Saturation:** Once concurrency reaches $\ge 50$ active clients, the single-threaded `poll()` loop sustains **~10,000–11,294 synchronous round-trip command lines/sec** (over **20,000–22,500 non-blocking `recv()`/`send()` syscalls/sec**) with zero dropped connections or errors up to `500` simultaneous clients.
- **Little's Law Consistency ($N = X \cdot R$):** Median round-trip latency scales linearly with concurrency at saturation (e.g., at $N = 500$ clients and $X = 10,289.5\text{ lines/s}$, theoretical mean response time $N / X = 48.59\text{ ms}$, matching the measured `p50 = 48.576 ms` and tight `p99 = 59.059 ms` tail), demonstrating fair round-robin `pollfd` servicing with no head-of-line starvation.
