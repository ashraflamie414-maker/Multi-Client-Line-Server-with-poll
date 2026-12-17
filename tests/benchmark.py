#!/usr/bin/env python3
"""
Concurrency Throughput & Latency Benchmark for the POSIX C11 poll() Line Server.

Measures throughput (lines/sec) and p50/p95/p99 round-trip latency (ms) across
10, 50, 100, 250, and 500 concurrent TCP clients, printing a Markdown table
ready for README.md and the IEEE conference paper.
"""

import asyncio
import math
import os
import resource
import signal
import socket
import subprocess
import sys
import time
from typing import List, Tuple


SERVER_BIN = "./server"
HOST = "127.0.0.1"
TIERS = [10, 50, 100, 250, 500]
TOTAL_REQUESTS_PER_TIER = 20000
PAYLOAD = b"ECHO benchmark_line_payload_0123456789\n"
EXPECTED = b"benchmark_line_payload_0123456789\n"


def raise_fd_limit(min_fds: int = 4096) -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < min_fds:
        target = min(min_fds, hard)
        if target > soft:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, 0))
        return int(s.getsockname()[1])


def percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return sorted_vals[lo]
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


async def open_client(port: int) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    reader, writer = await asyncio.open_connection(HOST, port)
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return reader, writer


async def run_tier(port: int, concurrency: int, total_requests: int) -> Tuple[int, float, float, float, float]:
    requests_per_client = max(20, total_requests // concurrency)
    actual_total = concurrency * requests_per_client

    conns = await asyncio.gather(*(open_client(port) for _ in range(concurrency)))

    # Warmup round across all open sockets so TCP setup is excluded from steady-state metrics
    async def warmup(rw: Tuple[asyncio.StreamReader, asyncio.StreamWriter]) -> None:
        r, w = rw
        w.write(b"PING\n")
        await w.drain()
        line = await r.readline()
        if line != b"PONG\n":
            raise RuntimeError(f"Warmup failed: {line!r}")

    await asyncio.gather(*(warmup(rw) for rw in conns))

    async def client_loop(rw: Tuple[asyncio.StreamReader, asyncio.StreamWriter]) -> List[float]:
        r, w = rw
        samples: List[float] = []
        for _ in range(requests_per_client):
            t0 = time.perf_counter()
            w.write(PAYLOAD)
            await w.drain()
            resp = await r.readline()
            t1 = time.perf_counter()
            if resp != EXPECTED:
                raise RuntimeError(f"Unexpected benchmark response: {resp!r}")
            samples.append((t1 - t0) * 1000.0)
        return samples

    t_start = time.perf_counter()
    all_Lists = await asyncio.gather(*(client_loop(rw) for rw in conns))
    elapsed = time.perf_counter() - t_start

    for _, w in conns:
        w.close()
    await asyncio.gather(*(w.wait_closed() for _, w in conns), return_exceptions=True)

    latencies = [x for sub in all_Lists for x in sub]
    latencies.sort()

    throughput = actual_total / elapsed
    p50 = percentile(latencies, 50.0)
    p95 = percentile(latencies, 95.0)
    p99 = percentile(latencies, 99.0)
    return actual_total, throughput, p50, p95, p99


def wait_for_server(port: int, proc: subprocess.Popen, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"Server exited early ({proc.returncode}): {out} {err}")
        try:
            with socket.create_connection((HOST, port), timeout=0.5) as s:
                s.sendall(b"PING\n")
                if s.recv(64) == b"PONG\n":
                    return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError("Timed out waiting for benchmark server startup")


def main() -> int:
    raise_fd_limit(4096)

    if not os.path.isfile(SERVER_BIN):
        print(f"Error: {SERVER_BIN} not found. Run 'make' first.", file=sys.stderr)
        return 1

    port = find_free_port()
    # Set high token-bucket ceiling so sustained benchmark measures full poll() + RingBuffer I/O capacity
    proc = subprocess.Popen(
        [
            SERVER_BIN,
            str(port),
            "--rate-burst",
            "10000000",
            "--rate-refill",
            "10000000",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    try:
        wait_for_server(port, proc)
        print(f"Benchmarking {SERVER_BIN} on {HOST}:{port} across concurrency tiers {TIERS}...\n")
        print("| Concurrent Clients | Total Lines | Throughput (lines/sec) | p50 Latency (ms) | p95 Latency (ms) | p99 Latency (ms) |")
        print("| :---: | :---: | :---: | :---: | :---: | :---: |")

        for c in TIERS:
            total, tput, p50, p95, p99 = asyncio.run(run_tier(port, c, TOTAL_REQUESTS_PER_TIER))
            print(f"| {c} | {total:,} | {tput:,.1f} | {p50:.3f} | {p95:.3f} | {p99:.3f} |")
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
        proc.communicate(timeout=10.0)

    return 0


if __name__ == "__main__":
    sys.exit(main())
