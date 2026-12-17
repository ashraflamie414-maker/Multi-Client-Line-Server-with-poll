#!/usr/bin/env python3
"""
Automated Functional, Partial I/O, Rate-Limiting & Concurrency Stress Test Suite
for the POSIX C11 Multi-Client Line Server with poll().

Usage:
  python3 tests/test_server.py
  python3 tests/test_server.py --valgrind
  python3 tests/test_server.py --external --port 9090
"""

import argparse
import os
import resource
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import List, Optional, Tuple


SERVER_BIN = "./server"
HOST = "127.0.0.1"


def raise_fd_limit(min_fds: int = 4096) -> None:
    """Ensure process soft RLIMIT_NOFILE is large enough for 500+ concurrent sockets."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < min_fds:
        target = min(min_fds, hard)
        if target > soft:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, 0))
        return int(s.getsockname()[1])


def connect_client(port: int, timeout: float = 5.0) -> socket.socket:
    sock = socket.create_connection((HOST, port), timeout=timeout)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


class LineReader:
    """Buffered line reader over a TCP socket supporting multi-line framing."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buf = bytearray()

    def readline(self) -> Optional[str]:
        while True:
            nl = self.buf.find(b"\n")
            if nl != -1:
                raw = bytes(self.buf[:nl])
                del self.buf[: nl + 1]
                if raw.endswith(b"\r"):
                    raw = raw[:-1]
                return raw.decode("utf-8", errors="replace")

            chunk = self.sock.recv(4096)
            if not chunk:
                if self.buf:
                    raw = bytes(self.buf)
                    self.buf.clear()
                    return raw.decode("utf-8", errors="replace")
                return None
            self.buf.extend(chunk)


def wait_for_server(port: int, proc: Optional[subprocess.Popen], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(
                f"Server exited prematurely with code {proc.returncode}\n"
                f"STDOUT:\n{out}\nSTDERR:\n{err}"
            )
        try:
            with connect_client(port, timeout=0.5) as s:
                s.sendall(b"PING\n")
                r = LineReader(s)
                if r.readline() == "PONG":
                    return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Server on port {port} did not become ready within {timeout}s")


def parse_stats(line: str) -> dict:
    assert line.startswith("STATS "), f"Expected STATS header, got: {line!r}"
    result = {}
    for token in line.split()[1:]:
        k, v = token.split("=", 1)
        result[k] = int(v)
    return result


# ---------------------------------------------------------------------------
# 8 Required Test Cases
# ---------------------------------------------------------------------------

def test_01_basic_commands(port: int) -> None:
    """Test 1: PING, ECHO, CRLF framing, unknown command, STATS, and QUIT + clean EOF."""
    with connect_client(port) as s:
        reader = LineReader(s)

        s.sendall(b"PING\n")
        assert reader.readline() == "PONG", "PING must return PONG"

        s.sendall(b"PING\r\n")
        assert reader.readline() == "PONG", "CRLF-terminated PING must return PONG"

        s.sendall(b"ECHO hello world\n")
        assert reader.readline() == "hello world", "ECHO payload mismatch"

        s.sendall(b"ECHO \n")
        assert reader.readline() == "", "Empty ECHO payload must return empty line"

        s.sendall(b"UNKNOWN_CMD\n")
        assert reader.readline() == "ERR unknown_command", "Unknown command must return error"

        s.sendall(b"STATS\n")
        stats_line = reader.readline()
        assert stats_line is not None
        stats = parse_stats(stats_line)
        for key in (
            "active",
            "total_connections",
            "total_lines",
            "rate_limited",
            "idle_timeouts",
            "bytes_in",
            "bytes_out",
        ):
            assert key in stats, f"Missing key {key!r} in STATS output"
        assert stats["active"] >= 1

        s.sendall(b"QUIT\n")
        assert reader.readline() == "BYE", "QUIT must return BYE"
        eof = reader.readline()
        assert eof is None, f"Expected clean EOF after BYE, got {eof!r}"


def test_02_partial_read_byte_by_byte(port: int) -> None:
    """Test 2: Send 'ECHO partial_io_works\\n' 1 byte at a time with 10ms delays."""
    msg = b"ECHO partial_io_works\n"
    with connect_client(port) as s:
        reader = LineReader(s)

        for b in msg[:-1]:
            s.sendall(bytes([b]))
            time.sleep(0.01)

        # Confirm server has not emitted a premature response before '\n'
        s.settimeout(0.03)
        try:
            premature = s.recv(64)
            raise AssertionError(f"Server responded before newline: {premature!r}")
        except socket.timeout:
            pass
        s.settimeout(5.0)

        # Send final '\n' byte
        s.sendall(msg[-1:])
        resp = reader.readline()
        assert resp == "partial_io_works", f"Expected 'partial_io_works', got {resp!r}"


def test_03_pipelined_multiline(port: int) -> None:
    """Test 3: Send 3 commands in one sendall() and verify ordered responses."""
    with connect_client(port) as s:
        reader = LineReader(s)
        s.sendall(b"PING\nECHO a\nECHO b\n")
        r1 = reader.readline()
        r2 = reader.readline()
        r3 = reader.readline()
        assert [r1, r2, r3] == ["PONG", "a", "b"], f"Unexpected pipelined responses: {[r1, r2, r3]}"


def test_04_nonblocking_concurrency_and_broadcast(port: int) -> None:
    """Test 4: Client A holds incomplete line; Client B broadcasts to Client C without blocking."""
    with connect_client(port) as client_a, \
         connect_client(port) as client_b, \
         connect_client(port) as client_c:

        reader_a = LineReader(client_a)
        reader_b = LineReader(client_b)
        reader_c = LineReader(client_c)

        # Client A sends half a line with NO '\n' and holds
        client_a.sendall(b"ECHO stuck")

        # Confirm B and C are accepted and responsive while A is mid-line
        client_b.sendall(b"PING\n")
        client_c.sendall(b"PING\n")
        assert reader_b.readline() == "PONG"
        assert reader_c.readline() == "PONG"

        # Client B broadcasts 'hi'
        client_b.sendall(b"BROADCAST hi\n")
        ack_b = reader_b.readline()
        assert ack_b is not None and ack_b.startswith("OK broadcast "), f"Unexpected broadcast ack: {ack_b!r}"
        delivered_count = int(ack_b.split()[2])
        assert delivered_count >= 2, f"Expected broadcast to reach at least A and C, got {delivered_count}"

        # Client C receives broadcast immediately without waiting for Client A
        msg_c = reader_c.readline()
        assert msg_c is not None
        assert msg_c.startswith("[client #") and msg_c.endswith("]: hi"), f"Unexpected broadcast msg: {msg_c!r}"

        # Finish Client A's partial line and verify A received both the broadcast and its echo
        client_a.sendall(b"_completed\n")
        msg_a_1 = reader_a.readline()
        msg_a_2 = reader_a.readline()
        assert msg_a_1 == msg_c, f"Expected broadcast on A first, got {msg_a_1!r}"
        assert msg_a_2 == "stuck_completed", f"Expected completed echo on A, got {msg_a_2!r}"


def test_05_token_bucket_rate_limiter(port: int) -> None:
    """Test 5: Burst 15 rapid PINGs -> initial burst allowed, excess rate-limited, other client unaffected, refills after 1s."""
    with connect_client(port) as flood_sock, connect_client(port) as peer_sock:
        flood_reader = LineReader(flood_sock)
        peer_reader = LineReader(peer_sock)

        # Burst 15 rapid PING lines
        flood_sock.sendall(b"PING\n" * 15)
        responses = [flood_reader.readline() for _ in range(15)]

        pongs = responses.count("PONG")
        throttled = responses.count("ERR rate_limit_exceeded")
        assert pongs + throttled == 15, f"Unexpected flood responses: {responses}"
        assert 10 <= pongs <= 11, f"Expected ~10 burst PONGs, got {pongs}"
        assert throttled >= 4, f"Expected >= 4 rate-limited lines, got {throttled}"

        # Verify another client is completely unaffected and STATS records rate_limited > 0
        peer_sock.sendall(b"PING\nSTATS\n")
        assert peer_reader.readline() == "PONG", "Peer client should not be rate-limited"
        stats_line = peer_reader.readline()
        assert stats_line is not None
        stats = parse_stats(stats_line)
        assert stats["rate_limited"] >= throttled, f"STATS rate_limited={stats['rate_limited']} < {throttled}"

        # Sleep 1.05s for Token Bucket refill (5 tokens/sec) and confirm recovery
        time.sleep(1.05)
        flood_sock.sendall(b"PING\n")
        assert flood_reader.readline() == "PONG", "Token bucket failed to refill after 1 second"


def test_06_oversized_line_protection(port: int) -> None:
    """Test 6: Send 5,000 'A' bytes without '\\n' -> ERR line_too_long + clean disconnect."""
    with connect_client(port) as s:
        reader = LineReader(s)
        s.sendall(b"A" * 5000)
        resp = reader.readline()
        assert resp == "ERR line_too_long", f"Expected 'ERR line_too_long', got {resp!r}"
        eof = reader.readline()
        assert eof is None, f"Expected clean disconnect after ERR line_too_long, got {eof!r}"

    # Also verify server remains healthy
    with connect_client(port) as check:
        check.sendall(b"PING\n")
        assert LineReader(check).readline() == "PONG"


def test_07_abrupt_disconnect_resilience(port: int) -> None:
    """Test 7: Abrupt RST mid-stream and write-after-close resilience (SIGPIPE / MSG_NOSIGNAL)."""
    import struct

    # 1) Send partial stream and force immediate TCP RST via SO_LINGER(1, 0)
    abrupt = connect_client(port)
    abrupt.sendall(b"ECHO mid_stream_without_newline")
    abrupt.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    abrupt.close()

    # 2) Queue large response then slam socket shut before reading
    pipelined = connect_client(port)
    payload = "X" * 1000
    pipelined.sendall((f"ECHO {payload}\n" * 8).encode("ascii"))
    pipelined.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    pipelined.close()

    time.sleep(0.05)

    # Confirm server survived without SIGPIPE crash
    with connect_client(port) as healthy:
        reader = LineReader(healthy)
        healthy.sendall(b"PING\n")
        assert reader.readline() == "PONG", "Server unhealthy after abrupt client disconnects"


def test_08_500_concurrent_clients(port: int) -> None:
    """Test 8: Connect 500 concurrent clients simultaneously, send PING + ECHO <id>, verify 100% pass."""
    num_clients = 500
    sockets: List[socket.socket] = []
    errors: List[str] = []
    lock = threading.Lock()

    try:
        # Establish all 500 concurrent connections first so all 500 coexist in pollfd[]
        for _ in range(num_clients):
            sockets.append(connect_client(port, timeout=15.0))

        # Verify dynamic pollfd array holds >= 500 active connections simultaneously
        with connect_client(port, timeout=10.0) as probe:
            probe.sendall(b"STATS\n")
            stats_line = LineReader(probe).readline()
            assert stats_line is not None
            stats = parse_stats(stats_line)
            assert stats["active"] >= num_clients, (
                f"Expected >= {num_clients} simultaneously active clients, got {stats['active']}"
            )

        def worker(idx: int, sock: socket.socket) -> None:
            try:
                reader = LineReader(sock)
                sock.sendall(f"PING\nECHO client_{idx}\n".encode("ascii"))
                r1 = reader.readline()
                r2 = reader.readline()
                if r1 != "PONG":
                    with lock:
                        errors.append(f"Client {idx}: expected PONG, got {r1!r}")
                if r2 != f"client_{idx}":
                    with lock:
                        errors.append(f"Client {idx}: expected client_{idx}, got {r2!r}")
            except Exception as exc:
                with lock:
                    errors.append(f"Client {idx} exception: {exc}")

        threads = [
            threading.Thread(target=worker, args=(idx, sock))
            for idx, sock in enumerate(sockets)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30.0)

        assert not errors, f"{len(errors)} failures in 500-client stress test; first 5: {errors[:5]}"
    finally:
        for s in sockets:
            try:
                s.close()
            except OSError:
                pass


ALL_TESTS: List[Tuple[str, object]] = [
    ("Test 1 — Basic Commands (PING, ECHO, STATS, QUIT)", test_01_basic_commands),
    ("Test 2 — Partial Read (Byte-by-Byte Framing)", test_02_partial_read_byte_by_byte),
    ("Test 3 — Pipelined Multi-Line Read", test_03_pipelined_multiline),
    ("Test 4 — Non-Blocking Concurrency & Broadcast", test_04_nonblocking_concurrency_and_broadcast),
    ("Test 5 — Token Bucket Rate Limiter", test_05_token_bucket_rate_limiter),
    ("Test 6 — Oversized Line Protection", test_06_oversized_line_protection),
    ("Test 7 — Abrupt Disconnect & Partial Write Resilience", test_07_abrupt_disconnect_resilience),
    ("Test 8 — High Concurrency Stress Test (500 Concurrent Clients)", test_08_500_concurrent_clients),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="Automated test suite for poll-line-server")
    parser.add_argument("--port", type=int, default=0, help="TCP port (0 = auto-pick free port)")
    parser.add_argument("--external", action="store_true", help="Attach to an already running server")
    parser.add_argument("--valgrind", action="store_true", help="Launch server under Valgrind leak check")
    args = parser.parse_args()

    raise_fd_limit(4096)

    if args.external and args.port <= 0:
        print("Error: --external requires --port <PORT>", file=sys.stderr)
        return 1

    port = args.port if args.port > 0 else find_free_port()
    proc: Optional[subprocess.Popen] = None

    if not args.external:
        if not os.path.isfile(SERVER_BIN):
            print(f"Error: {SERVER_BIN} binary not found. Run 'make' first.", file=sys.stderr)
            return 1

        cmd = [SERVER_BIN, str(port)]
        if args.valgrind:
            cmd = [
                "valgrind",
                "--leak-check=full",
                "--show-leak-kinds=all",
                "--error-exitcode=1",
                SERVER_BIN,
                str(port),
            ]

        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    passed = 0
    shutdown_error: Optional[str] = None
    try:
        wait_for_server(port, proc, timeout=20.0 if args.valgrind else 10.0)
        print(f"Running {len(ALL_TESTS)} automated tests against {HOST}:{port}...\n")

        for name, fn in ALL_TESTS:
            t0 = time.monotonic()
            fn(port)
            dt_ms = (time.monotonic() - t0) * 1000.0
            passed += 1
            print(f"  [PASS] {name} ({dt_ms:.1f} ms)")

    finally:
        if proc is not None:
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
            out, err = proc.communicate(timeout=20.0)
            if args.valgrind:
                print("\n--- Valgrind Output ---")
                print(err.strip())
                print("-----------------------")
            if proc.returncode != 0:
                shutdown_error = (
                    f"\n[FAIL] Server exited with non-zero code {proc.returncode}\n"
                    f"STDOUT:\n{out}\nSTDERR:\n{err}"
                )

    if shutdown_error is not None:
        print(shutdown_error, file=sys.stderr)
        return 1

    print(f"\nResult: {passed}/{len(ALL_TESTS)} tests passed (100%). Clean SIGINT shutdown verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
