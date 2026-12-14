"""Local RESP2 workload. Every client uses a separate expiring key."""
import argparse
import secrets
import socket
import statistics
import time
from concurrent.futures import ThreadPoolExecutor


def frame(*args):
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in args)


def worker(count):
    key = secrets.token_hex(12).encode()
    samples = []
    with socket.create_connection(("127.0.0.1", 6379), 10) as sock, sock.makefile("rb") as reader:
        sock.sendall(frame(b"SET", key, b"0", b"EX", b"300"))
        assert reader.readline() == b"+OK\r\n"
        for i in range(count):
            start = time.perf_counter_ns()
            sock.sendall(frame(b"INCR", key))
            assert reader.readline() == b":%d\r\n" % (i + 1)
            samples.append((time.perf_counter_ns() - start) / 1e6)
        sock.sendall(frame(b"DEL", key))
        assert reader.readline() == b":1\r\n"
    return samples


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--count", type=int, default=250)
    args = parser.parse_args()
    start = time.perf_counter()
    with ThreadPoolExecutor(args.clients) as pool:
        samples = sorted(x for group in pool.map(worker, [args.count]*args.clients) for x in group)
    elapsed = time.perf_counter() - start
    print(f"{len(samples)} verified increments in {elapsed:.2f}s, {len(samples)/elapsed:.0f} ops/s")
    print(f"p50 {statistics.median(samples):.2f} ms, p95 {samples[int(.95*len(samples))]:.2f} ms")
