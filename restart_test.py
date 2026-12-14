"""Run locally on an isolated Compose instance. Restarts the service."""
import secrets
import socket
import subprocess
import time

key = secrets.token_hex(12).encode()


def request(*args):
    with socket.create_connection(("127.0.0.1", 6379), 3) as client:
        client.sendall(b"*%d\r\n" % len(args) + b"".join(
            b"$%d\r\n" % len(a) + a + b"\r\n" for a in args))
        return client.makefile("rb").readline()


assert request(b"INCR", key) == b":1\r\n"
assert request(b"EXPIRE", key, b"120") == b":1\r\n"
subprocess.run(["docker", "compose", "restart", "ripple"], check=True, timeout=45)
for _ in range(30):
    try:
        if request(b"PING") == b"+PONG\r\n":
            break
    except OSError:
        pass
    time.sleep(.25)
assert request(b"INCR", key) == b":2\r\n"
assert 0 < int(request(b"TTL", key)[1:]) <= 120
assert request(b"DEL", key) == b":1\r\n"
print("Restart and TTL recovery passed")
