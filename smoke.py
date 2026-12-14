"""Check two independent connections against the running Compose service."""
import secrets
import socket

address = ("127.0.0.1", 6379)
key = secrets.token_hex(12).encode()


def frame(*args):
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in args
    )


with socket.create_connection(address, 5) as writer, socket.create_connection(address, 5) as reader:
    writer.sendall(frame(b"PING") + frame(b"SET", key, b"hello", b"EX", b"30"))
    with writer.makefile("rb") as stream:
        assert stream.readline() == b"+PONG\r\n"
        assert stream.readline() == b"+OK\r\n"
    reader.sendall(frame(b"GET", key) + frame(b"DEL", key) + frame(b"GET", key))
    with reader.makefile("rb") as stream:
        assert stream.readline() == b"$5\r\n"
        assert stream.readline() == b"hello\r\n"
        assert stream.readline() == b":1\r\n"
        assert stream.readline() == b"$-1\r\n"
print("RippleKV passed")
