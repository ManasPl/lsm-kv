"""A minimal RESP client for tests and benchmarks."""

import socket


def encode(*args) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


class Client:
    def __init__(self, port: int, host: str = "127.0.0.1", timeout: float = 30):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.f = self.sock.makefile("rb")

    def _read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("server closed the connection")
        kind, body = line[:1], line[1:-2]
        if kind == b"+":
            return body.decode()
        if kind == b"-":
            raise RuntimeError(body.decode())
        if kind == b":":
            return int(body)
        if kind == b"$":
            n = int(body)
            if n < 0:
                return None
            data = self.f.read(n + 2)
            return data[:-2]
        if kind == b"*":
            return [self._read() for _ in range(int(body))]
        raise ValueError(f"bad reply {line!r}")

    def call(self, *args):
        self.sock.sendall(encode(*args))
        return self._read()

    def pipeline(self, commands: list[tuple]) -> list:
        self.sock.sendall(b"".join(encode(*c) for c in commands))
        return [self._read() for _ in commands]

    def close(self):
        self.sock.close()
