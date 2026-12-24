"""A Redis-protocol (RESP) server (KNOWLEDGE.md section 9).

Commands: PING, GET, SET, DEL, RANGE start end [LIMIT n], STATS, QUIT.
CONFIG GET and COMMAND return empty arrays so redis-cli and redis-benchmark connect cleanly.

Each socket read may hold many pipelined commands; they run as one batch on the event loop.
Writes go into the log without waiting. Before any reply for the batch is sent, the
connection waits for durability through one shared thread (Durability), which makes a single
sync covering every connection's pending writes: group commit across clients.

Running commands on the event loop is fast because a write is only an in-memory append and
a read usually hits the OS page cache. The cost: a cold SSTable block read, a write stall,
or fsync=always (one sync per write, by definition) pauses every connection briefly.
"""

from __future__ import annotations

import asyncio
import json
import threading

from lsmkv.db import DB

MAX_BULK = 64 * 1024 * 1024
MAX_ARGS = 1024 * 1024


class ProtocolError(Exception):
    pass


def _int(b: bytes | bytearray) -> int:
    try:
        return int(b)
    except ValueError:
        raise ProtocolError("invalid length") from None


def parse(buf: bytearray) -> tuple[list[list[bytes]], int]:
    """Every complete command in buf, and how many bytes they used. An incomplete command at
    the end is left for the next read."""
    cmds, pos, n = [], 0, len(buf)
    while pos < n:
        if buf[pos] == 0x2A:  # '*': array of bulk strings
            nl = buf.find(b"\r\n", pos)
            if nl < 0:
                break
            count = _int(buf[pos + 1 : nl])
            if not 0 <= count <= MAX_ARGS:
                raise ProtocolError("invalid multibulk length")
            p, args = nl + 2, []
            for _ in range(count):
                if p >= n:
                    break
                if buf[p] != 0x24:  # '$'
                    raise ProtocolError(f"expected '$', got {chr(buf[p])!r}")
                nl2 = buf.find(b"\r\n", p)
                if nl2 < 0:
                    break
                length = _int(buf[p + 1 : nl2])
                if not 0 <= length <= MAX_BULK:
                    raise ProtocolError("invalid bulk length")
                start = nl2 + 2
                if start + length + 2 > n:
                    break
                args.append(bytes(buf[start : start + length]))
                p = start + length + 2
            if len(args) < count:
                break  # incomplete
            if args:
                cmds.append(args)
            pos = p
        else:  # inline command, e.g. typed into telnet: PING\r\n
            nl = buf.find(b"\n", pos)
            if nl < 0:
                break
            args = bytes(buf[pos:nl]).strip().split()
            if args:
                cmds.append(args)
            pos = nl + 1
    return cmds, pos


def simple(s: str) -> bytes:
    return b"+" + s.encode() + b"\r\n"


def error(s: str) -> bytes:
    return b"-" + s.encode() + b"\r\n"


def integer(n: int) -> bytes:
    return b":%d\r\n" % n


def bulk(b: bytes | None) -> bytes:
    return b"$-1\r\n" if b is None else b"$%d\r\n%s\r\n" % (len(b), b)


def array(items: list[bytes]) -> bytes:
    return b"*%d\r\n" % len(items) + b"".join(bulk(i) for i in items)


def _execute(db: DB, args: list[bytes], tokens: list) -> bytes:
    cmd, rest = args[0].upper(), args[1:]
    if cmd == b"GET" and len(rest) == 1:
        return bulk(db.get(rest[0]))
    if cmd == b"SET":
        if len(rest) != 2:
            return error("ERR only 'SET key value' is supported")
        tokens.append(db.put(rest[0], rest[1], wait=False))
        return simple("OK")
    if cmd == b"DEL" and rest:
        existed = 0
        for k in rest:
            existed += db.get(k) is not None
            tokens.append(db.delete(k, wait=False))
        return integer(existed)
    if cmd == b"RANGE" and len(rest) in (2, 4):
        limit = 100
        if len(rest) == 4:
            if rest[2].upper() != b"LIMIT" or not rest[3].isdigit():
                return error("ERR syntax: RANGE start end [LIMIT n]")
            limit = min(int(rest[3]), 10_000)
        out = []
        for k, v in db.range(rest[0], rest[1] or None, limit):
            out += [k, v]
        return array(out)
    if cmd == b"PING":
        return bulk(rest[0]) if rest else simple("PONG")
    if cmd == b"STATS":
        return bulk(json.dumps(db.info(), indent=1).encode())
    if cmd in (b"CONFIG", b"COMMAND"):
        return array([])
    if cmd == b"QUIT":
        return simple("OK")
    return error(f"ERR unknown command or wrong number of arguments for '{args[0].decode(errors='replace')}'")


def run_batch(db: DB, cmds: list[list[bytes]]) -> tuple[bytes, list]:
    """Execute commands; returns the replies and the durability tokens of the writes, which
    must be waited for before the replies are sent."""
    replies, tokens = [], []
    for args in cmds:
        try:
            replies.append(_execute(db, args, tokens))
        except (TypeError, RuntimeError) as e:
            replies.append(error(f"ERR {e}"))
    return b"".join(replies), tokens


class Durability:
    """One thread that makes writes durable for every connection. Connections hand it their
    write tokens and await a future; it waits for all pending tokens with one group commit
    and resolves the futures on the event loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop = loop
        self._pending: list[tuple[list, asyncio.Future]] = []
        self._cv = threading.Condition()
        self._stop = False
        self._thread = threading.Thread(target=self._run, name="lsmkv-durability", daemon=True)
        self._thread.start()

    def wait(self, tokens: list) -> asyncio.Future:
        fut = self.loop.create_future()
        with self._cv:
            self._pending.append((tokens, fut))
            self._cv.notify()
        return fut

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._pending and not self._stop:
                    self._cv.wait()
                if self._stop and not self._pending:
                    return
                batch, self._pending = self._pending, []
            highest: dict = {}  # per log file: the furthest offset anyone needs
            for tokens, _ in batch:
                for wal, end in tokens:
                    highest[wal] = max(highest.get(wal, 0), end)
            err = None
            try:
                for wal, end in highest.items():
                    wal.wait_durable(end)
            except Exception as e:  # noqa: BLE001 - reported to every waiting connection
                err = e
            self.loop.call_soon_threadsafe(self._resolve, [f for _, f in batch], err)

    @staticmethod
    def _resolve(futures: list[asyncio.Future], err: BaseException | None) -> None:
        for f in futures:
            if not f.done():
                f.set_exception(err) if err else f.set_result(None)

    def stop(self) -> None:
        with self._cv:
            self._stop = True
            self._cv.notify()
        self._thread.join()


class Server:
    def __init__(self, db: DB):
        self.db = db
        self.durability: Durability | None = None
        self.connections = 0
        self._writers: set[asyncio.StreamWriter] = set()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        self.connections += 1
        self._writers.add(writer)
        try:
            while True:
                data = await reader.read(256 * 1024)
                if not data:
                    break
                buf += data
                try:
                    cmds, used = parse(buf)
                except ProtocolError as e:
                    writer.write(error(f"ERR Protocol error: {e}"))
                    await writer.drain()
                    break
                del buf[:used]
                if not cmds:
                    continue
                replies, tokens = run_batch(self.db, cmds)
                if tokens and self.db.o.fsync == "group":
                    try:
                        await self.durability.wait(tokens)
                    except Exception as e:  # noqa: BLE001
                        replies = error(f"ERR write not durable: {e}") * len(cmds)
                writer.write(replies)
                await writer.drain()
                if any(c[0].upper() == b"QUIT" for c in cmds):
                    break
        except ConnectionError:
            pass
        finally:
            self.connections -= 1
            self._writers.discard(writer)
            writer.close()

    async def start(self, host: str, port: int) -> asyncio.Server:
        self.durability = Durability(asyncio.get_running_loop())
        return await asyncio.start_server(self.handle, host, port)

    def close_connections(self) -> None:
        """Shutting down: idle clients must not keep the server alive (asyncio's
        Server.wait_closed waits for every connection)."""
        for w in list(self._writers):
            w.close()

    def stop(self) -> None:
        if self.durability:
            self.durability.stop()
