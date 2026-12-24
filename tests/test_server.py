import shutil
import signal
import tempfile

import pytest

from bench.client import Client, encode
from bench.crash import free_port, start
from lsmkv.server import ProtocolError, parse


def test_parse_pipelined_partial_and_inline():
    data = encode("SET", "k", "v") + encode("GET", "k") + b"PING\r\n"
    cmds, used = parse(bytearray(data))
    assert cmds == [[b"SET", b"k", b"v"], [b"GET", b"k"], [b"PING"]] and used == len(data)
    for cut in range(1, len(encode("SET", "k", "v"))):  # any incomplete prefix waits for more bytes
        assert parse(bytearray(encode("SET", "k", "v")[:cut])) == ([], 0)
    binary = encode("SET", b"k\r\n", b"\x00\r\n\xff")  # lengths, not delimiters, frame the data
    assert parse(bytearray(binary))[0] == [[b"SET", b"k\r\n", b"\x00\r\n\xff"]]
    with pytest.raises(ProtocolError):
        parse(bytearray(b"*1\r\n+oops\r\n"))
    with pytest.raises(ProtocolError):
        parse(bytearray(b"*x\r\n"))


@pytest.fixture(scope="module")
def server():
    data, port = tempfile.mkdtemp(), free_port()
    proc, _ = start(data, port, "group", 0.05)
    yield port
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(30) == 0
    shutil.rmtree(data)


def test_commands(server):
    c = Client(server)
    assert c.call("PING") == "PONG"
    assert c.call("SET", "a", "1") == "OK" and c.call("GET", "a") == b"1"
    assert c.call("GET", "missing") is None
    assert c.call("DEL", "a", "missing") == 1 and c.call("GET", "a") is None
    for i in range(5):
        c.call("SET", f"r{i}", f"v{i}")
    assert c.call("RANGE", "r1", "r4") == [b"r1", b"v1", b"r2", b"v2", b"r3", b"v3"]
    assert c.call("RANGE", "r", "", "LIMIT", "2") == [b"r0", b"v0", b"r1", b"v1"]
    assert c.call("CONFIG", "GET", "save") == []
    with pytest.raises(RuntimeError, match="unknown command"):
        c.call("FLUSHALL")
    with pytest.raises(RuntimeError, match="only 'SET key value'"):
        c.call("SET", "a", "1", "EX", "10")
    assert '"puts"' in c.call("STATS").decode()
    assert c.call("QUIT") == "OK"


def test_pipeline_of_writes_and_reads_in_order(server):
    c = Client(server)
    value = b"x" * 100
    cmds = [("SET", f"p{i}", value + b"%d" % i) for i in range(2000)] + [("GET", f"p{i}") for i in range(2000)]
    replies = c.pipeline(cmds)
    assert replies[:2000] == ["OK"] * 2000
    assert replies[2000:] == [value + b"%d" % i for i in range(2000)]
    assert '"flushes": 0' not in c.call("STATS").decode()  # ~230 KB overflowed the 50 KB memtable
    c.close()


def test_shutdown_with_an_idle_client_connected():
    data, port = tempfile.mkdtemp(), free_port()
    proc, _ = start(data, port, "group", 1)
    idle = Client(port)
    assert idle.call("SET", "k", "v") == "OK"
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(10) == 0  # the open connection doesn't keep it alive
    shutil.rmtree(data)
