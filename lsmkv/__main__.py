"""python -m lsmkv --dir data --port 6390 [--fsync always|group|never]"""

import argparse
import asyncio
import logging
import signal

from lsmkv.db import DB, FSYNC_MODES, Options
from lsmkv.server import Server


async def main(a: argparse.Namespace) -> None:
    db = DB(a.dir, Options(memtable_bytes=int(a.memtable_mb * 1024 * 1024), bloom_bits_per_key=a.bloom_bits,
                           fsync=a.fsync))  # fmt: skip
    server = Server(db)
    srv = await server.start(a.host, a.port)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    info = db.info()
    print(f"ready on {a.host}:{a.port} (fsync={a.fsync}, {info['tables']} tables, "
          f"{info['wal_records_recovered']} log records recovered)", flush=True)  # fmt: skip
    await stop.wait()
    srv.close()
    server.close_connections()
    await srv.wait_closed()
    server.stop()
    db.close()
    print("closed cleanly", flush=True)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ap = argparse.ArgumentParser(prog="python -m lsmkv")
    ap.add_argument("--dir", default="data")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6390)
    ap.add_argument("--fsync", choices=FSYNC_MODES, default="group")
    ap.add_argument("--memtable-mb", type=float, default=4)
    ap.add_argument("--bloom-bits", type=int, default=10)
    asyncio.run(main(ap.parse_args()))
