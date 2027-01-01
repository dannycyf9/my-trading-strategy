"""Local-only TD-032 receiver. Run in the foreground, Ctrl-C to withdraw the lease."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import select
import socket
import sqlite3
import time
from pathlib import Path

from .ws_bridge import HOME, LEASE_SECONDS
from .ws_experiment import Experiment, LABEL

POOL = Path("work/tape-research/forward/pool.sqlite3")


def publish(home, generation, symbols):
    tmp = home / "lease.tmp"
    tmp.write_text(json.dumps((time.monotonic()+LEASE_SECONDS, generation, symbols)))
    tmp.replace(home / "lease")


def listen(home):
    path = home / "feed.sock"
    path.unlink(missing_ok=True)
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        server.bind(str(path))
        path.chmod(0o600)
        server.listen(1)
        return server
    except OSError:
        server.close()
        raise


def receive(server, experiment, home, pool):
    peer = None
    buf = bytearray()
    refresh_at = 0
    try:
        while True:
            if time.monotonic() >= refresh_at:
                if (home / "stop").exists():
                    return
                now = time.time()
                try:
                    symbols = experiment.refresh(pool, now)
                except sqlite3.Error:
                    # No new signals. Continue observing previously admitted positions.
                    symbols = experiment.wanted(now)
                publish(home, experiment.generation, symbols)
                refresh_at = time.monotonic()+1
            readable, _, _ = select.select([peer or server], [], [], .2)
            if readable and peer is None:
                peer, _ = server.accept()
            elif readable:
                try:
                    chunk = peer.recv(65536)
                except OSError:
                    chunk = b""
                if not chunk or len(buf) > 2**20:
                    peer.close()
                    peer = None
                    buf.clear()
                    with experiment.db:
                        experiment.gap(time.time(), "PIPE_CLOSED", renew=True)
                    continue
                buf.extend(chunk)
                while b"\n" in buf:
                    end = buf.index(b"\n")
                    packet = json.loads(buf[:end])
                    del buf[:end+1]
                    visible, mono = time.time(), time.monotonic()
                    experiment.consume(packet, visible, mono, time.monotonic())
            experiment.tick(time.time(), time.monotonic())
    finally:
        if peer:
            peer.close()


def run(home=HOME, pool=POOL):
    os.umask(0o077)
    home.mkdir(parents=True, exist_ok=True, mode=0o700)
    home.chmod(0o700)
    with (home / "consumer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (home / "stop").unlink(missing_ok=True)
        experiment = Experiment(home / "experiment.sqlite3", time.time())
        try:
            with listen(home) as server:
                receive(server, experiment, home, pool)
        finally:
            (home / "lease").unlink(missing_ok=True)
            (home / "stop").unlink(missing_ok=True)
            (home / "feed.sock").unlink(missing_ok=True)
            experiment.db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("watch", "status", "stop"))
    args = parser.parse_args()
    if args.command == "watch":
        try:
            run()
        except KeyboardInterrupt:
            pass
    elif args.command == "stop":
        if HOME.is_dir():
            (HOME / "stop").touch(mode=0o600)
    else:
        db = sqlite3.connect((HOME / "experiment.sqlite3").resolve().as_uri()+"?mode=ro", uri=True)
        db.row_factory = sqlite3.Row
        try:
            print(json.dumps(dict(scope=LABEL, summary=[dict(r) for r in db.execute("SELECT * FROM summary")],
                                  gaps=dict(db.execute("SELECT reason,count(*) FROM gaps GROUP BY reason")))))
        finally:
            db.close()


if __name__ == "__main__":
    main()
