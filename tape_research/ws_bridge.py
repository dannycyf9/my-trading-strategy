"""Pulse side of TD-032. No pool access, serialization or IPC on market dispatch."""
from __future__ import annotations

import json
import queue
import re
import socket
import threading
import time
from datetime import datetime
from pathlib import Path

HOME = Path("work/tape-research/ws")
OCC = re.compile(r"[A-Z.]{1,8}\d{6}[CP]\d{8}")
LEASE_SECONDS = 5


class Publisher:
    def __init__(self, home=HOME, capacity=2048):
        self.home = home
        self.queue = queue.Queue(capacity)
        self.stop = threading.Event()
        self.snapshot = (0, "", ())
        self.connected = False
        self.drops = 0
        self.origin = time.time_ns()
        self.threads = []

    def start(self):
        for fn in (self._reader, self._sender):
            thread = threading.Thread(target=fn, daemon=True, name="td032" + fn.__name__)
            self.threads.append(thread)
            thread.start()

    def close(self):
        self.stop.set()
        for thread in self.threads:
            thread.join(1)

    def wanted(self):
        expires, generation, symbols = self.snapshot
        return (generation, symbols) if self.connected and time.monotonic() < expires else ("", ())

    def _reader(self):
        while not self.stop.is_set():
            try:
                expires, generation, symbols = json.loads((self.home / "lease").read_text())
                if (0 < expires - time.monotonic() <= LEASE_SECONDS and isinstance(generation, str)
                        and isinstance(symbols, list) and all(OCC.fullmatch(s) for s in symbols)):
                    self.snapshot = (expires, generation, tuple(dict.fromkeys(symbols)))
                else:
                    self.snapshot = (0, "", ())
            except (OSError, ValueError, TypeError):
                self.snapshot = (0, "", ())
            self.stop.wait(.25)

    def offer(self, epoch, generation, kind, rx, mono, data):
        try:
            self.queue.put_nowait((self.drops, self.origin + epoch, generation, kind, rx, mono, data))
        except queue.Full:
            self.drops += 1

    @staticmethod
    def _write(sock, packet):
        buf = (json.dumps(packet, separators=(",", ":")) + "\n").encode()
        # A partial frame is discarded by closing this stream. Never retry stale rows.
        if sock.send(buf) != len(buf):
            raise BlockingIOError

    def _sender(self):
        seq = 0
        while not self.stop.is_set():
            if self.snapshot[0] <= time.monotonic():
                self.stop.wait(.2)
                continue
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                    sock.setblocking(False)
                    sock.connect(str(self.home / "feed.sock"))
                    loss = self.drops
                    self._write(sock, ["RESEARCH_GAP", "CONNECT"])
                    self.connected = True
                    while not self.stop.is_set() and self.snapshot[0] > time.monotonic():
                        if self.drops != loss:
                            loss = self.drops
                            self._write(sock, ["RESEARCH_GAP", "OVERFLOW", loss])
                        try:
                            mark, ep, gen, kind, rx, mono, data = self.queue.get(timeout=.1)
                        except queue.Empty:
                            continue
                        if mark != self.drops or mark != loss:
                            continue
                        seq += 1
                        self._write(sock, [kind, ep, seq, gen, rx, mono, data])
            except (OSError, ValueError, TypeError):
                self.drops += 1
            finally:
                self.connected = False
            self.stop.wait(.2)


def mode_of(*objects):
    modes = {str(obj[key]).lower() for obj in objects for key in ("mode", "quote_mode")
             if obj.get(key) is not None}
    return "live" if modes == {"live"} else "snapshot" if modes else ""


class ResearchSubscriptions:
    """All mutations run under the manager's subscription lock. Dispatch reads one tuple."""
    def __init__(self, publisher, cap=32):
        self.publisher = publisher
        self.cap = max(0, min(32, cap))
        self.number = 0
        self.reset(0)

    def reset(self, epoch):
        self.epoch = epoch
        self.generation = ""
        self.active = set()
        self.pending = {}
        self.pending_unsub = set()
        self.confirmed = set()
        self.mode = {}
        self.excluded = set()
        self.blocked = set()
        self.route = ("", frozenset(), frozenset(), {})
        self.deadline = time.monotonic() + 3
        self.next_batch = 0
        self.next_beat = 0

    def emit(self, kind, data, rx=None, mono=None):
        self.publisher.offer(self.epoch, self.generation, kind,
                             time.time() if rx is None else rx,
                             time.monotonic() if mono is None else mono, data)

    def copy_rows(self, rows, msg, rx, mono, epoch):
        """Copy references only. Suppress late exclusive rows even after withdrawal."""
        generation, wanted, excluded, modes = self.route
        if not wanted and not excluded:
            return rows
        copies, baseline = [], []
        outer = msg.get("mode"), msg.get("quote_mode")
        for idx, row in enumerate(rows):
            if not isinstance(row, dict):
                continue
            sym = str(row.get("contract_symbol") or row.get("symbol") or "").strip().upper().split(":")[-1]
            if sym in wanted:
                # Reject source age at ingress using receipt time, never sender/consumer time.
                try:
                    quoted = datetime.fromisoformat(row["quoted_at"])
                    age = (rx - quoted).total_seconds()
                    evidence = row if -1 <= age <= 15 else "CLOCK_SKEW_REJECT"
                except (TypeError, ValueError, KeyError, OverflowError):
                    evidence = "INVALID_QUOTE"
                copies.append((idx, sym, modes.get(sym), evidence))
            if sym not in excluded:
                baseline.append(row)
        if copies:
            self.publisher.offer(epoch, generation, "ROWS", rx.timestamp(), mono, (*outer, tuple(copies)))
        return baseline

    def _forget(self, symbols):
        self.confirmed.difference_update(symbols)
        for sym in symbols:
            self.mode.pop(sym, None)
        for rid, (op, waiting, at) in list(self.pending.items()):
            waiting.difference_update(symbols)
            if not waiting:
                del self.pending[rid]

    def _send(self, ws, op, symbols, now):
        if not symbols:
            return
        self.number += 1
        rid = f"res-opt-{self.number}"
        self.pending[rid] = (op, set(symbols), now)
        try:
            ws.send_json(dict(type=op, id=rid, channel="option-quotes", contracts=sorted(symbols)))
        except Exception:
            # Delivery is ambiguous, keep the slots charged until positive release.
            self.emit("GAP", ["SEND_FAILED", sorted(symbols)])
            self.blocked.update(symbols)

    def ack(self, msg):
        rid = str(msg.get("id"))
        kind = str(msg.get("type")).lower()
        if rid not in self.pending:
            if kind in ("error", "subscribe_rejected", "unsubscribe_rejected"):
                self.emit("GAP", [kind, []])
            return
        op, waiting, at = self.pending[rid]
        names = msg.get("contracts") or msg.get("contract_symbol") or msg.get("contract")
        if isinstance(names, str):
            names = [names]
        ok = kind == op + "d"
        accepted = waiting.intersection(s for s in names if isinstance(s, str)) if isinstance(names, list) else set()
        if not ok and not names:
            accepted = waiting.copy()
        if not accepted:
            self.emit("GAP", ["INVALID_ACK", sorted(waiting)])
            return
        waiting.difference_update(accepted)
        if not waiting:
            del self.pending[rid]
        if ok and op == "unsubscribe":
            self.pending_unsub.difference_update(accepted)
        elif ok:
            self.baseline_ack(accepted, msg)
        else:
            self.blocked.update(accepted)
            self.emit("GAP", [kind, sorted(accepted)])
            if op == "subscribe" and kind == "subscribe_rejected":
                self.active.difference_update(accepted)
            if op == "unsubscribe":
                # Still occupied. Retry locally, never turn a denial into a reconnect.
                self.pending[rid] = (op, accepted | waiting, at)

    def baseline_ack(self, names, msg):
        mode = mode_of(msg)
        self.confirmed.update(names)
        self.mode.update(dict.fromkeys(names, mode))
        if mode == "snapshot" and names & self.active:
            self.emit("GAP", ["SNAPSHOT_ACK", sorted(names & self.active)])

    def publish(self, baseline):
        wanted = self.active
        self.excluded.update(wanted - baseline)
        self.excluded.difference_update(baseline)
        self.route = (self.generation, frozenset(wanted), frozenset(self.excluded),
                      {s: self.mode.get(s, "") for s in wanted & self.confirmed})

    def plan(self, ws, baseline, old, pending, now):
        gen, requested = self.publisher.wanted()
        base = set(baseline)
        if gen != self.generation:
            self.blocked.clear()
        # Promotion supersedes even a timed-out release. Never retry it against the new owner.
        promoted = base - old
        self.pending_unsub.difference_update(promoted)
        self._forget(promoted)
        for rid, (op, waiting, at) in list(self.pending.items()):
            if now - at >= 10:
                del self.pending[rid]
                self.emit("GAP", ["ACK_TIMEOUT", sorted(waiting)])
                if op == "unsubscribe":
                    self._send(ws, op, waiting, now)
                else:
                    self.blocked.update(waiting)
        shared = base.intersection(requested)
        leaving = (old - base).difference(requested)
        room = max(0, min(self.cap, 200 - len(base | pending | leaving) - 20))
        choices = [s for s in requested if s not in base and s not in self.blocked
                   and s not in pending and s not in self.pending_unsub]
        keep = set(choices[:room]) & (self.active | old)
        if gen != self.generation:
            keep.intersection_update(old)
        release = self.active - base - keep - old
        self.pending_unsub.update(release)
        removed = self.active - shared - keep
        if removed and gen == self.generation:
            self.emit("GAP", ["WITHDRAW_SUBSCRIPTION", sorted(removed)])
        if promoted & self.active:
            self.emit("GAP", ["AWAIT_BASELINE_ACK", sorted(promoted & self.active)])
        self._forget(release | (old - base - keep))
        self.active = shared | keep
        self.generation = gen
        self.publish(base)
        self._send(ws, "unsubscribe", release, now)
        return choices, room

    def extend(self, ws, baseline, choices, room, ready, now, pending):
        base = set(baseline)
        free = min(room - len(self.active - base),
                   180 - len(base | pending | self.active | self.pending_unsub))
        if free <= 0 or now < self.next_batch or (not ready and now < self.deadline):
            return
        # plan() may have released a previous generation of the same symbol this pass.
        eligible = [s for s in choices if s not in self.active and s not in self.pending_unsub]
        add = set(eligible[:min(free, 8)])
        if add:
            self.next_batch = now + .25
            self.active.update(add)
            self.publish(base)
            self._send(ws, "subscribe", add, now)
