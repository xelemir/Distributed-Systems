#!/usr/bin/env python3
"""Broadcast check: do N processes per laptop, sharing one UDP port, all
receive every broadcast — also from the other laptops?

Run the same command on every laptop at about the same time:

    python scripts/spike_broadcast.py --count 3 --duration 15

Every process broadcasts a hello once per second on PORT (default 50001, so it
does not clash with running servers) and prints which senders it heard. On the
hotspot, every process must list all processes of all laptops.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from threadchat.common.netinfo import local_ip, resolve_broadcast  # noqa: E402


def child(name: str, port: int, bcast: str, duration: float) -> None:
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    rx.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    rx.bind(("", port))
    rx.settimeout(0.2)
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

    heard: dict[str, str] = {}
    end = time.monotonic() + duration
    next_send = 0.0
    while time.monotonic() < end:
        if time.monotonic() >= next_send:
            try:
                tx.sendto(json.dumps({"from": name}).encode(), (bcast, port))
            except OSError as exc:
                print(f"[{name}] send failed: {exc}", flush=True)
            next_send = time.monotonic() + 1.0
        try:
            data, addr = rx.recvfrom(2048)
        except socket.timeout:
            continue
        sender = json.loads(data).get("from", "?")
        if sender not in heard:
            heard[sender] = addr[0]
            print(f"[{name}] first hello from {sender} ({addr[0]})", flush=True)
    print(f"[{name}] RESULT heard {len(heard)} senders: {', '.join(sorted(heard))}", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--count", type=int, default=3, help="processes on this laptop")
    p.add_argument("--port", type=int, default=50001)
    p.add_argument("--bcast", help="broadcast address (default: detected)")
    p.add_argument("--duration", type=float, default=15.0)
    p.add_argument("--child", help=argparse.SUPPRESS)
    args = p.parse_args()

    ip = local_ip()
    bcast = resolve_broadcast(args.bcast, ip)
    if args.child:
        child(args.child, args.port, bcast, args.duration)
        return

    host = socket.gethostname().split(".")[0]
    print(f"{host}: ip {ip}, broadcasting to {bcast}:{args.port} with {args.count} processes")
    procs = [
        subprocess.Popen([sys.executable, __file__, "--child", f"{host}-{i}", "--port", str(args.port),
                          "--bcast", bcast, "--duration", str(args.duration)])
        for i in range(1, args.count + 1)
    ]
    for proc in procs:
        proc.wait()
    print("Every process should have heard every process on every laptop "
          f"(here: {args.count} x number of laptops).")


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    main()
