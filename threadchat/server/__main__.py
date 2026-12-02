"""Start a ThreadChat server:  python -m threadchat.server --name S1"""

from __future__ import annotations

import argparse

from threadchat.common.faults import FaultInjector, parse_delay
from threadchat.common.log import setup_logging

from .node import ServerNode


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="threadchat.server", description="ThreadChat replica server")
    p.add_argument("--name", required=True, help="readable node name for logs, e.g. S1")
    p.add_argument("--ip", help="IP to announce (default: detected)")
    p.add_argument("--bcast", help="broadcast address (default: subnet broadcast of --ip)")
    p.add_argument("--tcp-port", type=int, default=0,
                   help="TCP port for clients and servers (default 0 = OS picks)")
    p.add_argument("--bootstrap", action="store_true",
                   help="start a new group with this server as its first member (use once per group)")
    p.add_argument("--no-discovery", action="store_true",
                   help="do not open the shared discovery port (tests)")
    p.add_argument("--drop", type=float, default=0.0, help="drop this share of outgoing datagrams")
    p.add_argument("--delay-to", action="append", default=[], metavar="NAME:MS",
                   help="delay datagrams to one peer, repeatable")
    p.add_argument("--seed", type=int, help="random seed for fault injection")
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    setup_logging(args.log_level)
    faults = FaultInjector(drop=args.drop, delays=dict(parse_delay(d) for d in args.delay_to),
                           seed=args.seed)
    node = ServerNode(args.name, ip=args.ip, bcast=args.bcast, tcp_port=args.tcp_port,
                      faults=faults, enable_discovery=not args.no_discovery, bootstrap=args.bootstrap)
    node.run()


if __name__ == "__main__":
    main()
