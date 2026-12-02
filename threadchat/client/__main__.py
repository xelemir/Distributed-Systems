"""Start a ThreadChat client:  python -m threadchat.client --username alice"""

from __future__ import annotations

import argparse
import sys

from threadchat.common.log import setup_logging

from .cli import ChatCLI
from .discovery import discover
from .session import ClientSession, RequestFailed


def parse_addr(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="threadchat.client", description="ThreadChat client")
    p.add_argument("--username", "-u", required=True)
    p.add_argument("--connect", type=parse_addr, metavar="HOST:PORT",
                   help="connect directly to this server instead of using discovery")
    p.add_argument("--bcast", help="override the local broadcast address for discovery")
    p.add_argument("--log-level", default="WARNING")
    args = p.parse_args(argv)
    setup_logging(args.log_level)

    session = ClientSession(args.username, discover=lambda: discover(args.bcast))
    cli = ChatCLI(session)
    session.set_callbacks(cli.show_event, cli.show_status)
    address = args.connect
    backups = ()
    try:
        if address is None:
            reply = discover(args.bcast)
            address = reply.assigned.tcp_addr
            backups = tuple(peer.tcp_addr for peer in reply.backups)
        data = session.connect(address, backups=backups)
    except (OSError, TimeoutError, RequestFailed) as exc:
        session.close()
        if address is None:
            print(f"could not discover a server: {exc}", file=sys.stderr)
        else:
            print(f"could not log in at {address[0]}:{address[1]}: {exc}", file=sys.stderr)
        sys.exit(1)
    server = data.get("server") or {}
    print(f"connected to {server.get('name', '?')} as {args.username}")
    cli.run()


if __name__ == "__main__":
    main()
