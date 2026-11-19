"""Start a ThreadChat client:  python -m threadchat.client --username alice --connect 127.0.0.1:6001

Step 1: the server address is given with --connect. Track A replaces this with
a DISCOVER broadcast, so clients start without any address.
"""

from __future__ import annotations

import argparse
import sys

from threadchat.common.log import setup_logging

from .cli import ChatCLI
from .session import ClientSession, RequestFailed


def parse_addr(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="threadchat.client", description="ThreadChat client")
    p.add_argument("--username", "-u", required=True)
    p.add_argument("--connect", type=parse_addr, required=True, metavar="HOST:PORT",
                   help="server to connect to (step 1; replaced by discovery later)")
    p.add_argument("--log-level", default="WARNING")
    args = p.parse_args(argv)
    setup_logging(args.log_level)

    session = ClientSession(args.username)
    cli = ChatCLI(session)
    session.set_callbacks(cli.show_event, cli.show_status)
    try:
        data = session.connect(args.connect)
    except (OSError, TimeoutError, RequestFailed) as exc:
        print(f"could not log in at {args.connect[0]}:{args.connect[1]}: {exc}", file=sys.stderr)
        sys.exit(1)
    server = data.get("server") or {}
    print(f"connected to {server.get('name', '?')} as {args.username}")
    cli.run()


if __name__ == "__main__":
    main()
