"""Find this machine's IP and the matching subnet broadcast address.

macOS and Linux only (the team's laptops). The broadcast address is read from
the interface that holds the local IP:
  - Linux:  `ip -o -4 addr show`   ("inet 192.168.1.5/24 brd 192.168.1.255")
  - macOS:  `ifconfig`             ("inet 172.20.10.3 netmask 0xfffffff0 broadcast 172.20.10.15")
A `--bcast` flag always wins. On macOS the subnet broadcast is preferred over
255.255.255.255 (see CLAUDE.md pitfalls).
"""

from __future__ import annotations

import ipaddress
import re
import socket
import subprocess

LIMITED_BROADCAST = "255.255.255.255"

_LINUX_RE = re.compile(r"inet (\d+\.\d+\.\d+\.\d+)/(\d+)(?: brd (\d+\.\d+\.\d+\.\d+))?")
_MAC_RE = re.compile(
    r"inet (\d+\.\d+\.\d+\.\d+) netmask (0x[0-9a-fA-F]+|\d+\.\d+\.\d+\.\d+)"
    r"(?: broadcast (\d+\.\d+\.\d+\.\d+))?"
)


def local_ip() -> str:
    """The IP of the interface used for outgoing traffic.

    Connecting a UDP socket sends no packet; it only makes the OS pick a route.
    """
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect(("10.255.255.255", 1))
        return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        probe.close()


def _broadcast_of(ip: str, prefix_or_mask: str) -> str:
    return str(ipaddress.IPv4Network(f"{ip}/{prefix_or_mask}", strict=False).broadcast_address)


def parse_linux_ip_addr(output: str, ip: str) -> str | None:
    """Broadcast address of `ip` from `ip -o -4 addr show` output."""
    for match in _LINUX_RE.finditer(output):
        addr, prefix, brd = match.groups()
        if addr == ip:
            return brd or _broadcast_of(addr, prefix)
    return None


def parse_macos_ifconfig(output: str, ip: str) -> str | None:
    """Broadcast address of `ip` from macOS `ifconfig` output."""
    for match in _MAC_RE.finditer(output):
        addr, mask, brd = match.groups()
        if addr == ip:
            if brd:
                return brd
            if mask.startswith("0x"):
                mask = str(ipaddress.IPv4Address(int(mask, 16)))
            return _broadcast_of(addr, mask)
    return None


def _run(cmd: list[str]) -> str | None:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=2, check=False).stdout
    except (OSError, subprocess.SubprocessError):
        return None


def broadcast_for(ip: str) -> str | None:
    """Subnet broadcast address of the interface holding `ip`, if it can be found."""
    output = _run(["ip", "-o", "-4", "addr", "show"])
    if output:
        found = parse_linux_ip_addr(output, ip)
        if found:
            return found
    output = _run(["ifconfig"])
    if output:
        return parse_macos_ifconfig(output, ip)
    return None


def resolve_broadcast(override: str | None, ip: str) -> str:
    """The broadcast address to use: flag, then interface, then 255.255.255.255."""
    if override:
        return override
    return broadcast_for(ip) or LIMITED_BROADCAST
