#!/usr/bin/env python3
"""Check the fixed loopback ports of lab servers before a server starts.

Linux takes the local port of an outgoing connection from net.ipv4.ip_local_port_range.
A fixed server port inside that range can be held by a short-lived client connection
while the server is stopped, and the server then fails to start with "Address already
in use". Lab servers therefore listen only on ports outside the range. Each lab script
checks the ports of the servers it is about to create or start and stops with BLOCKED
when a port lies in the range or another socket holds it.

Exit status: 0 when every port can be used, 2 otherwise.
"""

import argparse
import socket
import sys
from pathlib import Path


EPHEMERAL_RANGE = Path("/proc/sys/net/ipv4/ip_local_port_range")


def ephemeral_range(path=EPHEMERAL_RANGE):
    try:
        low, high = map(int, Path(path).read_text(encoding="ascii").split())
    except (OSError, ValueError) as error:
        raise RuntimeError("BLOCKED: cannot read the Linux ephemeral port range") from error
    return low, high


def check_ports(ports, free=True, port_range=None):
    """Raise RuntimeError("BLOCKED: ...") unless every port can serve a lab server."""
    ports = sorted(set(ports))
    for port in ports:
        if not 1024 <= port <= 65535:
            raise RuntimeError(f"BLOCKED: invalid lab port {port}")
    low, high = port_range or ephemeral_range()
    for port in ports:
        if low <= port <= high:
            raise RuntimeError(f"BLOCKED: lab port {port} lies in the Linux ephemeral port range {low}-{high}")
    if free:
        for port in ports:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
                # PostgreSQL binds with SO_REUSEADDR as well, so a closed connection in
                # TIME_WAIT does not block the port, but any open socket on it does.
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    listener.bind(("127.0.0.1", port))
                except OSError as error:
                    raise RuntimeError(
                        f"BLOCKED: loopback port {port} is unavailable: {error.strerror}") from error
    checked = "outside the range" if not free else "free and outside the range"
    print(f"Checked loopback ports {', '.join(map(str, ports))}: {checked} {low}-{high}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--range-only", action="store_true",
                        help="check only that the ports lie outside the ephemeral range")
    parser.add_argument("ports", nargs="+", type=int)
    args = parser.parse_args(argv)
    try:
        check_ports(args.ports, free=not args.range_only)
    except RuntimeError as error:
        print(f"loopback_ports: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
