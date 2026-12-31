"""Finite native-command witness: independent process, EOF and exit barriers."""
from __future__ import annotations

import os
import socket
import sys


def main() -> None:
    if len(sys.argv) != 4 or sys.version_info[:2] != (3, 13):
        raise SystemExit(64)
    address, port, token = sys.argv[1:]
    if address != "127.0.0.1" or len(token) != 32:
        raise SystemExit(64)
    with socket.create_connection((address, int(port)), timeout=5) as control:
        control.settimeout(10)
        control.sendall(token.encode("ascii"))
        sys.stdout.buffer.write(b"original output\n")
        sys.stdout.buffer.flush()
        if control.recv(1) != b"e":
            raise SystemExit(65)
        # External commands have stderr joined to stdout. Both original child
        # writers must close before this is an actual output-EOF witness.
        os.close(1)
        os.close(2)
        control.sendall(b"eof")
        if control.recv(1) != b"x":
            raise SystemExit(66)


if __name__ == "__main__":
    main()
