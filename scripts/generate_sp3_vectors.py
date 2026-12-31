#!/usr/bin/env python3
"""Independent fixed-layout SP3 corpus producer; imports no runtime codec."""
import argparse
import hashlib
import json
from pathlib import Path
import struct

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "native/tests/contracts/frame_cases.json"
OUTPUT = ROOT / "native/tests/contracts/frames.json"


def encode(row):
    context = bytes.fromhex(row.get("context_hex", "01" * 48))
    namespace = bytes.fromhex(row.get("namespace_hex", "01" * 16))
    session = bytes.fromhex(row.get("session_hex", "02" * 16))
    incarnation = bytes.fromhex(row.get("incarnation_hex", "03" * 16))
    assert len(context) == 48 and all(len(value) == 16 for value in [namespace, session, incarnation])
    prefix = struct.pack(
        ">BBBBQQQ16s16s16sI48s", row.get("major", 3), row["kind"], row["role"],
        row.get("minor", 0), row["request"], row["epoch"], row["generation"],
        namespace, session, incarnation, row.get("reserved", 0), context,
    )
    assert len(prefix) == 128
    return prefix + bytes.fromhex(row["payload_hex"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    raw = SOURCE.read_bytes()
    source = json.loads(raw)
    assert source["protocol"] == [3, 0]
    assert len({row["id"] for row in source["cases"]}) == len(source["cases"])
    golden = {}
    payloads = {
        "ping": (1, b"{}"),
        "credit": (7, struct.pack(">BQI", 2, 42, 65536)),
        "output": (7, struct.pack(">BQ", 2, 42) + bytes([0, 255])),
        "ack": (7, struct.pack(">BQ", 2, 44)),
    }
    for name, (request, payload) in payloads.items():
        role = int(name != "ping")
        golden[name] = encode({"kind": source["transactions"]["kinds"][name],
            "role": role, "request": request, "epoch": 9, "generation": role,
            "payload_hex": payload.hex()}).hex()
    output = {
        "schema": 2, "protocol": [3, 0], "generation": source["generation"],
        "record": source["record"], "header_bytes": 128,
        "producer": "scripts/generate_sp3_vectors.py",
        "inputs_sha256": hashlib.sha256(raw).hexdigest(), "golden": golden,
        "transactions": source["transactions"],
        "frames": [{"id": row["id"], "hex": encode(row).hex(),
            "zero_bytes": row["zero_bytes"], "accept": row["accept"]} for row in source["cases"]],
        "starts": source["starts"], "receipts": source["receipts"],
    }
    expected = (json.dumps(output, indent=2) + "\n").encode()
    if args.check:
        if OUTPUT.read_bytes() != expected:
            raise SystemExit("SP3 corpus differs; regenerate with the maintained producer")
    else:
        OUTPUT.write_bytes(expected)
    print(json.dumps({"schema": "sub.sp3-vector-generation/1", "frames": len(output["frames"]),
        "output_sha256": hashlib.sha256(expected).hexdigest(), "check": args.check}))


if __name__ == "__main__":
    main()
