"""Golden frames of the rkv client protocol (docs/protocol.md).

An encoder written from the spec, independent of the Rust code, writes
docs/protocol-vectors.json. The Rust test
`replicated::command::tests::golden_protocol_vectors` checks that Rust encodes and
decodes every frame the same way, so a client in another language that
matches these vectors speaks the protocol.

usage: python3 scripts/protocol_vectors.py [--check]
"""

import json
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "docs" / "protocol-vectors.json"

TAG_REQUEST, TAG_RESPONSE, TAG_HELLO = 2, 3, 4


def varint(v: int) -> bytes:
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def blob(b: bytes) -> bytes:
    return varint(len(b)) + b


def frame(tag: int, payload: bytes) -> bytes:
    return (len(payload) + 1).to_bytes(4, "little") + bytes([tag]) + payload


def session(s):
    return b"" if s is None else varint(s[0]) + varint(s[1])


def request(rid: int, kind: str, f: dict, sess=None) -> bytes:
    b = varint(rid)
    if kind == "put":
        b += b"\x01" + blob(f["key"]) + blob(f["value"])
    elif kind == "delete":
        b += b"\x02" + blob(f["key"])
    elif kind == "get":
        b += b"\x03" + blob(f["key"])
    elif kind == "scan":
        b += b"\x04" + blob(f["start"]) + blob(f["end"]) + varint(f["limit"])
    else:
        raise ValueError(kind)
    return frame(TAG_REQUEST, b + session(sess))


def response(rid: int, body: str, f: dict) -> bytes:
    b = varint(rid)
    if body == "ok":
        b += b"\x00"
    elif body == "value":
        b += b"\x01" if f["value"] is None else b"\x02" + blob(f["value"])
    elif body == "kvs":
        b += b"\x03" + varint(len(f["kvs"]))
        for k, v in f["kvs"]:
            b += blob(k) + blob(v)
    elif body == "not_leader":
        b += b"\x04" + blob((f["hint"] or "").encode())
    elif body == "timeout":
        b += b"\x05"
    elif body == "overloaded":
        b += b"\x0c"
    elif body == "error":
        b += b"\x06" + blob(f["message"].encode())
    elif body == "wrong_shard":
        b += b"\x07" + varint(f["shard"]) + blob(f["start"]) + blob(f["end"])
        b += varint(len(f["addrs"])) + b"".join(blob(a.encode()) for a in f["addrs"])
    elif body == "frozen":
        b += b"\x09" + varint(f["into"])
    else:
        raise ValueError(body)
    return frame(TAG_RESPONSE, b)


def hello(cluster: int) -> bytes:
    return frame(TAG_HELLO, varint(cluster))


BIG = bytes(range(256)) * 2  # 512 bytes: a two-byte length varint


def cases():
    """(name, direction, fields for a reader, frame bytes)."""
    yield "hello, no cluster id", "either", {"cluster": 0}, hello(0)
    yield (
        "hello, cluster id",
        "either",
        {"cluster": 0xFEED_F00D_DEAD_BEEF},
        hello(0xFEED_F00D_DEAD_BEEF),
    )
    yield "get", "request", {"id": 1, "key": b"k"}, request(1, "get", {"key": b"k"})
    yield (
        "get, id needing two varint bytes",
        "request",
        {"id": 300, "key": b"user/7"},
        request(300, "get", {"key": b"user/7"}),
    )
    yield (
        "put, no session",
        "request",
        {"id": 2, "key": b"a", "value": b"1"},
        request(2, "put", {"key": b"a", "value": b"1"}),
    )
    yield (
        "put with a session",
        "request",
        {"id": 3, "key": b"a", "value": b"2", "session": [0xABCDEF, 7]},
        request(3, "put", {"key": b"a", "value": b"2"}, (0xABCDEF, 7)),
    )
    yield (
        "put, 512-byte value",
        "request",
        {"id": 4, "key": b"big", "value": BIG, "session": [1, 1]},
        request(4, "put", {"key": b"big", "value": BIG}, (1, 1)),
    )
    yield (
        "delete with a session",
        "request",
        {"id": 5, "key": b"a", "session": [0xABCDEF, 8]},
        request(5, "delete", {"key": b"a"}, (0xABCDEF, 8)),
    )
    yield (
        "scan, bounded",
        "request",
        {"id": 6, "start": b"a", "end": b"m", "limit": 100},
        request(6, "scan", {"start": b"a", "end": b"m", "limit": 100}),
    )
    yield (
        "scan, unbounded end",
        "request",
        {"id": 7, "start": b"", "end": b"", "limit": 1000},
        request(7, "scan", {"start": b"", "end": b"", "limit": 1000}),
    )
    yield "ok", "response", {"id": 3}, response(3, "ok", {})
    yield (
        "value, missing",
        "response",
        {"id": 1, "value": None},
        response(1, "value", {"value": None}),
    )
    yield (
        "value, present",
        "response",
        {"id": 1, "value": b"v1"},
        response(1, "value", {"value": b"v1"}),
    )
    yield (
        "value, empty",
        "response",
        {"id": 1, "value": b""},
        response(1, "value", {"value": b""}),
    )
    yield (
        "kvs",
        "response",
        {"id": 6, "kvs": [[b"a", b"1"], [b"b", b""]]},
        response(6, "kvs", {"kvs": [(b"a", b"1"), (b"b", b"")]}),
    )
    yield (
        "not leader, with hint",
        "response",
        {"id": 2, "hint": "127.0.0.1:7200"},
        response(2, "not_leader", {"hint": "127.0.0.1:7200"}),
    )
    yield (
        "not leader, no hint",
        "response",
        {"id": 2, "hint": None},
        response(2, "not_leader", {"hint": None}),
    )
    yield "timeout", "response", {"id": 2}, response(2, "timeout", {})
    yield "overloaded", "response", {"id": 2}, response(2, "overloaded", {})
    yield (
        "error",
        "response",
        {"id": 2, "message": "an example error"},
        response(2, "error", {"message": "an example error"}),
    )
    yield (
        "wrong shard",
        "response",
        {
            "id": 1,
            "shard": 1,
            "start": b"m",
            "end": b"",
            "addrs": ["127.0.0.1:7101", "127.0.0.1:7201"],
        },
        response(
            1,
            "wrong_shard",
            {
                "shard": 1,
                "start": b"m",
                "end": b"",
                "addrs": ["127.0.0.1:7101", "127.0.0.1:7201"],
            },
        ),
    )
    yield "frozen", "response", {"id": 1, "into": 0}, response(1, "frozen", {"into": 0})


def jsonable(v):
    if isinstance(v, bytes):
        return {"hex": v.hex()}
    if isinstance(v, list):
        return [jsonable(x) for x in v]
    if isinstance(v, dict):
        return {k: jsonable(x) for k, x in v.items()}
    return v


def render() -> str:
    doc = {
        "about": "Golden frames of the rkv client protocol; see docs/protocol.md. "
        "Generated by scripts/protocol_vectors.py, checked against the Rust "
        "encoder by replicated::command::tests::golden_protocol_vectors. "
        'Byte strings are {"hex": ...}.',
        "frames": [
            {"name": n, "direction": d, "fields": jsonable(f), "frame_hex": b.hex()}
            for n, d, f, b in cases()
        ],
    }
    return json.dumps(doc, indent=1) + "\n"


if __name__ == "__main__":
    text = render()
    if "--check" in sys.argv:
        if OUT.read_text() != text:
            sys.exit(f"{OUT} is stale: run python3 scripts/protocol_vectors.py")
        print(f"{OUT.name}: up to date")
    else:
        OUT.write_text(text)
        print(f"wrote {OUT} ({len(list(cases()))} frames)")
