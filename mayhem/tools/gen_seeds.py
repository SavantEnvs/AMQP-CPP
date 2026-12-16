#!/usr/bin/env python3
"""Regenerate the committed seed corpora under mayhem/<target>/testsuite/.

Seeds are AMQP 0-9-1 broker frames (type, channel, size, payload, 0xCE) built from the protocol
spec; run from the repo root: python3 mayhem/tools/gen_seeds.py
"""
import os
import struct

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def u8(v): return struct.pack(">B", v)
def u16(v): return struct.pack(">H", v)
def u32(v): return struct.pack(">I", v)
def u64(v): return struct.pack(">Q", v)
def sstr(s): s = s.encode() if isinstance(s, str) else s; return u8(len(s)) + s
def lstr(s): s = s.encode() if isinstance(s, str) else s; return u32(len(s)) + s


def table(entries):
    body = b"".join(sstr(k) + v for k, v in entries)
    return u32(len(body)) + body


def array(values):
    body = b"".join(values)
    return u32(len(body)) + body


def frame(ftype, ch, payload): return u8(ftype) + u16(ch) + u32(len(payload)) + payload + b"\xce"
def method(ch, cls, mth, args=b""): return frame(1, ch, u16(cls) + u16(mth) + args)


def header(ch, size, props_flags=b"\x00\x00", props=b""):
    return frame(2, ch, u16(60) + u16(0) + u64(size) + props_flags + props)


def body(ch, data): return frame(3, ch, data)


RICH_TABLE = table([
    ("bool", b"t" + u8(1)), ("i8", b"b" + u8(0xff)), ("u8", b"B" + u8(7)), ("i16", b"U" + u16(0x8000)),
    ("u16", b"u" + u16(65535)), ("i32", b"I" + u32(0xfffffffe)), ("u32", b"i" + u32(42)),
    ("i64", b"L" + u64(1 << 63)), ("u64", b"l" + u64(12345678901234)), ("flt", b"f" + struct.pack(">f", 1.5)),
    ("dbl", b"d" + struct.pack(">d", -2.25)), ("dec", b"D" + u8(2) + u32(31415)), ("ss", b"s" + sstr("short")),
    ("ls", b"S" + lstr("a long string")), ("bin", b"x" + lstr(b"\x00\x01\x02")),
    ("arr", b"A" + array([b"I" + u32(1), b"S" + lstr("two"), b"t" + u8(0), b"V"])),
    ("ts", b"T" + u64(1700000000)), ("nested", b"F" + table([("k", b"s" + sstr("v"))])), ("void", b"V"),
])

START = method(0, 10, 10, u8(0) + u8(9) + table([
    ("product", b"S" + lstr("RabbitMQ")),
    ("capabilities", b"F" + table([("publisher_confirms", b"t" + u8(1)), ("consumer_cancel_notify", b"t" + u8(1))])),
]) + lstr("PLAIN") + lstr("en_US"))
START_MIN = method(0, 10, 10, u8(0) + u8(9) + u32(0) + lstr("PLAIN") + lstr("en_US"))
TUNE = method(0, 10, 30, u16(0) + u32(4096) + u16(0))
OPEN_OK = method(0, 10, 41, sstr(""))
CH_OPEN_OK = method(1, 20, 11, lstr(""))
HANDSHAKE_MIN = START_MIN + TUNE + OPEN_OK + CH_OPEN_OK
HANDSHAKE = START + TUNE + OPEN_OK + CH_OPEN_OK

PROPS_FLAGS = b"\xb0\x80"  # content-type, headers, delivery-mode | message-id
PROPS = sstr("text/plain") + RICH_TABLE + u8(2) + sstr("msg-1")


def message(ch, data, flags=PROPS_FLAGS, props=PROPS):
    return header(ch, len(data), flags, props) + body(ch, data)


EXCHANGE_OK = method(1, 40, 11)
QUEUE_OK = method(1, 50, 11, sstr("q") + u32(3) + u32(1))
BIND_OK = method(1, 50, 21)
QOS_OK = method(1, 60, 11)
CONSUME_OK = method(1, 60, 21, sstr("ctag"))
CONFIRM_OK = method(1, 85, 11)
DELIVER = method(1, 60, 60, sstr("ctag") + u64(1) + u8(0) + sstr("ex") + sstr("rk")) + message(1, b"hello world")
DELIVER_SPLIT = (method(1, 60, 60, sstr("ctag") + u64(2) + u8(1) + sstr("ex") + sstr("rk"))
                 + header(1, 10) + body(1, b"01234") + body(1, b"56789"))
GET_OK = method(1, 60, 71, u64(3) + u8(0) + sstr("ex") + sstr("rk") + u32(0)) + message(1, b"got")
GET_EMPTY = method(1, 60, 72, sstr(""))
RETURN = method(1, 60, 50, u16(312) + sstr("NO_ROUTE") + sstr("ex") + sstr("rk")) + message(1, b"bounced")
ACK = method(1, 60, 80, u64(1) + u8(0))
ACK_MULTI = method(1, 60, 80, u64(5) + u8(1))
NACK = method(1, 60, 120, u64(2) + u8(2))
NACK_MULTI = method(1, 60, 120, u64(8) + u8(3))
DELETE_OK = method(1, 50, 41, u32(0))
CANCEL = method(1, 60, 30, sstr("ctag") + u8(0))
FLOW = method(1, 20, 20, u8(0))
CH_CLOSE = method(1, 20, 40, u16(404) + sstr("NOT_FOUND") + u16(50) + u16(10))
CONN_CLOSE = method(0, 10, 50, u16(320) + sstr("CONNECTION_FORCED") + u16(0) + u16(0))
BLOCKED = method(0, 10, 60, sstr("low memory"))
UNBLOCKED = method(0, 10, 61)
HEARTBEAT = frame(8, 0, b"")

CONNECTION_SEEDS = {
    "handshake_min": HANDSHAKE_MIN,
    "handshake_props": HANDSHAKE,
    "consume_deliver": HANDSHAKE + EXCHANGE_OK + QUEUE_OK + BIND_OK + QOS_OK + CONSUME_OK + DELIVER + DELIVER_SPLIT,
    "get": HANDSHAKE_MIN + EXCHANGE_OK + QUEUE_OK + BIND_OK + QOS_OK + CONSUME_OK + GET_OK + GET_EMPTY,
    "confirms": HANDSHAKE_MIN + EXCHANGE_OK + QUEUE_OK + BIND_OK + QOS_OK + CONSUME_OK + GET_EMPTY + CONFIRM_OK + RETURN + ACK + NACK_MULTI + DELETE_OK,
    "close": HANDSHAKE_MIN + HEARTBEAT + BLOCKED + UNBLOCKED + FLOW + CANCEL + CH_CLOSE + CONN_CLOSE,
}

RELIABLE_SEEDS = {
    "acks": CONFIRM_OK + ACK + ACK_MULTI + method(1, 60, 80, u64(30) + u8(1)),
    "nacks": CONFIRM_OK + NACK + NACK_MULTI + method(1, 60, 120, u64(40) + u8(1)),
    "mixed": CONFIRM_OK + ACK + NACK + RETURN + DELIVER + ACK_MULTI + NACK_MULTI,
    "close": CONFIRM_OK + ACK + CH_CLOSE,
    "connclose": CONFIRM_OK + ACK_MULTI + CONN_CLOSE,
}

TABLE_SEEDS = {
    "rich": RICH_TABLE,
    "empty": u32(0),
    "nested": table([("t", b"F" + RICH_TABLE), ("a", b"A" + array([b"F" + RICH_TABLE, b"A" + array([b"b" + u8(1)])]))]),
}

ADDRESS_SEEDS = {
    "full": b"amqps://user:secret@broker.example:5671/vhost?heartbeat=30&connection_timeout=5",
    "plain": b"amqp://localhost/",
    "nologin": b"amqp://10.0.0.1:5673",
    "options": b"amqp://u@h/?a=1&c=&d=4",
}


def write(target, seeds):
    d = os.path.join(ROOT, target, "testsuite")
    os.makedirs(d, exist_ok=True)
    for name, data in seeds.items():
        with open(os.path.join(d, name), "wb") as f:
            f.write(data)


if __name__ == "__main__":
    write("fuzz_connection", CONNECTION_SEEDS)
    write("fuzz_reliable", RELIABLE_SEEDS)
    write("fuzz_table", TABLE_SEEDS)
    write("fuzz_address", ADDRESS_SEEDS)
