"""Writes python_json.json: what Python's json.dumps answers for the
tests in apoc_convert_python_json_test.go. Needs the Neo4j Python driver.

    python python_json.py > python_json.json

A value is written as [kind, content], so that JSON's own numbers and strings
don't stand between the two programs: a float as its 64 bits in hex, an integer
in decimal, bytes in hex. The generated values are not stored: the test makes
the same ones from the same seed (Generator here, pythonJSONGenerator there)
and compares the SHA-256 of each block of texts.
"""

import hashlib
import json
import math
import struct
import sys
import uuid
from importlib.metadata import version

from neo4j._codec.hydration.bolt.v1.spatial import hydrate_point
from neo4j._codec.hydration.bolt.v1.temporal import hydrate_date, hydrate_duration, hydrate_time
from neo4j._codec.hydration.bolt.v2.temporal import hydrate_datetime

SEED, BLOCKS, BLOCK = 20261225, 100, 1000


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def python_sorted(value):
    return json.dumps(value, sort_keys=True, default=str)


def bits(value):
    return struct.unpack(">Q", struct.pack(">d", value))[0]


def from_bits(value):
    return struct.unpack(">d", struct.pack(">Q", value))[0]


def tagged(value):
    match value:
        case None:
            return ["null", ""]
        case bool():
            return ["boolean", value]
        case int():
            return ["integer", str(value)]
        case float():
            return ["float", f"{bits(value):016x}"]
        case str():
            return ["string", value]
        case bytes():
            return ["bytes", value.hex()]
        case list():
            return ["list", [tagged(item) for item in value]]
        case dict():
            return ["map", {key: tagged(item) for key, item in value.items()}]
    raise TypeError(type(value))


def texts(value):
    try:
        compact = canonical(value)
    except (TypeError, ValueError):
        compact = None  # json.dumps raises: the function answers an error
    return {"canonical": compact, "sorted": python_sorted(value)}


VALUES = [
    None, True, False, 0, -1, 42, 2**53 + 1, 2**63 - 1, -(2**63), 2**63, 2**64 - 1,
    0.0, -0.0, 1.0, -1.0, 100.0, 0.1, 0.3, 2.5, 1 / 3, 123456.789, 0.001, 0.0001, 0.00012345, 9.999e-05,
    1e-05, 1.5e-05, -1.5e-07, 1e7, 12345678.9, 1e15, 1e16, 9999999999999998.0, 12345678901234567.0, 1e17, 1e21, 1e22,
    1e23, 9007199254740992.0, 1e100, 1.5e300, 5e-324, 1e-323, 2.2250738585072014e-308, sys.float_info.max,
    math.nan, math.inf, -math.inf, [1.0, math.nan],
    "", "plain", 'q"\\/', "\b\f\n\r\t", "".join(map(chr, range(0x20))), "\x7f\x80\x9f", "é ß Ω я 中 अ ע", "😀𝒳\U0010ffff",
    "\u2028\u2029\ufeff\ufffd\uffff", "<>&'",
    [], {}, [[]], [{}], {"": []}, {"a": {}}, [[[1, [2.0, [None]]]]], [1, "a", None, True, 1.5],
    {"b": 1, "a": 2, "B": 3, "ä": 4, "😀": 5, "\uffff": 6, "": 7, "aa": 8, "a\n": 9, "\u2028": 10, "é": 11, "Z": 12},
    {"n": {"y": [], "x": {}}, "l": [{"k": "v"}, {"j": -0.0}]},
    b"", b"abc", b"\x00a'\\\xff\n", b"a\"'", b"\t\r\x7f~ ", {"data": [b"'"]},
]

HOUR = 3600
# Unix seconds on both sides of zone changes and of the 32-bit seconds the
# driver's zone library knows: 1850, 1895, 1902, June 1950, January and July
# 2024, July 2037, January and July 2038, July 2050.
INSTANTS = [-3786825600, -2366755200, -2145916800, -615945600, 1704110400, 1719835200, 2130148800, 2145960000, 2161598400, 2540376000]
ZONES = ["UTC", "Europe/London", "America/New_York", "America/St_Johns", "Asia/Kathmandu", "Australia/Sydney", "Africa/Monrovia"]
OFFSETS = {"Z": 0, "+05:30": 19800, "-03:30": -12600, "+14:00": 14 * HOUR, "-00:30": -1800, "+01:00:30": HOUR + 30, "-01:00:30": -HOUR - 30}


def clock(hours, minutes, seconds, nanos):
    return ((hours * 60 + minutes) * 60 + seconds) * 10**9 + nanos


# Cypher expressions, with the value the driver makes of the fields Bolt sends.
EXPRESSIONS = [
    ("null", None),
    ("'a\"b'", 'a"b'),
    ("[1, 2.0, 'x']", [1, 2.0, "x"]),
    ("{b: 1, a: 1.0}", {"b": 1, "a": 1.0}),
    ("{f: [1.0, 0.5], i: [3, -1], m: {k: 'v'}, s: ['x']}", {"f": [1.0, 0.5], "i": [3, -1], "m": {"k": "v"}, "s": ["x"]}),
    ("{starts: [0, 5, 12], weights: [1.0, 2.5]}", {"starts": [0, 5, 12], "weights": [1.0, 2.5]}),
    ("[1.0, 1e16]", [1.0, 1e16]),
    ("date('2024-03-05')", hydrate_date(19787)),
    ("date('0001-01-01')", hydrate_date(-719162)),
    ("date('9999-12-31')", hydrate_date(2932896)),
    ("localtime('09:08')", hydrate_time(clock(9, 8, 0, 0))),
    ("localtime('23:59:59.999999999')", hydrate_time(clock(23, 59, 59, 999999999))),
    ("localdatetime('2024-03-05T09:08:07.5')", hydrate_datetime(1709629687, 500000000)),
    *((f"time('09:08:07.000000123{text}')", hydrate_time(clock(9, 8, 7, 123), offset)) for text, offset in OFFSETS.items()),
    *((f"datetime({{epochSeconds: 1709629687, nanosecond: 7, timezone: '{text}'}})", hydrate_datetime(1709629687, 7, offset)) for text, offset in OFFSETS.items()),
    *((f"datetime({{epochSeconds: {at}, timezone: '{zone}'}})", hydrate_datetime(at, 0, zone)) for zone in ZONES for at in INSTANTS),
    # The first and last instants a date-time of the driver holds.
    ("datetime({epochSeconds: -62135596800, timezone: '+01:00'})", hydrate_datetime(-62135596800, 0, HOUR)),
    ("datetime({epochSeconds: 253402300799, timezone: 'America/New_York'})", hydrate_datetime(253402300799, 0, "America/New_York")),
    ("duration({months: 14, days: 3, hours: 1, seconds: 5, nanoseconds: 7})", hydrate_duration(14, 3, 3605, 7)),
    ("duration('PT0S')", hydrate_duration(0, 0, 0, 0)),
    ("duration('-PT1.5S')", hydrate_duration(0, 0, -2, 500000000)),
    ("duration('-PT0.5S')", hydrate_duration(0, 0, -1, 500000000)),
    ("duration({seconds: 2, nanoseconds: -1})", hydrate_duration(0, 0, 2, -1)),
    ("duration({seconds: -1, nanoseconds: 1})", hydrate_duration(0, 0, -1, 1)),
    ("duration('-P1Y2DT3H')", hydrate_duration(-12, -2, -3 * HOUR, 0)),
    ("datetime({epochSeconds: 1719835200, timezone: '-03:30'})", hydrate_datetime(1719835200, 0, -12600)),
    ("point({x: 1, y: 2})", hydrate_point(7203, 1.0, 2.0)),
    ("point({x: 1, y: -2.5})", hydrate_point(7203, 1.0, -2.5)),
    ("point({x: 1, y: 2, z: 1e16})", hydrate_point(9157, 1.0, 2.0, 1e16)),
    ("point({longitude: 12.5, latitude: 0.00001})", hydrate_point(4326, 12.5, 0.00001)),
    ("{d: [date('2024-03-05')], p: point({x: 1, y: 2})}", {"d": [hydrate_date(19787)], "p": hydrate_point(7203, 1.0, 2.0)}),
]


# Cypher expressions the driver raises an error for when it reads the value.
UNREADABLE = [
    ("date('+10000-01-01')", hydrate_date, 2932897),
    ("date('-0005-01-01')", hydrate_date, -721354),
    ("localdatetime('+10000-01-01T00:00')", hydrate_datetime, 253402300800, 0),
    ("datetime({epochSeconds: 253402300799, timezone: '+01:00'})", hydrate_datetime, 253402300799, 0, HOUR),
    ("datetime({epochSeconds: -62135596800, timezone: '-01:00'})", hydrate_datetime, -62135596800, 0, -HOUR),
    ("datetime({epochSeconds: 1719835200, timezone: 'GMT+01:00'})", hydrate_datetime, 1719835200, 0, "GMT+01:00"),
    ("datetime({epochSeconds: 1719835200, timezone: 'UTC+05:30'})", hydrate_datetime, 1719835200, 0, "UTC+05:30"),
    ("datetime({epochSeconds: 1719835200, timezone: 'UT-03:30'})", hydrate_datetime, 1719835200, 0, "UT-03:30"),
]


def unreadable():
    for cypher, hydrate, *fields in UNREADABLE:
        try:
            raise SystemExit(f"{cypher} has a text: {hydrate(*fields)}")
        except (ValueError, OverflowError, KeyError):  # pytz's UnknownTimeZoneError is a KeyError
            yield cypher


def hashes():
    """A payload digest, a name-based ID and a fingerprint, made in Python."""
    payload = {"kind": "note", "tags": ["é", 2], "score": 0.5}
    parts = ["record", 3, "é"]
    name = "example:record:" + canonical(parts)
    summary = {"b": [1, 2], "a": "é"}
    outer = canonical([python_sorted(summary)])
    return {
        "payload": tagged(payload), "payload_sha256": hashlib.sha256(canonical(payload).encode()).hexdigest(),
        "parts": tagged(parts), "id": str(uuid.uuid5(uuid.NAMESPACE_URL, name)),
        "summary": tagged(summary), "fingerprint": str(uuid.uuid5(uuid.NAMESPACE_URL, "example:summary-input:" + outer)),
    }


class Generator:
    """SplitMix64 and the values drawn from it."""

    def __init__(self, seed):
        self.state = seed

    def next(self):
        self.state = (self.state + 0x9E3779B97F4A7C15) % 2**64
        z = self.state
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9 % 2**64
        z = (z ^ (z >> 27)) * 0x94D049BB133111EB % 2**64
        return z ^ (z >> 31)

    def below(self, limit):
        return self.next() % limit

    def integer(self):
        value = self.next()
        value -= 2**64 if value >= 2**63 else 0
        return value >> self.below(64)

    def number(self):
        match self.below(4):
            case 0:  # any bits
                value = from_bits(self.next())
                return value if math.isfinite(value) else 0.5
            case 1:  # a power of two, where shortest digits are hardest
                return from_bits(self.below(2047) << 52)
            case 2:  # whole
                return float(self.integer())
        return float(self.integer()) / float(10 ** self.below(20))

    def character(self):
        match self.below(6):
            case 0:
                return chr(self.below(0x20))
            case 1:
                return chr(0x7F + self.below(0x781))
            case 2:
                point = 0x800 + self.below(0xF000)
                return chr(point if point < 0xD800 else point + 0x800)
            case 3:
                return chr(0x10000 + self.below(0x100000))
        return chr(0x20 + self.below(0x5F))

    def string(self):
        return "".join([self.character() for _ in range(self.below(12))])

    def value(self, depth):
        kind = self.below(12 if depth < 4 else 8)
        match kind:
            case 0:
                return None
            case 1:
                return self.below(2) == 1
            case 2 | 3:
                return self.integer()
            case 4 | 5:
                return self.number()
            case 6 | 7:
                return self.string()
            case 8 | 9:
                return [self.value(depth + 1) for _ in range(self.below(6))]
        entries = {}
        for _ in range(self.below(6)):
            key = self.string()
            entries[key] = self.value(depth + 1)
        return entries


def digest(lines):
    return hashlib.sha256("".join(line + "\n" for line in lines).encode()).hexdigest()


def generated():
    generator = Generator(SEED)
    blocks = []
    for _ in range(BLOCKS):
        values = [generator.value(0) for _ in range(BLOCK)]
        blocks.append([digest(map(canonical, values)), digest(map(python_sorted, values))])
    return blocks


def powers():
    """Every power of two and ten in the range of a float, and its neighbours."""
    exact = [from_bits(1 << shift) for shift in range(52)] + [from_bits(exponent << 52) for exponent in range(1, 2047)]
    exact += [float(f"1e{exponent}") for exponent in range(-323, 309)]
    values = [near for value in exact for near in (math.nextafter(value, 0), value, math.nextafter(value, math.inf)) if math.isfinite(near)]
    return digest(map(canonical, values))


output = {
    "python": sys.version.split()[0], "neo4j": version("neo4j"), "pytz": version("pytz"),
    "values": [{"value": tagged(value), **texts(value)} for value in VALUES],
    "expressions": [{"cypher": cypher, **texts(value)} for cypher, value in EXPRESSIONS],
    "unreadable": list(unreadable()),
    "hashes": hashes(),
    "powers": powers(),
    "generated": {"seed": SEED, "block": BLOCK, "digests": generated()},
}
sys.stdout.reconfigure(newline="\n")
print("{")
for index, (key, value) in enumerate(output.items()):
    comma = "," if index < len(output) - 1 else ""
    if isinstance(value, list):
        rows = ",\n".join("    " + json.dumps(row) for row in value)
        print(f"  {json.dumps(key)}: [\n{rows}\n  ]{comma}")
    else:
        print(f"  {json.dumps(key)}: {json.dumps(value)}{comma}")
print("}")
