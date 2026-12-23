# Writes the text zuspark should send for a sample of doubles (#104), from
# Python's repr(), which is the shortest text that reads back as the
# double (David Gay's algorithm, exact). zuspark sends at least 15
# significant digits and never an exponent, so the expected text is repr's
# digits (or 15, where repr has fewer) written out in full, and an integer
# of that many digits or more is its exact value, as sprintf("%.0f")
# prints it. Each text is checked to read back as its double. tests/testthat/test-session.R
# compares number_text() with each row. Run with any Python 3:
#
#   python3 tools/python-numbers.py > tests/testthat/fixtures/numbers/shortest.csv
#
# Each row is the double's IEEE 754 bits, most significant byte first, and
# the text.
import csv
import math
import random
import struct
import sys
from decimal import Decimal


def bits(v):
    return struct.pack(">d", v).hex()


def expected(v):
    if v == 0:
        return "-0" if math.copysign(1.0, v) < 0 else "0"
    sign = "-" if v < 0 else ""
    digits = len(Decimal(repr(abs(v))).normalize().as_tuple().digits)
    nd = max(15, digits)
    # repr's digits, or, where it has fewer than 15, the rounding to 15:
    # the same digits padded with zeros, except for subnormals.
    d = Decimal("%.*e" % (nd - 1, abs(v)))
    if d.adjusted() >= nd - 1:
        text = "%.0f" % abs(v)
    else:
        text = format(d, "f")
        if "." in text:
            text = text.rstrip("0").rstrip(".")
    assert float(text) == abs(v), (v, text)
    return sign + text


random.seed(104)
values = [
    0.25, 0.1, 0.1 + 0.2, 1 / 3, 1e15 + 0.5, 1e15, 1e5, 2e8, 2.0**53 + 2,
    2.0**-1074, 2.0**-1022, 2.0**-1022 - 2.0**-1074, sys.float_info.max,
    2.0**60, 1e23, 1e22, 1e16, 9007199254740993.0, 123456789.123, 1e-7,
    5e-324, 0.5, 2.0**-52, 1 + 2.0**-52, 1e-300, 1e300, -1e-21, -0.0, 0.0,
]
# Moderate magnitudes, as settings and parameters have.
for _ in range(800):
    values.append(random.gauss(0, 1) * 10 ** random.uniform(-20, 20))
# Every exponent, from random bit patterns.
while len(values) < 1029:
    v = struct.unpack(">d", random.getrandbits(64).to_bytes(8, "big"))[0]
    if math.isfinite(v):
        values.append(v)

out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["bits", "text"])
for v in values:
    out.writerow([bits(v), expected(v)])
