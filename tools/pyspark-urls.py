# Records how PySpark's DefaultChannelBuilder reads a corpus of sc://
# connection strings (#110): the host, port, TLS choice, token, user id,
# session id, user agent check and metadata it would send, or the error it
# raises. tests/testthat/test-url.R compares parse_spark_url() with each
# row, and lists the differences that are deliberate. Run with
# pyspark-client 4.2.1 (the descriptor pin) in a virtual environment; the
# client needs SPARK_HOME to be set, to any directory:
#
#   python3 -m venv /tmp/pyspark && /tmp/pyspark/bin/pip install \
#     "pyspark-client==4.2.1" "pandas<3" pyarrow
#   SPARK_HOME=/tmp /tmp/pyspark/bin/python tools/pyspark-urls.py \
#     > tests/testthat/fixtures/url/pyspark-urls.csv
#
# Every text field is percent-encoded (quote(safe="")), so that any byte
# survives the CSV; NA is a value PySpark gives as None.
import csv
import os
import platform
import sys
import urllib.parse

for var in ("SPARK_CONNECT_AUTHENTICATE_TOKEN", "SPARK_CONNECT_USER_AGENT"):
    os.environ.pop(var, None)

import pyspark  # noqa: E402
from pyspark.sql.connect.client.core import DefaultChannelBuilder  # noqa: E402

uuid = "0b3e1c3a-8a0b-4e0b-9a8c-1f2d3e4f5a6b"
hosts = [
    "h", "localhost", "H.Example.COM", "127.0.0.1", "[::1]", "[0:0::1]", "[1:2::3]",
    "u@h", "u:p@h", "u:p;w@h", "u:p@w@h", "@h", "u:p%40w@h", "", "h;a=1", "b\u00fccher.example",
    "[fe80::1%25eth0]", "h_x", "h!x", "h%41", "[::1", "[abc]", "[::1]x", "h:1:2",
]
ports = [
    "", ":", ":0", ":1", ":443", ":15002", ":65534", ":65535", ":65536", ":00015002",
    ":99999999999999999999", ":x", ":-1", ":1.5", ": 1", ":\u0661",
]
tails = [
    "", "/", "/;", "?x=1", "#f", "/?x;token=t", "/#;token=t", "?x#y",
    "/path", "/x;a=1", "/;a=1/b", "/;token=a/b", "//;a=1", "/;a=1?x=1", "/;a=1#f",
    "/;token=t", "/;token=", "/;use_ssl=true", "/;use_ssl=TRUE;token=t", "/;use_ssl=false;token=t",
    "/;use_ssl=yes", "/;token=t;use_ssl=true",
    "/;a=1;", "/;;a=1", "/;k=a=", "/;k=a==", "/;k==", "/;token=abc=", "/;token=abc%3D", "/;=v", "/;k=",
    "/;a", "/;Token=t", "/;TOKEN=t;token=u", "/;user_id=a%20b", "/;user_id=zo%C3%AB",
    "/;user_id=zo\u00eb", "/;user_id=", "/;x-a=1%3B2", "/;x-a=%zz", "/;x-a=a%2", "/;x-a=%00",
    "/;x-a=%E9", "/;x-a=%2F", "/;x-a=+", "/;x-a=1;x-a=2", "/;x-a=1;X-A=2", "/;x%41=1",
    "/;session_id=" + uuid, "/;session_id=" + uuid.upper(),
    "/;session_id=" + uuid.replace("-", ""), "/;session_id={" + uuid + "}",
    "/;session_id=urn:uuid:" + uuid, "/;session_id=not-a-uuid",
    "/;session_id=0b3e1c3a-8a0b-1e0b-9a8c-1f2d3e4f5a6b",
    "/;grpc_max_message_size=1024", "/;grpc_keepalive_enabled=false",
    "/;x-databricks-cluster-id=c1;user_agent=app", "/;authorization=Bearer%20x",
    "/;token=a%20b", "/;token=%20a", "/;token=a%0A", "/;token=%C3%A9",
]
urls = []
for h in hosts:
    urls.append("sc://" + h)
    urls.append("sc://" + h + ":15003/;token=t")
for p in ports:
    urls.append("sc://h" + p)
    urls.append("sc://[::1]" + p + "/")
for t in tails:
    urls.append("sc://h" + t)
    urls.append("sc://localhost:15002" + t)
urls += [
    "http://h", "sc:/h", "SC://h", "sc:h", "sc://",
    "sc://u:p@[::1]:15003/;token=t;user_id=me;x-a=1",
]
# The user agent limit: 2048 characters after quote(), which keeps '/'
# and counts a non-ASCII character as the length of its UTF-8 escapes.
for unit, cost in (("a", 1), ("%2F", 1), ("%C3%A9", 6), ("%20", 3), ("%E2%82%AC", 9)):
    for total in (2047, 2048, 2049):
        n, rest = divmod(total, cost)
        urls.append("sc://h/;user_agent=" + unit * n + "a" * rest)


def q(v):
    return "NA" if v is None else urllib.parse.quote(str(v), safe="")


out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow([
    "url", "error", "host", "port", "secure", "use_ssl", "token", "user_id",
    "session_id", "user_agent_ok", "metadata", "pyspark", "python",
])
for url in urls:
    row = {"url": q(url)}
    try:
        b = DefaultChannelBuilder(url)
    except Exception as e:
        row["error"] = q(type(e).__name__ + ": " + str(e))
    else:
        row["error"] = ""
        row["host"] = q(b.host)
        row["port"] = b.endpoint.rsplit(":", 1)[1]
        row["secure"] = str(b.secure).upper()
        row["use_ssl"] = str(b.use_ssl).upper()
        row["token"] = q(b.token)
        row["user_id"] = q(b.userId)
        try:
            row["session_id"] = q(b.session_id)
        except Exception as e:
            row["session_id"] = "ERROR"
        try:
            b.userAgent
            row["user_agent_ok"] = "TRUE"
        except Exception:
            row["user_agent_ok"] = "FALSE"
        row["metadata"] = "&".join(q(k) + "=" + q(v) for k, v in b.metadata())
    row["pyspark"] = pyspark.__version__
    row["python"] = platform.python_version()
    out.writerow([row.get(c, "") for c in [
        "url", "error", "host", "port", "secure", "use_ssl", "token", "user_id",
        "session_id", "user_agent_ok", "metadata", "pyspark", "python",
    ]])
