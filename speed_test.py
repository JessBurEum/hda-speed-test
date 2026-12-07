"""HDA download speed test for the DestinE Data Lake, as one standalone script for any Linux machine
with Python 3.10 or later and nothing to install (standard library only). For each item it asks
each Data Lake site's download host (`hda-download.<site>.data.destination-earth.eu`) in turn and
measures: the time to the response headers, up to 256 MiB or 20 s read after the first byte (then
the connection is dropped), the steady rate after a 1 s warm-up, and the TCP connection as the
kernel sees it (`TCP_INFO`).

Run on the VM (the token is never printed or written):
  export CLIENT_ID=... SECRET_KEY=...       # an HDA API client, or
  export HDA_TOKEN=...                      # any DEDL access token (not renewed)
  python3 speed_test.py                     # the items in config.json, else the default item
  python3 speed_test.py --site central --site eumetsat --rounds 3 --pause 10 --output-dir results
  python3 speed_test.py --url https://hda-download.central.data.destination-earth.eu/data/...
See README.md next to this script.
"""

# Runs on Python 3.10 too, so `datetime.timezone.utc`, not `datetime.UTC`.
# ruff: noqa: UP017

import argparse
import datetime as dt
import http.client
import json
import os
import platform
import random
import re
import socket
import ssl
import struct
import sys
import time
import urllib.parse
import urllib.request
from typing import Any

TOKEN_URL = (
    "https://identity.data.destination-earth.eu/auth/realms/dedl/protocol/openid-connect/token"  # noqa: S105
)
SITES = ["central", "lumi", "leonardo", "eumetsat", "marenostrum"]
DOWNLOAD_HOST = "https://hda-download.{site}.data.destination-earth.eu"
# The item tested when neither config.json nor --item names one (Metop ASCAT, backend eumetsat).
DEFAULT_COLLECTION = "EO.EUM.CM.METOP.ASCSZFR02"
DEFAULT_BACKEND = "eumetsat"
DEFAULT_ITEM = "ASCA_SZF_1B_M02_20140331235400Z_20140401013900Z_R_O_20140528192238Z_0200"
DEFAULT_KEY = "downloadLink"
CONFIG_NAME = "config.json"
ITEM_KEYS = {"backend", "collection", "item"}

# Measurement limits: keep them fixed while comparing runs.
MAX_BYTES = 256 * 1024 * 1024
MAX_SECONDS = 20.0
FIRST_BYTE_SECONDS = 60.0
CHUNK = 1024 * 1024
MEASURED_FILE_BYTES = 8 * 1024 * 1024
WARM_UP_SECONDS = 1.0
MIN_STEADY_SECONDS = 1.0
# HDA allows 4 requests per second per user.
REQUEST_GAP_SECONDS = 0.25
MAX_REDIRECTS = 5
# `tcp_limit` is "window" when the bytes in flight fill this share of the receive window.
WINDOW_FILLED = 0.7

# The run settings when neither config.json nor a flag sets them.
DEFAULTS: dict[str, Any] = {
    "sites": SITES,
    "rounds": 1,
    "pause": 0.0,
    "max_bytes": MAX_BYTES,
    "max_seconds": MAX_SECONDS,
    "first_byte_seconds": FIRST_BYTE_SECONDS,
    "output_dir": ".",
    "seed": None,
}

# Headers worth quoting to a support team; cookies never.
TRACE_HEADERS = {
    "date", "server", "via", "x-request-id", "x-correlation-id", "x-trace-id", "x-amz-request-id",
    "x-cache", "x-served-by", "content-length", "content-type", "content-disposition",
    "accept-ranges", "transfer-encoding", "connection", "strict-transport-security", "age",
    "cache-control", "etag", "last-modified", "x-envoy-upstream-service-time",
}  # fmt: skip

# `struct tcp_info` (Linux include/uapi/linux/tcp.h): the fields read here and their offsets.
_U32_FIELDS = (
    "rto", "ato", "snd_mss", "rcv_mss", "unacked", "sacked", "lost", "retrans", "fackets",
    "last_data_sent", "last_ack_sent", "last_data_recv", "last_ack_recv", "pmtu", "rcv_ssthresh",
    "rtt", "rttvar", "snd_ssthresh", "snd_cwnd", "advmss", "reordering", "rcv_rtt", "rcv_space",
    "total_retrans",
)  # fmt: skip
_OPT_WSCALE = 4
_MIN_RTT_OFFSET = 148  # u32 tcpi_min_rtt (Linux 4.6+)
_RCV_OOOPACK_OFFSET = 224  # u32 tcpi_rcv_ooopack (5.4+)
_SND_WND_OFFSET = 228  # u32 tcpi_snd_wnd (5.4+)
_RCV_WND_OFFSET = 232  # u32 tcpi_rcv_wnd (6.2+)
INFO_BYTES = 256
SAMPLE_SECONDS = 0.5

JWT = re.compile(r"\beyJ[\w-]+\.[\w-]+\.[\w-]*", re.ASCII)
BEARER = re.compile(r"\bBearer\s+[^\s\"',;)\]}]+", re.IGNORECASE)
URL_QUERY = re.compile(r"(https?://[^\s\"'<>?#]+)[?#][^\s\"'<>]*")


def log(message: str) -> None:
    print(f"[{dt.datetime.now(dt.timezone.utc):%H:%M:%S}] {message}", file=sys.stderr, flush=True)


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_dotenv(path: str | None = None) -> None:
    """Sets variables from a `.env` file (`KEY=value` lines, optional `export `, quotes and
    comments), as python-dotenv would but with the standard library only. Looks in the working
    directory, then next to this script, unless `path` is given. Variables already set win. Values
    are never printed."""
    if path is None:
        path = find_file(".env")
        if path is None:
            return
    with open(path, encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            line = line.removeprefix("export ").lstrip()
            key, sep, value = line.partition("=")
            key, value = key.strip(), value.strip()
            if not sep or not key:
                continue
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            else:
                value = value.split(" #", 1)[0].rstrip()
            os.environ.setdefault(key, value)
    log(f"Loaded variables from {path}.")


def mask(text: str) -> str:
    """Free text with anything token-like masked, and URLs without their query (a presigned URL's
    signature)."""
    text = BEARER.sub("Bearer [token]", text)
    text = JWT.sub("[token]", text)
    return URL_QUERY.sub(r"\1?[query removed]", text)


def parse_tcp_info(raw: bytes) -> dict[str, int]:
    """The `TCP_INFO` fields used here, from an answer of any kernel's length (as tcp_stats.py)."""
    options, scales = raw[5], raw[6]
    info = dict(zip(_U32_FIELDS, struct.unpack_from("24I", raw, 8), strict=True))
    info["wscale_ok"] = int(bool(options & _OPT_WSCALE))
    info["snd_wscale"], info["rcv_wscale"] = scales & 0x0F, scales >> 4
    for name, offset in (
        ("min_rtt", _MIN_RTT_OFFSET),
        ("rcv_ooopack", _RCV_OOOPACK_OFFSET),
        ("snd_wnd", _SND_WND_OFFSET),
        ("rcv_wnd", _RCV_WND_OFFSET),
    ):
        if len(raw) >= offset + 4:
            (info[name],) = struct.unpack_from("I", raw, offset)
    return info


class TcpWatch:
    """Samples a connection's `TCP_INFO` while it is read (as tcp_stats.py `TcpWatch`); sees
    nothing, never an error, where there is no `TCP_INFO`."""

    def __init__(self, sock: socket.socket | None):
        self.sock = sock if getattr(socket, "TCP_INFO", None) is not None else None
        self.due = 0.0
        self.last: dict[str, int] | None = None
        self.peak_window = 0
        self.peak_rcv_space = 0

    def sample(self, force: bool = False) -> None:
        if self.sock is None:
            return
        now = time.monotonic()
        if not force and now < self.due:
            return
        self.due = now + SAMPLE_SECONDS
        try:
            raw = self.sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, INFO_BYTES)
            info = parse_tcp_info(raw)
        except (OSError, ValueError, struct.error, IndexError):
            self.sock = None
            return
        self.last = info
        self.peak_window = max(self.peak_window, info.get("rcv_wnd") or info["rcv_ssthresh"])
        self.peak_rcv_space = max(self.peak_rcv_space, info["rcv_space"])

    def summary(self) -> dict[str, Any]:
        """The main TCP fields, and a few more for a closer look."""
        info = self.last
        if info is None:
            return {}
        rtt_us = info.get("min_rtt") or info["rtt"]
        return {
            "tcp_rtt_ms": round(rtt_us / 1000, 1) if rtt_us else None,
            "tcp_window_bytes": self.peak_window or None,
            "tcp_window_scaling": bool(info["wscale_ok"]),
            "tcp_mss": info["rcv_mss"] or None,
            "tcp_out_of_order": info.get("rcv_ooopack"),
            # More detail.
            "tcp_smoothed_rtt_ms": round(info["rtt"] / 1000, 1),
            "tcp_retransmits": info["total_retrans"],
            "tcp_pmtu": info["pmtu"],
            "tcp_rcv_space_bytes": self.peak_rcv_space or None,
            "tcp_peer_window_bytes": info.get("snd_wnd"),
            "tcp_wscale": f"{info['snd_wscale']}/{info['rcv_wscale']}",
        }


class Token:
    """The bearer token: `HDA_TOKEN` as given, or an API client's, fetched again when HDA refuses
    it. Never printed."""

    def __init__(self) -> None:
        self.fixed = os.environ.get("HDA_TOKEN")
        if not self.fixed and not (os.environ.get("CLIENT_ID") and os.environ.get("SECRET_KEY")):
            sys.exit("Set HDA_TOKEN, or CLIENT_ID and SECRET_KEY (an HDA API client).")
        self.value = self.fixed or ""

    def get(self, renew: bool = False) -> str:
        if self.fixed:
            return self.fixed
        if renew or not self.value:
            data = urllib.parse.urlencode(
                {
                    "grant_type": "client_credentials",
                    "client_id": os.environ["CLIENT_ID"],
                    "client_secret": os.environ["SECRET_KEY"],
                }
            ).encode()
            with urllib.request.urlopen(TOKEN_URL, data, timeout=30) as response:
                self.value = json.load(response)["access_token"]
        return self.value

    @property
    def renewable(self) -> bool:
        return not self.fixed


class Pacer:
    def __init__(self) -> None:
        self.last = 0.0

    def wait(self) -> None:
        gap = self.last + REQUEST_GAP_SECONDS - time.monotonic()
        if gap > 0:
            time.sleep(gap)
        self.last = time.monotonic()


def addresses(host: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        return sorted({str(info[4][0]) for info in infos})
    except OSError as error:
        return [f"resolution failed: {error}"]


def open_download(
    url: str, token: str, first_byte_seconds: float, pacer: Pacer
) -> tuple[http.client.HTTPSConnection, http.client.HTTPResponse, dict[str, Any]]:
    """GETs `url`, following redirects as httpx does (the token only to the first URL's host), and
    returns the open connection, its response and what is known of the delivery."""
    origin = urllib.parse.urlsplit(url).netloc
    context = ssl.create_default_context()
    seen: dict[str, Any] = {"redirect_host": None, "redirects": 0}
    for _ in range(MAX_REDIRECTS + 1):
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or ""
        conn = http.client.HTTPSConnection(host, parts.port or 443, timeout=30, context=context)
        path = parts.path + (f"?{parts.query}" if parts.query else "")
        headers = {"User-Agent": "hda-speed-test/1", "Accept-Encoding": "identity"}
        if parts.netloc == origin:
            headers["Authorization"] = f"Bearer {token}"
        pacer.wait()
        conn.connect()
        assert conn.sock is not None
        conn.sock.settimeout(first_byte_seconds)
        conn.request("GET", path, headers=headers)
        response = conn.getresponse()
        location = response.getheader("location")
        if response.status in (301, 302, 303, 307, 308) and location:
            response.read()
            conn.close()
            url = urllib.parse.urljoin(url, location)
            seen["redirects"] += 1
            # The host only: a presigned URL's query is a credential.
            seen["redirect_host"] = urllib.parse.urlsplit(url).hostname
            continue
        length = response.getheader("content-length") or ""
        seen.update(
            final_host=host,
            addresses=addresses(host),
            peer=conn.sock.getpeername()[0],
            tls=conn.sock.version() if isinstance(conn.sock, ssl.SSLSocket) else None,
            http_status=response.status,
            content_type=response.getheader("content-type"),
            content_length=int(length) if length.isdigit() else None,
            headers={k.lower(): v for k, v in response.getheaders() if k.lower() in TRACE_HEADERS},
        )
        return conn, response, seen
    raise http.client.HTTPException(f"More than {MAX_REDIRECTS} redirects.")


def measure(url: str, token: Token, pacer: Pacer, args: argparse.Namespace) -> dict[str, Any]:
    """One download, measured; a failure is a result too."""
    result: dict[str, Any] = {"measured_at_utc": utc(), "status": "failed", "bytes": 0}
    renewed = False
    while True:
        bearer = token.get()
        started = time.monotonic()
        try:
            conn, response, seen = open_download(url, bearer, args.first_byte_seconds, pacer)
        except TimeoutError:
            wait = args.first_byte_seconds
            result.update(status="timeout", error=f"No answer within {wait:.0f} s.")
            return result
        except (OSError, http.client.HTTPException) as error:
            result["error"] = mask(f"HDA could not be reached: {error}").replace(bearer, "[token]")
            return result
        if response.status == 401 and token.renewable and not renewed:
            response.read()
            conn.close()
            token.get(renew=True)
            renewed = True
            continue
        break
    result["ttfb_ms"] = int((time.monotonic() - started) * 1000)
    result.update(seen)
    watch = TcpWatch(conn.sock)
    try:
        if response.status != 200:
            body = response.read(2000).decode(errors="replace").strip()
            result["error"] = mask(f"HDA answered {response.status}: {body[:300]}")
            return result
        size, first, warm, capped = 0, None, None, False
        last = time.monotonic()
        try:
            while True:
                chunk = response.read(CHUNK)
                if not chunk:
                    watch.sample(force=True)
                    break
                watch.sample()
                last = time.monotonic()
                if first is None:
                    first = last
                elif warm is None and last - first >= WARM_UP_SECONDS:
                    warm = (last, size)
                size += len(chunk)
                if size >= args.max_bytes or last - first >= args.max_seconds:
                    capped = True
                    watch.sample(force=True)
                    break
        except (OSError, http.client.HTTPException) as error:
            capped = True
            if not size:
                result["error"] = mask(f"The download broke: {error}")
                return result
            result["note"] = mask(f"Cut short: {error}")
        if not size:
            result["error"] = "HDA sent an empty file."
            return result
        seconds = max(last - (first or last), 0.001)
        small = not capped and size < MEASURED_FILE_BYTES
        steady = (
            (size - warm[1]) / (last - warm[0])
            if warm is not None and not small and last - warm[0] >= MIN_STEADY_SECONDS
            else None
        )
        result.update(
            status="ok",
            bytes=size,
            seconds=round(seconds, 3),
            mb_per_s=round(size / seconds / 1e6, 2),
            steady_mb_per_s=round(steady / 1e6, 2) if steady else None,
            steady_bytes_per_second=round(steady) if steady else None,
            small=small,
            ended="cap" if capped else "end of file",
        )
        tcp = watch.summary()
        result.update(tcp)
        rtt, window = tcp.get("tcp_rtt_ms"), tcp.get("tcp_window_bytes")
        if steady and not small and rtt and window:
            in_flight = steady * rtt / 1000
            result["tcp_bytes_in_flight"] = round(in_flight)
            result["tcp_limit"] = "window" if in_flight >= WINDOW_FILLED * window else "sender"
        return result
    finally:
        conn.close()


def read(path: str) -> str | None:
    try:
        with open(path, encoding="ascii") as file:
            return " ".join(file.read().split())
    except OSError:
        return None


def context() -> dict[str, Any]:
    """This machine, read once and read-only: what a support team needs to compare."""
    meminfo = read("/proc/meminfo") or ""
    mem = re.search(r"MemTotal: (\d+) kB", meminfo)
    sysctls = {
        name: read(f"/proc/sys/{name.replace('.', '/')}")
        for name in (
            "net.ipv4.tcp_rmem",
            "net.ipv4.tcp_wmem",
            "net.ipv4.tcp_mem",
            "net.core.rmem_max",
            "net.ipv4.tcp_congestion_control",
            "net.ipv4.tcp_window_scaling",
            "net.ipv4.tcp_mtu_probing",
        )
    }
    return {
        "host": socket.gethostname(),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "memory_gib": round(int(mem.group(1)) / 1048576, 1) if mem else None,
        "sysctl": sysctls,
        "tcp_info": getattr(socket, "TCP_INFO", None) is not None,
    }


def find_file(name: str) -> str | None:
    """`name` in the working directory, else next to this script, else None."""
    here = os.path.dirname(os.path.abspath(__file__))
    for folder in (os.getcwd(), here):
        path = os.path.join(folder, name)
        if os.path.isfile(path):
            return path
    return None


def number(value: Any, integer: bool = False) -> bool:
    kinds = int if integer else (int, float)
    return isinstance(value, kinds) and not isinstance(value, bool)


def check_item(item: Any, where: str) -> dict[str, Any]:
    """One entry to test: `{"url": ...}`, or `backend`, `collection`, `item` and an optional `key`
    (default downloadLink). `item` is one id or a list of distinct ids, returned as a list. Stops
    the script with a message when the entry is malformed."""
    if not isinstance(item, dict):
        sys.exit(f"{where}: an item must be an object, not {item!r}.")
    ids = item.get("item")
    if isinstance(ids, str):
        ids = [ids]
    if "item" in item:
        if not isinstance(ids, list) or not ids:
            sys.exit(f"{where}: \"item\" must be an item id or a non-empty list of them.")
        if any(not isinstance(i, str) or not i for i in ids):
            sys.exit(f"{where}: every id in \"item\" must be a non-empty string.")
        repeated = sorted({i for i in ids if ids.count(i) > 1})
        if repeated:
            sys.exit(f"{where}: \"item\" lists {', '.join(repeated)} more than once.")
    others = {k: v for k, v in item.items() if k != "item"}
    if any(not isinstance(v, str) or not v for v in others.values()):
        sys.exit(f"{where}: every value must be a non-empty string.")
    keys = set(item)
    if "url" in keys:
        if keys != {"url"}:
            sys.exit(f"{where}: an item with \"url\" takes no other key.")
        return dict(item)
    missing = ITEM_KEYS - keys
    unknown = keys - ITEM_KEYS - {"key"}
    if missing or unknown:
        problems = [f"missing {', '.join(sorted(missing))}"] if missing else []
        problems += [f"unknown {', '.join(sorted(unknown))}"] if unknown else []
        sys.exit(f"{where}: {'; '.join(problems)}.")
    return {"key": DEFAULT_KEY, **item, "item": list(ids)}


def check_counts(items: list[dict[str, Any]], sites: list[str], rounds: int) -> None:
    """Each entry has one item id (used for every download) or at least one per download, so that
    no id is used twice. Stops the script with a message otherwise."""
    needed = len(sites) * rounds
    for item in items:
        count = len(item.get("item", []))
        if count > 1 and count < needed:
            sys.exit(
                f"{item['collection']}: {count} items; give 1, or at least {needed} "
                f"({len(sites)} site{'s' if len(sites) > 1 else ''} × {rounds} "
                f"round{'s' if rounds > 1 else ''}), so that no item is used twice."
            )


def assign_items(
    item: dict[str, Any], sites: list[str], rounds: int, rng: random.Random
) -> dict[tuple[int, str], str]:
    """(round, site) → item id: the one id everywhere, else a different id drawn for each."""
    ids = item["item"]
    slots = [(round_, site) for round_ in range(1, rounds + 1) for site in sites]
    drawn = ids * len(slots) if len(ids) == 1 else rng.sample(ids, len(slots))
    return dict(zip(slots, drawn, strict=False))


def check_settings(settings: dict[str, Any], where: str) -> None:
    """Stops the script with a message when a setting is unknown or out of range."""
    unknown = set(settings) - set(DEFAULTS) - {"items"}
    if unknown:
        sys.exit(f"{where}: unknown setting {', '.join(sorted(unknown))}.")
    rules: dict[str, tuple[Any, str]] = {
        "rounds": (lambda v: number(v, True) and v >= 1, "a whole number of at least 1"),
        "pause": (lambda v: number(v) and v >= 0, "a number of seconds, 0 or more"),
        "max_bytes": (lambda v: number(v, True) and v > 0, "a whole number above 0"),
        "max_seconds": (lambda v: number(v) and v > 0, "a number of seconds above 0"),
        "first_byte_seconds": (lambda v: number(v) and v > 0, "a number of seconds above 0"),
        "output_dir": (lambda v: isinstance(v, str) and v != "", "a folder path"),
        "seed": (lambda v: v is None or number(v, True), "a whole number, or null"),
        "sites": (
            lambda v: isinstance(v, list) and v != [] and all(site in SITES for site in v),
            f"a non-empty list of {', '.join(SITES)}",
        ),
        "items": (lambda v: isinstance(v, list) and v != [], "a non-empty list"),
    }
    for name, value in settings.items():
        valid, expected = rules[name]
        if not valid(value):
            sys.exit(f"{where}: \"{name}\" must be {expected}, not {value!r}.")


def load_config(path: str | None = None) -> tuple[dict[str, Any], str | None]:
    """The settings from a JSON config file (`--config`, else `config.json` in the working
    directory or next to this script) and its path; empty settings and None when there is none."""
    if path is None:
        path = find_file(CONFIG_NAME)
        if path is None:
            return {}, None
    try:
        with open(path, encoding="utf-8") as file:
            config = json.load(file)
    except OSError as error:
        sys.exit(f"Cannot read the config {path}: {error}")
    except json.JSONDecodeError as error:
        sys.exit(f"{path} is not valid JSON: {error}")
    if not isinstance(config, dict):
        sys.exit(f"{path}: the config must be a JSON object.")
    check_settings(config, path)
    if "items" in config:
        config["items"] = [
            check_item(item, f"{path}, item {n}") for n, item in enumerate(config["items"], 1)
        ]
    log(f"Loaded the config {path}.")
    return config, path


def item_collection(item: dict[str, Any]) -> str:
    """The item's collection; for a URL, from its `/data/<backend>/<collection>/...` path."""
    if "url" not in item:
        return item["collection"]
    parts = urllib.parse.urlsplit(item["url"]).path.strip("/").split("/")
    return parts[2] if len(parts) > 2 and parts[0] == "data" else "url"


def item_label(item: dict[str, Any]) -> str:
    if "url" in item:
        return mask(item["url"])
    ids = item["item"]
    more = f" (+{len(ids) - 1} more)" if len(ids) > 1 else ""
    return f"{item['backend']}/{item['collection']}/{ids[0]}{more}/{item['key']}"


def default_json_name(item: dict[str, Any], started: dt.datetime, folder: str = ".") -> str:
    """`<folder>/YYYYMMDD_HHMMSS_<collection>.json` (the item's UTC start time), with `_2`, `_3`
    and so on added when that file already exists."""
    safe = re.sub(r"[^\w.-]", "_", item_collection(item))
    stem = os.path.join(folder, f"{started:%Y%m%d_%H%M%S}_{safe}")
    path, n = f"{stem}.json", 1
    while os.path.exists(path):
        n += 1
        path = f"{stem}_{n}.json"
    return path


def download_url(item: dict[str, Any], site: str, item_id: str | None) -> str:
    """The entry's URL as given, else `item_id`'s file at `site`."""
    if "url" in item:
        return item["url"]
    path = "/".join(
        urllib.parse.quote(part, safe="")
        for part in ("data", item["backend"], item["collection"], item_id or "", item["key"])
    )
    return f"{DOWNLOAD_HOST.format(site=site)}/{path}"


def cell(value: Any, width: int) -> str:
    text = "-" if value is None else str(value)
    return text[:width].ljust(width)


def table(results: list[dict[str, Any]]) -> str:
    columns = [
        ("round", 5), ("site", 12), ("status", 7), ("ttfb_s", 7), ("MB", 7), ("MB/s", 6),
        ("steady", 7), ("redirect_host", 24), ("rtt_ms", 7), ("window_MB", 9), ("retx", 5),
        ("limit", 6), ("item", 24),
    ]  # fmt: skip
    lines = [" ".join(cell(name, width) for name, width in columns)]
    for r in results:
        window = r.get("tcp_window_bytes")
        values = [
            r["round"], r["site"], r["status"],
            round(r["ttfb_ms"] / 1000, 1) if r.get("ttfb_ms") is not None else None,
            round(r["bytes"] / 1e6, 1), r.get("mb_per_s"), r.get("steady_mb_per_s"),
            r.get("redirect_host"), r.get("tcp_rtt_ms"),
            round(window / 1e6, 1) if window else None, r.get("tcp_retransmits"),
            r.get("tcp_limit"), (r.get("item") or "")[-24:] or None,
        ]  # fmt: skip
        lines.append(" ".join(cell(v, w) for v, (_n, w) in zip(values, columns, strict=True)))
        if r.get("error"):
            lines.append(f"      {r['error']}")
    return "\n".join(lines)


def run_item(
    item: dict[str, Any],
    settings: argparse.Namespace,
    token: Token,
    pacer: Pacer,
    rng: random.Random,
    json_path: str | None,
    config_path: str | None,
) -> None:
    """Every round at every site for one entry, each download with its assigned item id, then
    its table and its JSON file."""
    if "url" in item:
        sites = [urllib.parse.urlsplit(item["url"]).hostname or item["url"]]
        assigned: dict[tuple[int, str], str] = {}
    else:
        sites = list(settings.sites)
        assigned = assign_items(item, sites, settings.rounds, rng)
    started = dt.datetime.now(dt.timezone.utc)
    if json_path is None and not settings.no_json:
        json_path = default_json_name(item, started, settings.output_dir)
    report: dict[str, Any] = {
        "context": {**context(), "start_utc": started.strftime("%Y-%m-%dT%H:%M:%SZ")},
        "results": [],
    }
    report["context"]["settings"] = {
        "item": item,
        "config": config_path,
        "seed": settings.seed,
        "sites": settings.sites,
        "rounds": settings.rounds,
        "max_bytes": settings.max_bytes,
        "max_seconds": settings.max_seconds,
        "first_byte_seconds": settings.first_byte_seconds,
        "pause_seconds": settings.pause,
    }
    results: list[dict[str, Any]] = report["results"]
    first = True
    for round_ in range(1, settings.rounds + 1):
        shift = (round_ - 1) % len(sites)
        for site in sites[shift:] + sites[:shift]:
            if not first and settings.pause:
                log(f"Pausing {settings.pause:g} s.")
                time.sleep(settings.pause)
            first = False
            item_id = assigned.get((round_, site))
            url = download_url(item, site, item_id)
            log(f"Round {round_}: {site}" + (f", item {item_id}" if item_id else "") + " ...")
            measured = measure(url, token, pacer, settings)
            result = {"round": round_, "site": site, "item": item_id, "url": url, **measured}
            results.append(result)
            if result["status"] == "ok":
                log(
                    f"  {result['bytes'] / 1e6:.1f} MB in {result['seconds']:.1f} s, "
                    f"steady {result.get('steady_mb_per_s') or '-'} MB/s, "
                    f"first byte after {result['ttfb_ms'] / 1000:.1f} s"
                )
            else:
                log(f"  {result['status']}: {result.get('error')}")
    report["context"]["end_utc"] = utc()
    print(table(results), flush=True)
    if json_path:
        folder = os.path.dirname(json_path)
        if folder:
            os.makedirs(folder, exist_ok=True)
        with open(json_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=1)
        log(f"Wrote {json_path}.")


def resolve(
    args: argparse.Namespace,
) -> tuple[argparse.Namespace, list[dict[str, Any]], str | None]:
    """The settings (built-in defaults < config file < flags), the items to test in order, and the
    config file's path."""
    config, config_path = load_config(args.config)
    flags = {
        "sites": args.site,
        "rounds": args.rounds,
        "pause": args.pause,
        "max_bytes": args.max_bytes,
        "max_seconds": args.max_seconds,
        "first_byte_seconds": args.first_byte_seconds,
        "output_dir": args.output_dir,
        "seed": args.seed,
    }
    flags = {name: value for name, value in flags.items() if value is not None}
    check_settings(flags, "command line")
    merged = {**DEFAULTS, **{k: v for k, v in config.items() if k != "items"}, **flags}
    if args.url or args.item:
        items = [{"url": url} for url in args.url or []]
        if args.item:
            entry = {
                "backend": args.backend,
                "collection": args.collection,
                "item": args.item,
                "key": args.key,
            }
            items.append(check_item(entry, "command line"))
    else:
        items = config.get("items") or [
            {
                "backend": DEFAULT_BACKEND,
                "collection": DEFAULT_COLLECTION,
                "item": [DEFAULT_ITEM],
                "key": DEFAULT_KEY,
            }
        ]
    check_counts(items, merged["sites"], merged["rounds"])
    if merged["seed"] is None:
        merged["seed"] = random.SystemRandom().randrange(2**32)
    settings = argparse.Namespace(**merged, no_json=args.no_json)
    return settings, items, config_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__.splitlines()[0],
        epilog="Settings come from the built-in defaults, then config.json, then these flags.",
    )
    parser.add_argument(
        "--config",
        metavar="FILE",
        help=f"the JSON config (default: {CONFIG_NAME} in the working directory or next to this "
        "script, if any)",
    )
    parser.add_argument(
        "--item",
        action="append",
        help="item id; replaces the config's items. Repeat it for one entry with several ids, "
        "a different one per download",
    )
    parser.add_argument(
        "--collection", default=DEFAULT_COLLECTION, help="for --item (default %(default)s)"
    )
    parser.add_argument(
        "--backend", default=DEFAULT_BACKEND, help="for --item (default %(default)s)"
    )
    parser.add_argument("--key", default=DEFAULT_KEY, help="for --item (default %(default)s)")
    parser.add_argument(
        "--url",
        action="append",
        help="a full download URL; replaces the config's items (repeatable)",
    )
    parser.add_argument("--site", action="append", choices=SITES, help="default: all five")
    parser.add_argument("--rounds", type=int, help="site order rotated each round (default 1)")
    parser.add_argument("--pause", type=float, help="seconds between two downloads (default 0)")
    parser.add_argument("--max-bytes", type=int, help=f"default {MAX_BYTES}")
    parser.add_argument("--max-seconds", type=float, help=f"default {MAX_SECONDS:g}")
    parser.add_argument("--first-byte-seconds", type=float, help=f"default {FIRST_BYTE_SECONDS:g}")
    parser.add_argument(
        "--seed", type=int, help="seed for drawing items (default: random, recorded in the JSON)"
    )
    parser.add_argument(
        "--output-dir",
        metavar="DIR",
        help="where the JSON files go (default: the working directory)",
    )
    output = parser.add_mutually_exclusive_group()
    output.add_argument(
        "--json",
        metavar="FILE",
        help="write the results to FILE; only with a single item (default: "
        "YYYYMMDD_HHMMSS_<collection>.json per item, UTC start time)",
    )
    output.add_argument("--no-json", action="store_true", help="write no JSON file")
    parser.add_argument(
        "--env-file",
        metavar="FILE",
        help="read CLIENT_ID, SECRET_KEY or HDA_TOKEN from FILE (default: a .env in the working "
        "directory or next to this script, if any); variables already set win",
    )
    args = parser.parse_args()
    settings, items, config_path = resolve(args)

    if args.json and len(items) > 1:
        sys.exit(
            f"--json names one file, but there are {len(items)} items: "
            "use --output-dir, or --item/--url for a single item."
        )
    load_dotenv(args.env_file)
    token, pacer, rng = Token(), Pacer(), random.Random(settings.seed)
    for n, item in enumerate(items, 1):
        if n > 1 and settings.pause:
            log(f"Pausing {settings.pause:g} s.")
            time.sleep(settings.pause)
        log(f"Item {n} of {len(items)}: {item_label(item)}")
        run_item(item, settings, token, pacer, rng, args.json, config_path)


if __name__ == "__main__":
    main()
