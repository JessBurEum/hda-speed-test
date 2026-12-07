"""The app's HDA speed test as one standalone script, for any Linux VM with Python 3.10 or later and
nothing to install (standard library only). For one item's file it asks each Data Lake site's
download host (`hda-download.<site>.data.destination-earth.eu`) in turn and measures it the way the
app's speed test does (backend/src/dp_processor/speed_test.py, `measure`): time to the response
headers, up to 256 MiB or 20 s read after the first byte and then dropped, the steady rate after a
1 s warm-up, and the TCP connection as the kernel sees it (`TCP_INFO`, as
backend/src/dp_processor/tcp_stats.py does). Keep the three in step by hand.

Run on the VM (the token is never printed or written):
  export CLIENT_ID=... SECRET_KEY=...       # an HDA API client, or
  export HDA_TOKEN=...                      # any DEDL access token (not renewed)
  python3 speed_test.py                     # the default item from every site
  python3 speed_test.py --site central --site eumetsat --rounds 3 --pause 10 --json result.json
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
# The first item of the workflow "Export to S3" (Metop ASCAT, HDA backend eumetsat).
DEFAULT_COLLECTION = "EO.EUM.CM.METOP.ASCSZFR02"
DEFAULT_BACKEND = "eumetsat"
DEFAULT_ITEM = "ASCA_SZF_1B_M02_20140331235400Z_20140401013900Z_R_O_20140528192238Z_0200"
DEFAULT_KEY = "downloadLink"

# As the app's speed test (backend/src/dp_api/speed_test.py, dp_processor/speed_test.py).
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
# As `tcp_limit` (backend/src/dp_api/routers/admin_performance.py).
WINDOW_FILLED = 0.7

# Headers worth quoting to a support team (as tools/hda-site-check); cookies never.
TRACE_HEADERS = {
    "date", "server", "via", "x-request-id", "x-correlation-id", "x-trace-id", "x-amz-request-id",
    "x-cache", "x-served-by", "content-length", "content-type", "content-disposition",
    "accept-ranges", "transfer-encoding", "connection", "strict-transport-security", "age",
    "cache-control", "etag", "last-modified", "x-envoy-upstream-service-time",
}  # fmt: skip

# `struct tcp_info` (include/uapi/linux/tcp.h), as backend/src/dp_processor/tcp_stats.py reads it.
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
        here = os.path.dirname(os.path.abspath(__file__))
        candidates = [os.path.join(os.getcwd(), ".env"), os.path.join(here, ".env")]
        path = next((p for p in candidates if os.path.isfile(p)), None)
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
        """The app's TCP fields (named as the dashboard's CSV), and a few more."""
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
            # Not in the app's samples.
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
    """One download, measured as the app's `measure` does; a failure is a result too."""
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


def default_json_name(args: argparse.Namespace, started: dt.datetime) -> str:
    """`YYYYMMDD_HHMMSS_<collection>.json` (UTC start time). With `--url`, the collection is taken
    from the first URL's `/data/<backend>/<collection>/...` path when it has one."""
    collection = args.collection
    if args.url:
        parts = urllib.parse.urlsplit(args.url[0]).path.strip("/").split("/")
        collection = parts[2] if len(parts) > 2 and parts[0] == "data" else "url"
    safe = re.sub(r"[^\w.-]", "_", collection)
    return f"{started:%Y%m%d_%H%M%S}_{safe}.json"


def site_urls(args: argparse.Namespace) -> list[tuple[str, str]]:
    """(label, URL) pairs: the given URLs, else each item's file at each chosen site."""
    if args.url:
        return [(urllib.parse.urlsplit(url).hostname or url, url) for url in args.url]
    pairs = []
    for item in args.item or [DEFAULT_ITEM]:
        path = "/".join(
            urllib.parse.quote(part, safe="")
            for part in ("data", args.backend, args.collection, item, args.key)
        )
        for site in args.site or SITES:
            pairs.append((site, f"{DOWNLOAD_HOST.format(site=site)}/{path}"))
    return pairs


def cell(value: Any, width: int) -> str:
    text = "-" if value is None else str(value)
    return text[:width].ljust(width)


def table(results: list[dict[str, Any]]) -> str:
    columns = [
        ("round", 5), ("site", 12), ("status", 7), ("ttfb_s", 7), ("MB", 7), ("MB/s", 6),
        ("steady", 7), ("redirect_host", 24), ("rtt_ms", 7), ("window_MB", 9), ("retx", 5),
        ("limit", 6),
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
            r.get("tcp_limit"),
        ]  # fmt: skip
        lines.append(" ".join(cell(v, w) for v, (_n, w) in zip(values, columns, strict=True)))
        if r.get("error"):
            lines.append(f"      {r['error']}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--item", action="append", help=f"item id (default {DEFAULT_ITEM})")
    parser.add_argument("--collection", default=DEFAULT_COLLECTION)
    parser.add_argument("--backend", default=DEFAULT_BACKEND)
    parser.add_argument("--key", default=DEFAULT_KEY, help="asset key (default downloadLink)")
    parser.add_argument("--site", action="append", choices=SITES, help="default: all five")
    parser.add_argument("--url", action="append", help="a full download URL, instead of the sites")
    parser.add_argument("--rounds", type=int, default=1, help="site order rotated each round")
    parser.add_argument("--pause", type=float, default=0, help="seconds between two downloads")
    parser.add_argument("--max-bytes", type=int, default=MAX_BYTES)
    parser.add_argument("--max-seconds", type=float, default=MAX_SECONDS)
    parser.add_argument("--first-byte-seconds", type=float, default=FIRST_BYTE_SECONDS)
    output = parser.add_mutually_exclusive_group()
    output.add_argument(
        "--json",
        metavar="FILE",
        help="write the context and every result to FILE "
        "(default: YYYYMMDD_HHMMSS_<collection>.json in the working directory, UTC)",
    )
    output.add_argument("--no-json", action="store_true", help="write no JSON file")
    parser.add_argument(
        "--env-file",
        metavar="FILE",
        help="read CLIENT_ID, SECRET_KEY or HDA_TOKEN from FILE (default: a .env in the working "
        "directory or next to this script, if any); variables already set win",
    )
    args = parser.parse_args()

    load_dotenv(args.env_file)
    token, pacer = Token(), Pacer()
    targets = site_urls(args)
    started = dt.datetime.now(dt.timezone.utc)
    json_path = None if args.no_json else args.json or default_json_name(args, started)
    report: dict[str, Any] = {
        "context": {**context(), "start_utc": started.strftime("%Y-%m-%dT%H:%M:%SZ")},
        "results": [],
    }
    report["context"]["settings"] = {
        "max_bytes": args.max_bytes,
        "max_seconds": args.max_seconds,
        "first_byte_seconds": args.first_byte_seconds,
        "pause_seconds": args.pause,
    }
    results: list[dict[str, Any]] = report["results"]
    first = True
    for round_ in range(1, args.rounds + 1):
        shift = (round_ - 1) % len(targets)
        for label, url in targets[shift:] + targets[:shift]:
            if not first and args.pause:
                log(f"Pausing {args.pause:g} s.")
                time.sleep(args.pause)
            first = False
            log(f"Round {round_}: {label} ...")
            measured = measure(url, token, pacer, args)
            result = {"round": round_, "site": label, "url": url, **measured}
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
    print(table(results))
    if json_path:
        with open(json_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=1)
        log(f"Wrote {json_path}.")


if __name__ == "__main__":
    main()
