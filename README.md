# HDA speed test, standalone

`speed_test.py` runs the app's HDA speed test (the workflow page's **Speed test**) from any Linux VM. It is one file that uses only the Python standard library, so it needs Python 3.10 or later and nothing to install. Use it to measure HDA from outside the app, for example on a VM in another tenant or at a provider, and compare the results with the admin dashboard.

## What it measures

For one item's file, it asks each Data Lake site's download host in turn (`https://hda-download.<site>.data.destination-earth.eu/data/<backend>/<collection>/<item>/<asset>`). It measures each download the same way the app does:

| | App and script |
|---|---|
| Sites | central, lumi, leonardo, eumetsat, marenostrum |
| Read limit | 256 MiB or 20 s after the first byte, then the connection is closed |
| First byte | waits up to 60 s |
| `ttfb_ms` | time from the request to the response headers, redirects included |
| Steady rate | bytes per second after a 1 s warm-up; needs at least 1 s of reading |
| `small` | the file ended by itself below 8 MiB, so its rate is mostly the wait |
| Retries | none, except one retry with a new token after a 401 |
| Request rate | at most 4 per second (HDA's limit per user) |
| TCP | `TCP_INFO` sampled every 0.5 s: round trip, the largest receive window advertised, window scaling, segment size, out-of-order packets, plus retransmits, path MTU and the sender's window |
| Limit hint | `window` when the bytes in flight (steady rate × round trip) filled 70 % of the window, else `sender` (the sender or the path set the pace) |

The default item is the first one of the workflow "Export to S3": `EO.EUM.CM.METOP.ASCSZFR02`, backend `eumetsat`, `downloadLink`.

The script also records:
- the addresses the host resolves to, and the address it connected to;
- the TLS version and any redirect (the **host** only, because a presigned query is a credential);
- the content type and length;
- the response headers a support team can trace;
- this machine's TCP settings (`tcp_rmem`, `tcp_wmem`, `tcp_mem`, `rmem_max`, congestion control).

It sends nothing to any other service. The token is never printed or written.

## Run it

Copy the one file to the VM, then:

```bash
export CLIENT_ID=... SECRET_KEY=...    # an HDA API client (Keycloak realm dedl), or
export HDA_TOKEN=...                   # any DEDL access token (used as is, not renewed)

python3 speed_test.py                                     # default item, all five sites
python3 speed_test.py --site eumetsat --site central      # some sites
python3 speed_test.py --rounds 3 --pause 30 --json out.json   # site order rotated each round
python3 speed_test.py --backend wekeo_main --collection EO.CLMS.DAT.GLO.DMP300_V1 \
  --item c_gls_DMP300-RT0_202602280000_GLOBE_OLCI_V1.1.1_cog
python3 speed_test.py --url 'https://hda-download.lumi.data.destination-earth.eu/data/...'
```

The script also reads a `.env` file (`CLIENT_ID=...`, `SECRET_KEY=...` or `HDA_TOKEN=...`) from the working directory or next to the script, or the file given with `--env-file`. Variables already set in the shell take precedence. Progress goes to stderr and a table to stdout. Every run also writes the machine context and every field to `YYYYMMDD_HHMMSS_<collection>.json` (UTC start time) in the working directory; `--json FILE` picks another name and `--no-json` writes none. JSON files are gitignored.

## Read the results

The JSON field names match the admin dashboard's CSV export: `status`, `bytes`, `seconds`, `mb_per_s`, `steady_mb_per_s`, `ttfb_ms`, `redirect_host`, `content_type`, `content_length`, `tcp_rtt_ms`, `tcp_window_bytes`, `tcp_window_scaling`, `tcp_mss`, `tcp_out_of_order` and `tcp_limit`. Put the two side by side for the same item and HDA site:
- A VM that is much faster than the app's run site points at the run site.
- Similar rates point at HDA or its upstream provider.
- `tcp_limit = window` would mean the receiving side's buffers are the bottleneck. In every test so far it has been `sender`.

## Code walkthrough

`speed_test.py` reads from top to bottom in the order it runs. The steps below follow `main()`.

### 1. Constants

The top of the file holds every setting. Most of them copy the app's speed test, so change them only together with the app:

- `SITES` and `DOWNLOAD_HOST` set the five Data Lake sites and their download URL pattern.
- `DEFAULT_COLLECTION`, `DEFAULT_BACKEND`, `DEFAULT_ITEM` and `DEFAULT_KEY` set the file downloaded when no `--item` or `--url` is given.
- `MAX_BYTES`, `MAX_SECONDS`, `FIRST_BYTE_SECONDS`, `WARM_UP_SECONDS`, `MIN_STEADY_SECONDS` and `MEASURED_FILE_BYTES` set the measurement limits from the table above.
- `REQUEST_GAP_SECONDS` keeps the script within HDA's limit of 4 requests per second.
- `WINDOW_FILLED` is the 70 % threshold for `tcp_limit`.
- `TRACE_HEADERS` lists the response headers worth keeping for a support team. Cookies are never kept.
- `_U32_FIELDS` and the `_*_OFFSET` values describe the Linux `struct tcp_info` layout that `TCP_INFO` returns.

### 2. Arguments and credentials

`main()` parses the arguments, then `load_dotenv()` reads `.env` without overriding variables already set in the shell. `Token` then picks the credentials:

- With `HDA_TOKEN`, it uses that token as is and never renews it.
- With `CLIENT_ID` and `SECRET_KEY`, it fetches a token from the DEDL Keycloak (`TOKEN_URL`, client-credentials grant) on first use. It fetches a new one when HDA answers 401.

### 3. URLs

`site_urls()` turns the arguments into a list of `(label, url)` pairs. For each item and each site it builds `https://hda-download.<site>.data.destination-earth.eu/data/<backend>/<collection>/<item>/<key>`. With `--url`, it uses the given URLs instead, labelled by host. `default_json_name()` chooses the output file name. `context()` records the machine once: host, kernel, Python, CPUs, memory and the TCP `sysctl` settings.

### 4. Rounds

For each round, `main()` rotates the site order by one, so no site is always measured first. This spreads out effects such as a cold cache or a busy network over the run. `--pause` waits between downloads. Each download goes through `measure()`, and its result row is added to the report.

### 5. Opening the download: `open_download()`

This function sends the request with `http.client` rather than `urllib`, because the speed test needs the raw socket for TCP statistics, the peer address and the TLS version. It follows up to `MAX_REDIRECTS` redirects by hand:

- It sends the token only to the original host. Redirect targets, usually presigned storage URLs, never receive it.
- It records only the redirect's **host**, because a presigned URL's query string is a credential.
- Every request, redirects included, first waits on `Pacer`, which keeps requests at least 0.25 s apart.

Once a final response arrives, it records the resolved addresses, the connected peer, the TLS version, status, content type and length, and the `TRACE_HEADERS`.

### 6. Measuring: `measure()`

1. **Time to first byte.** `ttfb_ms` runs from sending the request to receiving the final response headers, so it includes redirects. If no answer arrives within `--first-byte-seconds`, the result is `timeout`.
2. **401 retry.** On a 401, it renews the token once and tries again, but only when the token came from a client ID and secret. There are no other retries.
3. **Reading.** It reads 1 MiB chunks until the file ends, `--max-bytes` have been read, or `--max-seconds` have passed since the first byte. It then closes the connection without reading the rest.
4. **Rates.** `mb_per_s` is all bytes read divided by the time since the first byte. `steady_mb_per_s` counts only after a 1 s warm-up and needs at least 1 s of reading after it. A file that ends by itself below 8 MiB is marked `small` and gets no steady rate, because its time is mostly waiting.
5. **Failures.** A failure is returned as a result row with `status` and `error`. It doesn't stop the run, and every error message goes through `mask()` first.

### 7. TCP statistics: `TcpWatch`

While `measure()` reads, `TcpWatch.sample()` calls `getsockopt(TCP_INFO)` at most every 0.5 s, plus once at the end. `parse_tcp_info()` decodes the bytes. Newer fields (`min_rtt`, `rcv_ooopack`, `snd_wnd`, `rcv_wnd`) are read only when the kernel returned enough bytes. Where `TCP_INFO` doesn't exist, the TCP fields are left out and the run continues without them.

`summary()` gives the dashboard's fields: `tcp_rtt_ms` (minimum round trip), `tcp_window_bytes` (the largest receive window advertised), window scaling, segment size and out-of-order packets. It also adds retransmits, path MTU and the sender's window. Back in `measure()`, the bytes in flight are the steady rate × round trip. When they reach 70 % of the window, `tcp_limit` is `window`, meaning the receiving side limited the rate. Otherwise it is `sender`, meaning the server or the network path set the pace.

### 8. Output and secrets

`table()` prints a fixed-width summary to stdout, while `log()` writes progress to stderr. The full report (`context`, `settings` and every result) goes to the JSON file. The token is never printed or written. `mask()` replaces bearer tokens and JWTs, and strips URL query strings, in any error text before it is stored.

## Without Python: curl

curl gives the time to first byte and the average rate, but no steady rate and no TCP data. Run `ss -tin dst <ip>` in a second shell during a download to see the connection's `rtt`, `rcv_space` and `rcv_wnd`.

```bash
ITEM=ASCA_SZF_1B_M02_20140331235400Z_20140401013900Z_R_O_20140528192238Z_0200
PATH_=/data/eumetsat/EO.EUM.CM.METOP.ASCSZFR02/$ITEM/downloadLink
for site in central lumi leonardo eumetsat marenostrum; do
  curl -sS -L -o /dev/null --max-time 80 -H "Authorization: Bearer $HDA_TOKEN" \
    -w "$site %{http_code} ttfb=%{time_starttransfer}s bytes=%{size_download} %{speed_download}B/s redirects=%{num_redirects} ip=%{remote_ip}\n" \
    "https://hda-download.$site.data.destination-earth.eu$PATH_"
done
```

`--max-time 80` covers the 60 s wait for a first byte plus 20 s of reading. A download cut short by it ends with curl error 28, but the `-w` line is still printed.
