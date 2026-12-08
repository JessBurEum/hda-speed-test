# HDA speed test, standalone

> **Note:** This project is for debugging and troubleshooting purposes only. It helps support teams find where slow HDA downloads come from. It is not a benchmark or an official measure of HDA performance.

`speed_test.py` measures how fast files download from HDA, the Harmonised Data Access service of the DestinE Data Lake (DEDL), at each of the Data Lake's sites. It is one file that uses only the Python standard library, so it needs Python 3.10 or later and nothing to install. Copy it to any Linux machine, for example VMs in different tenants or at different providers, and compare the results to find where a slow download comes from.

## What it measures

For one item's file, it asks each Data Lake site's download host in turn (`https://hda-download.<site>.data.destination-earth.eu/data/<backend>/<collection>/<item>/<asset>`). It measures each download as follows:

| | |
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

Without a `config.json` or `--item`, it tests one built-in item from the Metop ASCAT collection: `EO.EUM.CM.METOP.ASCSZFR02`, backend `eumetsat`, asset `downloadLink`.

The script also records:
- the addresses the host resolves to, and the address it connected to;
- the TLS version and any redirect (the **host** only, because a presigned query is a credential);
- the content type and length;
- the response headers a support team can trace;
- this machine's TCP settings (`tcp_rmem`, `tcp_wmem`, `tcp_mem`, `rmem_max`, congestion control).

It sends nothing to any other service. The token is never printed or written.

## Run it

Copy `speed_test.py` to the VM, and `config.json` too if you want to test its items. Then:

```bash
export CLIENT_ID=... SECRET_KEY=...    # an HDA API client (Keycloak realm dedl), or
export HDA_TOKEN=...                   # any DEDL access token (used as is, not renewed)

python3 speed_test.py                                     # the items in config.json, one after the other
python3 speed_test.py --site eumetsat --site central      # some sites
python3 speed_test.py --rounds 3 --pause 30               # site order rotated each round
python3 speed_test.py --config other.json --output-dir results
python3 speed_test.py --backend wekeo_main --collection EO.CLMS.DAT.GLO.DMP300_V1 \
  --item c_gls_DMP300-RT0_202602280000_GLOBE_OLCI_V1.1.1_cog     # one item, instead of the config's
python3 speed_test.py --item A --item B --item C --item D --item E  # a different item at each site
python3 speed_test.py --url 'https://hda-download.lumi.data.destination-earth.eu/data/...'
```

The script also reads a `.env` file (`CLIENT_ID=...`, `SECRET_KEY=...` or `HDA_TOKEN=...`) from the working directory or next to the script, or the file given with `--env-file`. Variables already set in the shell take precedence. Progress goes to stderr and a table per item to stdout.

### What to test: config.json

`config.json` lists the items to test and the run settings. The script looks for it in the working directory, then next to the script, or uses the file given with `--config`. Without one, it tests the built-in default item with the built-in settings.

The `config.json` in this repository tests five Metop ASCAT files, one per site, with 30 s between downloads:

```json
{
  "sites": ["central", "lumi", "leonardo", "eumetsat", "marenostrum"],
  "rounds": 1,
  "pause": 30,
  "max_bytes": 268435456,
  "max_seconds": 20,
  "first_byte_seconds": 60,
  "output_dir": ".",
  "items": [
    {"backend": "eumetsat", "collection": "EO.EUM.CM.METOP.ASCSZFR02",
     "item": ["ASCA_SZF_1B_M02_20140331235400Z_20140401013900Z_R_O_20140528192238Z_0200",
              "ASCA_SZF_1B_M02_20140331135100Z_20140331152959Z_R_O_20140528192046Z_0200",
              "ASCA_SZF_1B_M02_20140331221200Z_20140331235359Z_R_O_20140528192243Z_0200",
              "ASCA_SZF_1B_M02_20140331153000Z_20140331170859Z_R_O_20140528192106Z_0200",
              "ASCA_SZF_1B_M02_20140331070600Z_20140331084759Z_R_O_20140528191822Z_0200"]}
  ]
}
```

To add an item that uses the same file at every site, give a single id, for example `{"backend": "wekeo_main", "collection": "EO.CLMS.DAT.GLO.DMP300_V1", "item": "c_gls_DMP300-RT0_202602280000_GLOBE_OLCI_V1.1.1_cog"}`.

- **Items** are tested one after the other: every round at every site for the first item, then the next. Each item needs `backend`, `collection` and `item`. `key` is optional (default `downloadLink`). An item can instead be `{"url": "https://..."}` to test one full download URL.
- **One id or several:** `item` takes one item id or a list of ids from the same collection.
  - With one id, every site and every round downloads that same file.
  - With a list, every download gets a different id, drawn at random, and no id is used twice in a run. HDA or its provider therefore can't serve a file it has just fetched for another site.
  - A list needs at least sites × rounds ids, for example 5 for all five sites and one round, or 15 for three rounds. Extra ids are fine, and a random subset is used. Too few stops the script before any download and says how many are needed.
  - To find ids, list a collection's items with the HDA STAC API, for example `https://hda.data.destination-earth.eu/stac/v2/collections/<collection>/items?limit=20` with the same bearer token.
- **Seed:** `seed` (or `--seed`) fixes the random draw so a run can be repeated. Without one, a seed is picked at random. Either way, the seed used is recorded in the JSON, and each result row records its `item`.
- **Settings** are all optional, and anything left out keeps its default. `pause` also applies between two items.
- **Precedence:** command-line flags override the file, and the file overrides the built-in defaults. `--item` or `--url` replace the file's whole item list. Repeating `--item` gives one entry with a list of ids.
- **Checks:** an unknown key, an unknown site or an incomplete item stops the script with a message, so a typo can't quietly test the wrong thing.

### Results files

Each item gets its own JSON file with the machine context and every field: `YYYYMMDD_HHMMSS_<collection>.json`, named after the item's UTC start time and written to `output_dir` (or `--output-dir`) as soon as that item is done. If the name is taken, `_2`, `_3` and so on are added. `--json FILE` picks the name, but only for a run with a single item. `--no-json` writes no files.

## Read the results

Each result row in the JSON has these main fields:

| Field | Meaning |
|---|---|
| `status` | `ok`, `failed` or `timeout`, with `error` explaining a failure |
| `site`, `item`, `round` | where, what and when in the run |
| `bytes`, `seconds`, `mb_per_s` | what was read after the first byte, and the average rate |
| `steady_mb_per_s` | the rate after the 1 s warm-up; empty for a `small` file or a read too short |
| `ttfb_ms` | time to the response headers, redirects included |
| `redirect_host`, `content_type`, `content_length` | how the file was delivered |
| `tcp_rtt_ms`, `tcp_window_bytes`, `tcp_window_scaling`, `tcp_mss`, `tcp_out_of_order`, `tcp_retransmits` | the connection as the kernel saw it |
| `tcp_limit` | `window` or `sender`, see below |

Run the same items from two or more machines and compare them site by site:
- **One machine much slower than the others** for the same site points at that machine or its network.
- **All machines similarly slow** for a site points at that HDA site or its upstream data provider.
- **A long `ttfb_ms`** with a good steady rate means the wait was before the data started: HDA preparing or fetching the file, not the transfer itself.
- **`tcp_limit = window`** means the receiving machine's TCP buffers capped the rate, so raising `net.ipv4.tcp_rmem` and `net.core.rmem_max` may help. **`sender`** means the server or the network path set the pace.

## Code walkthrough

`speed_test.py` reads from top to bottom in the order it runs. The steps below follow `main()`.

### 1. Constants

The top of the file holds every setting. Changing the measurement limits makes results incomparable with earlier runs, so keep them fixed while comparing:

- `SITES` and `DOWNLOAD_HOST` set the five Data Lake sites and their download URL pattern.
- `DEFAULT_COLLECTION`, `DEFAULT_BACKEND`, `DEFAULT_ITEM` and `DEFAULT_KEY` set the item tested when neither `config.json` nor `--item` or `--url` names one.
- `DEFAULTS` holds the built-in run settings (sites, rounds, pause, limits, output folder) that `config.json` and the flags can override.
- `MAX_BYTES`, `MAX_SECONDS`, `FIRST_BYTE_SECONDS`, `WARM_UP_SECONDS`, `MIN_STEADY_SECONDS` and `MEASURED_FILE_BYTES` set the measurement limits from the table above.
- `REQUEST_GAP_SECONDS` keeps the script within HDA's limit of 4 requests per second.
- `WINDOW_FILLED` is the 70 % threshold for `tcp_limit`.
- `TRACE_HEADERS` lists the response headers worth keeping for a support team. Cookies are never kept.
- `_U32_FIELDS` and the `_*_OFFSET` values describe the Linux `struct tcp_info` layout that `TCP_INFO` returns.

### 2. Settings, items and credentials

`main()` parses the arguments, then `resolve()` works out what to run:

- `load_config()` finds and reads `config.json`, or the `--config` file. `check_settings()` and `check_item()` stop the script on any unknown key, bad value or incomplete item.
- The settings are merged in order: `DEFAULTS`, then the config file, then any flag that was given. Flags that set run settings default to `None`, so an omitted flag doesn't override the file.
- The items come from `--item` or `--url` when given, else from the config, else the built-in default item. `check_item()` turns `item` into a list of distinct ids.
- `check_counts()` checks that each entry has either one id or at least sites × rounds ids. A seed is picked when none was given, and `main()` builds one `random.Random(seed)` for the whole run.

`load_dotenv()` then reads `.env` without overriding variables already set in the shell, and `Token` picks the credentials:

- With `HDA_TOKEN`, it uses that token as is and never renews it.
- With `CLIENT_ID` and `SECRET_KEY`, it fetches a token from the DEDL Keycloak (`TOKEN_URL`, client-credentials grant) on first use. It fetches a new one when HDA answers 401.

### 3. One item at a time: `run_item()`

`main()` hands each item in turn to `run_item()`, pausing between items if `pause` is set. For its item, `run_item()` does the following:

1. `assign_items()` gives each `(round, site)` its item id. With one id, every download uses it. With a list, `rng.sample()` draws a different id for each download, so none repeats. For each download, `download_url()` then builds `https://hda-download.<site>.data.destination-earth.eu/data/<backend>/<collection>/<item>/<key>`. A `url` item gives a single download, labelled by host.
2. `default_json_name()` names the output file from the start time and the collection. For a `url` item, it reads the collection from the URL's path.
3. `context()` records the machine: host, kernel, Python, CPUs, memory and the TCP `sysctl` settings. The report's `settings` also records the entry with all its ids, the config file used and the seed.

### 4. Rounds

For each round, `run_item()` rotates the site order by one, so no site is always measured first. This spreads out effects such as a cold cache or a busy network over the run. `pause` waits between downloads. Each download goes through `measure()` with its assigned id. Its result row, including that `item`, is added to the entry's report. When the rounds are done, the item's table is printed and its JSON file is written. A later failure or Ctrl-C therefore never loses an earlier item's results.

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

`summary()` gives the main TCP fields: `tcp_rtt_ms` (minimum round trip), `tcp_window_bytes` (the largest receive window advertised), window scaling, segment size and out-of-order packets. It also adds retransmits, path MTU and the sender's window. Back in `measure()`, the bytes in flight are the steady rate × round trip. When they reach 70 % of the window, `tcp_limit` is `window`, meaning the receiving side limited the rate. Otherwise it is `sender`, meaning the server or the network path set the pace.

### 8. Output and secrets

`table()` prints a fixed-width summary per item to stdout, while `log()` writes progress to stderr. The full report for each item (`context`, `settings` and every result) goes to that item's JSON file. The token is never printed or written. `mask()` replaces bearer tokens and JWTs, and strips URL query strings, in any error text before it is stored.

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
