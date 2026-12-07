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

The script also reads a `.env` file (`CLIENT_ID=...`, `SECRET_KEY=...` or `HDA_TOKEN=...`) from the working directory or next to the script, or the file given with `--env-file`. Variables already set in the shell take precedence. Progress goes to stderr and a table to stdout. `--json` adds the machine context and every field. JSON files next to the script are gitignored.

## Read the results

The JSON field names match the admin dashboard's CSV export: `status`, `bytes`, `seconds`, `mb_per_s`, `steady_mb_per_s`, `ttfb_ms`, `redirect_host`, `content_type`, `content_length`, `tcp_rtt_ms`, `tcp_window_bytes`, `tcp_window_scaling`, `tcp_mss`, `tcp_out_of_order` and `tcp_limit`. Put the two side by side for the same item and HDA site:
- A VM that is much faster than the app's run site points at the run site.
- Similar rates point at HDA or its upstream provider.
- `tcp_limit = window` would mean the receiving side's buffers are the bottleneck. In every test so far it has been `sender`.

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
