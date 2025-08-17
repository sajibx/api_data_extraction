import io, csv, ssl, zipfile, urllib.request, subprocess
from datetime import datetime
from airflow.exceptions import AirflowFailException

def fetch_and_store_file(ts_nodash: str,
                         url: str,
                         out_dir: str,
                         txt_rows: int = 10,
                         use_curl: bool = True) -> int:
    _ = datetime.strptime(ts_nodash, "%Y%m%dT%H%M%S")
    is_zip = url.lower().endswith(".zip")
    bin_path = f"{out_dir}/data_{ts_nodash}.{'zip' if is_zip else 'csv'}"
    txt_path = f"{out_dir}/preview_{ts_nodash}.txt"
    log_path = f"{out_dir}/debug_{ts_nodash}.log"

    def _log(s):
        with open(log_path, "a", encoding="utf-8") as lf:
            lf.write(s.rstrip() + "\n")

    _log(f"start ts={ts_nodash}")
    _log(f"url={url}")
    _log(f"is_zip={is_zip}")

    data_bytes = None
    if use_curl:
        try:
            cmd = ["curl","--fail","--location","--silent","--show-error","--connect-timeout","8","--max-time","45","--retry","2","--retry-delay","2",url]
            _log("curl_cmd=" + " ".join(cmd))
            r = subprocess.run(cmd, capture_output=True, timeout=50)
            if r.returncode == 0 and r.stdout:
                data_bytes = r.stdout if isinstance(r.stdout, bytes) else r.stdout.encode("utf-8","ignore")
                _log("curl_ok=1")
            else:
                _log(f"curl_failed rc={r.returncode} err={(r.stderr or b'').decode('utf-8','ignore').strip()}")
        except subprocess.TimeoutExpired:
            _log("curl_timeout")

    if data_bytes is None:
        try:
            _log("fallback_python_downloader=1")
            req = urllib.request.Request(url, headers={"User-Agent":"AirflowFetcher/1.0"})
            ctx = ssl.create_default_context()
            with urllib.request.urlopen(req, timeout=45, context=ctx) as resp:
                data_bytes = resp.read()
            _log("python_download_ok=1")
        except Exception as e:
            _log(f"python_download_error={repr(e)}")
            raise AirflowFailException(f"download failed: {e}")

    if not data_bytes:
        _log("empty_content")
        raise AirflowFailException("download returned empty content")

    with open(bin_path, "wb") as f:
        f.write(data_bytes)
    _log(f"file_saved={bin_path} size={len(data_bytes)}")

    try:
        rows = []
        if is_zip:
            with zipfile.ZipFile(io.BytesIO(data_bytes)) as z:
                members = [n for n in z.namelist() if n.lower().endswith((".txt",".csv"))]
                if not members:
                    raise AirflowFailException("zip has no TXT/CSV inside")
                members.sort()
                name = members[0]
                with z.open(name) as fh:
                    raw = fh.read()
                try:
                    csv_text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    csv_text = raw.decode("latin-1")
                buf = io.StringIO(csv_text)
        else:
            csv_text = data_bytes.decode("utf-8","ignore")
            buf = io.StringIO(csv_text)

        try:
            dialect = csv.Sniffer().sniff(buf.read(4096))
            buf.seek(0)
        except Exception:
            buf.seek(0)
            dialect = csv.excel
            dialect.delimiter = ';'

        rdr = csv.reader(buf, dialect)
        for i, row in enumerate(rdr):
            rows.append(row)
            if i >= max(1, txt_rows):
                break

        with open(txt_path, "w", encoding="utf-8") as f:
            for row in rows:
                f.write("|".join(str(x) for x in row) + "\n")
        _log(f"preview_saved={txt_path} rows_written={len(rows)} delimiter='{getattr(dialect,'delimiter',',')}'")
        return len(rows)
    except Exception as e:
        _log(f"preview_error={repr(e)}")
        raise AirflowFailException(f"preview failed: {e}")
