import gzip, json, os, re, ssl, threading, urllib.request
from http.client import HTTPSConnection
from datetime import datetime, timedelta
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from concurrent.futures import ThreadPoolExecutor

S = chr(47)
JMA_DOMAIN = "www.data.jma.go.jp"
JMA_HOST = "https:" + S + S + JMA_DOMAIN
AMEDAS_HOST = "https:" + S + S + "www.jma.go.jp"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
META_FILE = os.path.join(BASE_DIR, "jma_station_meta.json")
CACHE_DIR = os.path.join(BASE_DIR, "jma_cache")
os.makedirs(CACHE_DIR, exist_ok=True)
CACHE = {}
DAILY_MONTH_CACHE = {}
PDF_CACHE = {}
PROGRESS = {"done": 0, "total": 0, "date": ""}
ST_META = None
_TLS_LOCAL = threading.local()
_SSL_CTX = ssl.create_default_context()

def fast_jma_get(path_and_query, timeout=10):
    conn = getattr(_TLS_LOCAL, "conn", None)
    for _ in range(2):
        try:
            if conn is None:
                conn = HTTPSConnection(JMA_DOMAIN, timeout=timeout, context=_SSL_CTX)
                _TLS_LOCAL.conn = conn
            conn.request("GET", path_and_query, headers={"User-Agent": "Mozilla/5.0", "Connection": "keep-alive"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status == 200:
                return raw.decode("utf-8", errors="ignore")
            return ""
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            conn = None
            _TLS_LOCAL.conn = None
    return ""

DAILY_MONTH_CACHE = {}
PDF_CACHE = {}
PROGRESS = {"done": 0, "total": 0, "date": ""}
ST_META = None


WIND_MAP = {
    "静穏": 0, "北北東": 1, "北東": 2, "東北東": 3, "東": 4, "東南東": 5,
    "南東": 6, "南南東": 7, "南": 8, "南南西": 9, "南西": 10, "西南西": 11,
    "西": 12, "西北西": 13, "北西": 14, "北北西": 15, "北": 16
}

def fetch_pref_stations(prec_no):
    path = "stats" + S + "etrn" + S + "select" + S + "prefecture.php"
    url = f"{JMA_HOST}{S}{path}?prec_no={prec_no}&block_no=&year=&month=&day=&view="
    found = []
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        html = urllib.request.urlopen(req, timeout=12).read().decode("utf-8", errors="ignore")
        for m in re.finditer(r"viewPoint\(\s*'([sa])'\s*,\s*'(\d+)'\s*,\s*'([^']+)'", html):
            found.append((prec_no, m.group(2), m.group(1), m.group(3)))
    except Exception:
        pass
    return found

def load_station_meta():
    global ST_META
    if ST_META is not None:
        return ST_META

    url_tbl = AMEDAS_HOST + S + "bosai" + S + "amedas" + S + "const" + S + "amedastable.json"
    tbl = json.loads(urllib.request.urlopen(url_tbl, timeout=15).read().decode("utf-8"))

    if os.path.exists(META_FILE):
        try:
            with open(META_FILE, "r", encoding="utf-8") as f:
                meta = json.load(f)
            if len(meta) > 500:
                print(f"観測所メタデータ読込完了（キャッシュ利用）: {len(meta)} 地点")
                ST_META = (tbl, meta)
                return ST_META
        except Exception:
            pass

    print("気象庁公式から全国観測所コード表を初回生成中...")
    pref_url = f"{JMA_HOST}{S}stats{S}etrn{S}select{S}prefecture00.php"
    req = urllib.request.Request(pref_url, headers={"User-Agent": "Mozilla/5.0"})
    phtml = urllib.request.urlopen(req, timeout=15).read().decode("utf-8", errors="ignore")
    precs = sorted(set(re.findall(r"prec_no=(\d+)", phtml)))

    name_to_ids = {}
    for aid, v in tbl.items():
        name_to_ids.setdefault(v.get("kjName", ""), []).append((aid, v))

    meta = {}
    with ThreadPoolExecutor(max_workers=16) as ex:
        for st_list in ex.map(fetch_pref_stations, precs):
            for prec_no, bno, stype, name in st_list:
                cands = name_to_ids.get(name, [])
                if len(cands) == 1:
                    meta[cands[0][0]] = {"prec": prec_no, "block": bno, "type": stype}
                elif len(cands) > 1:
                    best_aid = cands[0][0]
                    for cid, _ in cands:
                        if cid[:2] == prec_no[:2]:
                            best_aid = cid
                            break
                    meta[best_aid] = {"prec": prec_no, "block": bno, "type": stype}

    if len(meta) > 500:
        try:
            with open(META_FILE, "w", encoding="utf-8") as f:
                json.dump(meta, f, ensure_ascii=False)
        except Exception:
            pass

    print(f"観測所メタデータ読込完了: {len(meta)} 地点")
    ST_META = (tbl, meta)
    return ST_META

def fetch_one_station(args):
    aid, info, y, m, d, need_daily = args
    rel_url = f"{S}stats{S}etrn{S}view{S}hourly_{info['type']}1.php?prec_no={info['prec']}&block_no={info['block']}&year={y}&month={m}&day={d}&view="
    empty_ext = {"maxTemp": None, "maxTempTime": "", "minTemp": None, "minTempTime": ""}
    m_key = f"{aid}_{y}_{m:02d}"

    if need_daily and m_key not in DAILY_MONTH_CACHE:
        d_rel = f"{S}stats{S}etrn{S}view{S}daily_{info['type']}1.php?prec_no={info['prec']}&block_no={info['block']}&year={y}&month={m}&day=&view="
        month_map = {}
        d_html = fast_jma_get(d_rel, timeout=10)
        if d_html:
            for tr in re.findall(r'<tr class="mtx"[^>]*>(.*?)<' + chr(47) + 'tr>', d_html, re.S):
                tds = [re.sub(r'<[^>]+>', '', td).strip() for td in re.findall(r'<td[^>]*>(.*?)<' + chr(47) + 'td>', tr, re.S)]
                if tds and tds[0].isdigit():
                    day_num = int(tds[0])
                    def d_f(idx):
                        if idx >= len(tds):
                            return None
                        v = re.sub(r'[^\d.\-]', '', tds[idx])
                        try:
                            return float(v)
                        except Exception:
                            return None
                    def d_t(idx):
                        if idx >= len(tds):
                            return ""
                        m_t = re.search(r'(\d{1,2}:\d{2})', tds[idx])
                        return m_t.group(1) if m_t else ""
                    if info["type"] == "s":
                        month_map[day_num] = {"maxTemp": d_f(11), "maxTempTime": d_t(12), "minTemp": d_f(13), "minTempTime": d_t(14)}
                    else:
                        month_map[day_num] = {"maxTemp": d_f(7), "maxTempTime": d_t(8), "minTemp": d_f(9), "minTempTime": d_t(10)}
            if len(DAILY_MONTH_CACHE) > 8000:
                DAILY_MONTH_CACHE.clear()
            DAILY_MONTH_CACHE[m_key] = month_map

    daily_ext = DAILY_MONTH_CACHE.get(m_key, {}).get(d, empty_ext)

    html = fast_jma_get(rel_url, timeout=10)
    if not html:
        return aid, ({}, daily_ext)
    try:
        rows = re.findall(r'<tr class="mtx"[^>]*>(.*?)<' + chr(47) + 'tr>', html, re.S)
        hourly = {}
        for tr in rows:
            tds = [re.sub(r'<[^>]+>', '', td).strip() for td in re.findall(r'<td[^>]*>(.*?)<' + chr(47) + 'td>', tr, re.S)]
            if not tds or not tds[0].isdigit():
                continue
            hr = int(tds[0])
            def to_f(idx):
                if idx >= len(tds):
                    return None
                v = re.sub(r'[^\d.\-]', '', tds[idx])
                try:
                    return float(v)
                except Exception:
                    return None
            if info["type"] == "s":
                rain, temp, wind, wdir, snow = to_f(3), to_f(4), to_f(8), (tds[9] if len(tds) > 9 else ""), to_f(12)
            else:
                rain, temp, wind, wdir, snow = to_f(1), to_f(2), to_f(5), (tds[6] if len(tds) > 6 else ""), to_f(10)
            hourly[hr] = {
                "rain": rain if rain is not None else 0.0,
                "temp": temp,
                "wind": wind,
                "wdir": WIND_MAP.get(wdir.replace(")", "").replace("]", ""), 0),
                "snow": snow
            }
        return aid, (hourly, daily_ext)
    except Exception:
        return aid, ({}, daily_ext)

def get_day_data(date_str, need_daily=False):
    cached = CACHE.get(date_str)
    if cached is not None and (not need_daily or cached.get("_has_daily")):
        return cached

    cache_file = os.path.join(CACHE_DIR, f"{date_str}.json")
    if os.path.exists(cache_file):
        try:
            with open(cache_file, "r", encoding="utf-8") as f:
                disk_data = json.load(f)
            if not need_daily or disk_data.get("_has_daily"):
                fixed = {int(k) if k.isdigit() else k: v for k, v in disk_data.items()}
                CACHE[date_str] = fixed
                print(f"[{date_str}] ローカルキャッシュから即座に読込完了！")
                return fixed
        except Exception:
            pass

    y, m, d = map(int, date_str.split("-"))
    tbl, meta = load_station_meta()
    tasks = [(aid, meta[aid], y, m, d, need_daily) for aid in tbl if aid in meta]
    PROGRESS["date"] = date_str
    PROGRESS["done"] = 0
    PROGRESS["total"] = len(tasks)
    print(f"[{date_str}] 気象庁過去データ取得開始（全{len(tasks)}地点, daily={need_daily}）...")

    def time_to_mins(t_str):
        if not t_str or ":" not in t_str:
            return None
        try:
            hh, mm = map(int, t_str.split(":"))
            return hh * 60 + mm
        except Exception:
            return None

    day_result = {h: {} for h in range(1, 25)}
    workers = 20 if os.environ.get("RENDER") else 28
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for aid, res_pair in ex.map(fetch_one_station, tasks):
            PROGRESS["done"] += 1
            hourly, daily_ext = res_pair
            d_max_t = daily_ext.get("maxTemp")
            d_max_s = daily_ext.get("maxTempTime", "")
            d_max_m = time_to_mins(d_max_s)
            d_min_t = daily_ext.get("minTemp")
            d_min_s = daily_ext.get("minTempTime", "")
            d_min_m = time_to_mins(d_min_s)

            cur_max = None
            cur_max_s = ""
            cur_min = None
            cur_min_s = ""

            for hr in range(1, 25):
                vals = hourly.get(hr)
                if not vals:
                    continue
                t = vals.get("temp")
                if t is not None:
                    h_label = f"{hr:02d}:00"
                    if cur_max is None or t > cur_max:
                        cur_max = t
                        cur_max_s = h_label
                    if cur_min is None or t < cur_min:
                        cur_min = t
                        cur_min_s = h_label

                limit_m = hr * 60
                if d_max_t is not None and d_max_m is not None and d_max_m <= limit_m:
                    use_max, use_max_s = d_max_t, d_max_s
                else:
                    use_max, use_max_s = cur_max, cur_max_s

                if d_min_t is not None and d_min_m is not None and d_min_m <= limit_m:
                    use_min, use_min_s = d_min_t, d_min_s
                else:
                    use_min, use_min_s = cur_min, cur_min_s

                rec = {k: v for k, v in vals.items() if v is not None}
                if use_max is not None:
                    rec["maxTemp"] = use_max
                    if use_max_s:
                        rec["maxTempTime"] = use_max_s
                if use_min is not None:
                    rec["minTemp"] = use_min
                    if use_min_s:
                        rec["minTempTime"] = use_min_s
                day_result[hr][aid] = rec
    day_result["_has_daily"] = need_daily
    if len(CACHE) > 20:
        CACHE.clear()
    CACHE[date_str] = day_result
    try:
        with open(cache_file, "w", encoding="utf-8") as f:
            json.dump(day_result, f, ensure_ascii=False)
    except Exception:
        pass
    PROGRESS["done"] = 0
    PROGRESS["total"] = 0
    print(f"[{date_str}] 取得完了！")
    return day_result



def fetch_short_forecast_pdf(dt_str):
    if dt_str in PDF_CACHE:
        return PDF_CACHE[dt_str], f"tkaisetu_{dt_str}.pdf"
    try:
        y, m, d, hh = map(int, dt_str.split("-"))
        target_dt = datetime(y, m, d, hh)
    except Exception:
        return None, "Invalid dt format"

    if target_dt.hour >= 15:
        slot_dt = target_dt.replace(hour=15, minute=40)
    elif target_dt.hour >= 3:
        slot_dt = target_dt.replace(hour=3, minute=40)
    else:
        slot_dt = (target_dt - timedelta(days=1)).replace(hour=15, minute=40)

    ymdhm = slot_dt.strftime("%Y%m%d%H%M")
    latest_url = f"{JMA_HOST}{S}yoho{S}data{S}jishin{S}kaisetsu_tanki_latest.pdf"
    alt_latest = f"{AMEDAS_HOST}{S}bosai{S}forecast{S}data{S}kaisetsu{S}tanki_latest.pdf"
    arch_url = f"https:{S}{S}n-kishou.com{S}ee{S}image4{S}lfax{S}tkaisetu_{ymdhm}.pdf"

    now_jst = datetime.utcnow() + timedelta(hours=9)
    if (now_jst - target_dt).total_seconds() <= 24 * 3600:
        urls = [latest_url, alt_latest, arch_url]
    else:
        urls = [arch_url]
    for u in urls:
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            data = urllib.request.urlopen(req, timeout=12).read()
            if data.startswith(b"%PDF"):
                if len(PDF_CACHE) >= 30:
                    PDF_CACHE.pop(next(iter(PDF_CACHE)))
                PDF_CACHE[dt_str] = data
                return data, f"tkaisetu_{ymdhm}.pdf"
        except Exception:
            continue
    return None, "PDF not found"

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP" + chr(47) + "1.1"
    def do_GET(self):

        parsed = urlparse(self.path)
        if parsed.path == S:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write("JMA Bridge Server OK v2".encode("utf-8"))
        elif parsed.path == S + "jma_progress":
            body = json.dumps(PROGRESS, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == S + "jma_short_pdf":
            qs = parse_qs(parsed.query)
            dt_str = qs.get("dt", [""])[0]
            pdf_bytes, info = fetch_short_forecast_pdf(dt_str)
            if pdf_bytes is None:
                self.send_response(404)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(json.dumps({"ok": False, "error": info}).encode("utf-8"))
            else:
                self.send_response(200)
                self.send_header("Content-Type", "application/pdf")
                self.send_header("Content-Disposition", f'inline; filename="{info}"')
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(pdf_bytes)

        elif parsed.path == S + "jma_past_day":
            qs = parse_qs(parsed.query)
            q_date = qs.get("date", [""])[0]
            need_daily = (qs.get("daily", ["0"])[0] == "1")
            try:
                day_map = get_day_data(q_date, need_daily=need_daily)
                raw_bytes = json.dumps({"ok": True, "days": day_map}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                use_gzip = "gzip" in self.headers.get("Accept-Encoding", "")
                body = gzip.compress(raw_bytes, compresslevel=6) if use_gzip else raw_bytes
                self.send_response(200)
                self.send_header("Content-Type", "application" + chr(47) + "json; charset=utf-8")
                if use_gzip:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()

            except Exception as e:
                self.send_response(500)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(json.dumps({"ok": False, "error": str(e)}).encode("utf-8"))
        elif parsed.path == S + "jma_past":
            qs = parse_qs(parsed.query)
            dt_str = qs.get("dt", [""])[0]
            try:
                y, m, d, hh = map(int, dt_str.split("-"))
                target = datetime(y, m, d, hh)
                if target.hour == 0:
                    q_date = (target - timedelta(days=1)).strftime("%Y-%m-%d")
                    q_hr = 24
                else:
                    q_date = target.strftime("%Y-%m-%d")
                    q_hr = target.hour
                data = get_day_data(q_date).get(q_hr, {})
                body = json.dumps({"ok": True, "data": data}, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(body)
            except Exception as e:
                self.send_response(500)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(json.dumps({"ok": False, "error": str(e)}).encode("utf-8"))
        else:
            self.send_response(404)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == S + "jma_clear_cache":
            CACHE.clear()
            DAILY_MONTH_CACHE.clear()
            try:
                for fn in os.listdir(CACHE_DIR):
                    if fn.endswith(".json"):
                        os.remove(os.path.join(CACHE_DIR, fn))
                print("ページ終了に伴いローカルキャッシュを自動削除しました")
            except Exception:
                pass
            self.send_response(200)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    load_station_meta()
    port = int(os.environ.get("PORT", 8765))
    print(f"Server running on port {port}")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
