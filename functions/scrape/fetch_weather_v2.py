#!/usr/bin/env python3
"""
気象庁の日別値(daily_s1)を取り直す v2。weather_daily.json(旧)の誤りを直した版。 元の weather_daily.json は残す。

旧版(fetch_weather.py)の問題(2026-12-06 検証):
  (1) 「--」(=現象なし。降水なら無降水)を None にしていた。降水の None 44% の正体はほぼこれ。
  (2) 数値に付く品質記号( ")" 準正常 / "]" 資料不足値 / "#" 品質に問題 / "*" 等)で float() が失敗し None になる可能性。
  (3) 函館(02)・北九州(10)・浦河(30)の観測所コードが誤りで、全期間が空。
      正: 函館 prec23/47430、北九州 prec82/47809、浦河 prec22/47426。
  (4) 欠測("///")と無降水("--")を区別していなかった。

段階1: 生HTMLを保存 functions/scrape/weatherRawHtmlData/<prec>_<block>_<yyyy>_<mm>.html (既存はスキップ=再開可)
段階2: パースして data/weather_daily_v2.json  {"VV_YYYYMMDD": {temp_mean,temp_max,temp_min,humidity,humidity_min,
        wind_speed,wind_max,precip,precip_1h,precip_10m, precip_status, flags:{列:記号}}}
        precip_status: "none"(--=無降水) / "value"(数値、0.0は0.5mm未満の降水) / "missing"(///等=欠測) / "other"
        precip は none のとき 0.0 を入れる(欠測のときだけ None)。他の列は 数値 or None(欠測)。

使い方(プロジェクトルートで):
  .venv/bin/python3 functions/scrape/fetch_weather_v2.py fetch      # 段階1+2 (約1,000か月 x 1.5秒 ≒ 25分。再開可)
  .venv/bin/python3 functions/scrape/fetch_weather_v2.py parse      # 段階2のみ(保存済みHTMLから)
  .venv/bin/python3 functions/scrape/fetch_weather_v2.py stations   # 観測所と競馬場の距離の一覧
"""
import os, re, sys, json, time, math, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
HTML_DIR = os.path.join(HERE, "weatherRawHtmlData")
DATA = os.path.join(HERE, "..", "..", "data")
OUT = os.path.join(DATA, "weather_daily_v2.json")
SLEEP = 1.5

# 競馬場 → (prec_no, block_no, 観測所名, 観測所の緯度, 経度)  観測所の座標は概略(±0.05°)
STATION = {
    "01": (14, 47412, "札幌", 43.06, 141.33), "02": (23, 47430, "函館", 41.82, 140.75),
    "03": (36, 47595, "福島", 37.75, 140.47), "04": (54, 47604, "新潟", 37.91, 139.05),
    "05": (44, 47662, "東京", 35.69, 139.75), "06": (45, 47682, "千葉", 35.60, 140.10),
    "07": (51, 47636, "名古屋", 35.17, 136.97), "08": (61, 47759, "京都", 35.01, 135.73),
    "09": (63, 47770, "神戸", 34.70, 135.21), "10": (82, 47809, "北九州", 33.88, 130.88),
    "30": (22, 47426, "浦河", 42.17, 142.78), "35": (33, 47584, "盛岡", 39.70, 141.17),
    "36": (33, 47584, "盛岡", 39.70, 141.17), "42": (43, 47626, "熊谷", 36.15, 139.38),
    "43": (45, 47682, "千葉", 35.60, 140.10), "44": (44, 47662, "東京", 35.69, 139.75),
    "45": (46, 47670, "横浜", 35.44, 139.65), "46": (56, 47605, "金沢", 36.59, 136.63),
    "47": (52, 47632, "岐阜", 35.40, 136.76), "48": (51, 47636, "名古屋", 35.17, 136.97),
    "50": (63, 47770, "神戸", 34.70, 135.21), "51": (63, 47769, "姫路", 34.84, 134.68),
    "54": (74, 47893, "高知", 33.57, 133.55), "55": (85, 47813, "佐賀", 33.27, 130.31),
}
TRACK = {  # 競馬場の位置(fetch_weather_hourly.py と同じ)
    "01": (43.07, 141.33), "02": (41.78, 140.76), "03": (37.76, 140.48), "04": (37.95, 139.15), "05": (35.66, 139.48),
    "06": (35.72, 139.96), "07": (35.07, 136.99), "08": (34.91, 135.73), "09": (34.78, 135.36), "10": (33.84, 130.88),
    "30": (42.47, 142.05), "35": (39.68, 141.17), "36": (39.13, 141.14), "42": (35.85, 139.65), "43": (35.69, 139.99),
    "44": (35.59, 139.74), "45": (35.53, 139.70), "46": (36.65, 136.65), "47": (35.37, 136.77), "48": (35.08, 136.84),
    "50": (34.75, 135.41), "51": (34.82, 134.69), "54": (33.55, 133.55), "55": (33.30, 130.30),
}
# 列: [0]日 [1,2]気圧 [3]降水合計 [4]1h最大 [5]10分最大 [6]気温平均 [7]最高 [8]最低 [9]湿度平均 [10]湿度最小
#     [11]平均風速 [12]最大風速 ...
COLS = {"precip": 3, "precip_1h": 4, "precip_10m": 5, "temp_mean": 6, "temp_max": 7, "temp_min": 8,
        "humidity": 9, "humidity_min": 10, "wind_speed": 11, "wind_max": 12}


def km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (*a, *b))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def clean(s):
    s = re.sub(r"<[^>]+>", "", s)
    return s.replace("&nbsp;", "").replace("\n", "").replace("\r", "").strip()


def parse_cell(s):
    """-> (値 or None, 種別, 記号). 種別: value / none(--) / missing(///,空,×) """
    s = s.strip()
    if s == "--":
        return None, "none", ""
    m = re.fullmatch(r"(-?\d+(?:\.\d+)?)\s*([)\]#*]?)", s)
    if m:
        return float(m.group(1)), "value", m.group(2)
    return None, "missing", s


def parse_html(html):
    out = {}
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S):
        cells = [clean(c) for c in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)]
        if len(cells) < 13:
            continue
        try:
            day = int(cells[0])
        except ValueError:
            continue
        if not 1 <= day <= 31:
            continue
        rec, flags = {}, {}
        for name, i in COLS.items():
            v, kind, fl = parse_cell(cells[i])
            if name == "precip":
                rec["precip_status"] = kind if kind != "missing" else "missing"
                rec[name] = 0.0 if kind == "none" else v
                rec["precip_raw"] = cells[i]
            else:
                rec[name] = 0.0 if (kind == "none" and name in ("precip_1h", "precip_10m")) else v
            if fl:
                flags[name] = fl
        if flags:
            rec["flags"] = flags
        out[day] = rec
    return out


def months():
    rd = json.load(open(os.path.join(DATA, "race_dates.json")))
    need = set()
    for rid, d in rd.items():
        v = rid[4:6]
        if v in STATION:
            p, b = STATION[v][:2]
            y, m = int(d[:4]), int(d[4:6])
            need.add((p, b, f"{y:04d}", f"{m:02d}"))
            y2, m2 = (y, m - 1) if m > 1 else (y - 1, 12)   # 前3日の降水のため、前の月も取る
            need.add((p, b, f"{y2:04d}", f"{m2:02d}"))
    return sorted(need)


def path(p, b, y, m):
    return os.path.join(HTML_DIR, f"{p}_{b}_{y}_{m}.html")


def fetch(p, b, y, m):
    u = (f"https://www.data.jma.go.jp/stats/etrn/view/daily_s1.php?prec_no={p}&block_no={b}"
         f"&year={y}&month={int(m)}&day=&view=")
    for k in range(3):
        try:
            return urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}),
                                          timeout=30).read().decode("utf-8", "ignore")
        except Exception as e:
            print("  retry", e, flush=True); time.sleep(10)
    return None


def do_fetch():
    os.makedirs(HTML_DIR, exist_ok=True)
    ms = months()
    print(f"{len(ms)} station-months", flush=True)
    for i, (p, b, y, m) in enumerate(ms):
        fp = path(p, b, y, m)
        if os.path.exists(fp):
            continue
        h = fetch(p, b, y, m)
        if h is None:
            print("fail", p, b, y, m, flush=True); continue
        if "data_0_0" not in h:
            print("no table", p, b, y, m, len(h), flush=True)  # 観測所なし/期間外。空ファイルとして記録
        open(fp + ".tmp", "w").write(h); os.replace(fp + ".tmp", fp)
        if i % 50 == 0:
            print(i, len(ms), flush=True)
        time.sleep(SLEEP)


def do_parse():
    res = {}
    for v, (p, b, *_r) in STATION.items():
        pass
    rd = json.load(open(os.path.join(DATA, "race_dates.json")))
    need = {}
    for rid, d in rd.items():
        v = rid[4:6]
        if v in STATION:
            y, m = int(d[:4]), int(d[4:6])
            need.setdefault(v, set()).add((f"{y:04d}", f"{m:02d}"))
            need[v].add((f"{y:04d}", f"{m - 1:02d}") if m > 1 else (f"{y - 1:04d}", "12"))
    nm = 0
    for v, ym in need.items():
        p, b = STATION[v][:2]
        for y, m in sorted(ym):
            fp = path(p, b, y, m)
            if not os.path.exists(fp):
                continue
            nm += 1
            for day, rec in parse_html(open(fp, encoding="utf-8", errors="ignore").read()).items():
                res[f"{v}_{y}{m}{day:02d}"] = rec
    json.dump(res, open(OUT + ".tmp", "w"), ensure_ascii=False)
    os.replace(OUT + ".tmp", OUT)
    print(f"saved {OUT}: {len(res)} rows from {nm} months")


def do_stations():
    print("場 観測所 距離km")
    for v in sorted(STATION):
        s = STATION[v]
        print(v, s[2], round(km(TRACK[v], (s[3], s[4])), 1))


if __name__ == "__main__":
    {"fetch": lambda: (do_fetch(), do_parse()), "parse": do_parse, "stations": do_stations}[sys.argv[1]]()
