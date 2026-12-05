#!/usr/bin/env python3
"""
競馬場ごとの時間別の気象(気温・湿度・降水・風速)を Open-Meteo の過去データAPI(ERA5再解析, 約10km格子)から取る。
注意: 気象庁のアメダスの実測ではなく再解析値。降水の有無・量は実測とずれうる(馬場の湿り具合の目安として使う)。
Stage1(生JSON保存): functions/scrape/weatherHourlyRawJson/<venue_code>_<年>.json  (既存はスキップ=再開可能。当年は毎回取り直す)
Stage2(パース): parse_weather_hourly.py → data/weather_hourly.json
使い方: .venv/bin/python3 functions/scrape/fetch_weather_hourly.py [開始年 終了年]   (既定 2016〜今年。逐次・1.2秒間隔)
429は60秒待って再試行(最大5回)。それでも駄目なら停止。
"""
import json, os, sys, time, datetime, urllib.request, urllib.error, urllib.parse
OUT = os.path.join(os.path.dirname(__file__), "weatherHourlyRawJson"); os.makedirs(OUT, exist_ok=True)
# venue_code: (緯度, 経度)  競馬場のおおよその位置(0.05度程度の誤差は、10km格子なので影響なし)
VENUES = {
    "01": (43.07, 141.33), "02": (41.78, 140.76), "03": (37.76, 140.48), "04": (37.95, 139.15), "05": (35.66, 139.48),
    "06": (35.72, 139.96), "07": (35.07, 136.99), "08": (34.91, 135.73), "09": (34.78, 135.36), "10": (33.84, 130.88),
    "30": (42.47, 142.05), "35": (39.68, 141.17), "36": (39.13, 141.14), "42": (35.85, 139.65), "43": (35.69, 139.99),
    "44": (35.59, 139.74), "45": (35.53, 139.70), "46": (36.65, 136.65), "47": (35.37, 136.77), "48": (35.08, 136.84),
    "50": (34.75, 135.41), "51": (34.82, 134.69), "54": (33.55, 133.55), "55": (33.30, 130.30),
}
VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
today = datetime.date.today()
y0, y1 = (int(sys.argv[1]), int(sys.argv[2])) if len(sys.argv) == 3 else (2016, today.year)
def get(url):
    for k in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "house-race-research"}), timeout=60) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429 and k < 4:
                print("429 待つ60秒", flush=True); time.sleep(60); continue
            print("停止:", e.code, url); sys.exit(1)
        except Exception as e:
            if k == 4: print("停止:", e); sys.exit(1)
            time.sleep(10)
n = 0
for y in range(y0, y1 + 1):
    end = min(datetime.date(y, 12, 31), today - datetime.timedelta(days=5))  # 再解析は数日遅れ
    if end < datetime.date(y, 1, 1): continue
    for v, (la, lo) in VENUES.items():
        p = os.path.join(OUT, f"{v}_{y}.json")
        if os.path.exists(p) and y < today.year: continue
        q = urllib.parse.urlencode({"latitude": la, "longitude": lo, "start_date": f"{y}-01-01", "end_date": end.isoformat(),
                                     "hourly": VARS, "timezone": "Asia/Tokyo"})
        d = get("https://archive-api.open-meteo.com/v1/archive?" + q)
        if "hourly" not in d: print("異常", v, y, str(d)[:200]); sys.exit(1)
        tmp = p + ".tmp"; open(tmp, "w").write(json.dumps(d)); os.replace(tmp, p); n += 1
        time.sleep(1.2)
    print(y, "完了 累計", n, flush=True)
