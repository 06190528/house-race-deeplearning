#!/usr/bin/env python3
"""
weatherHourlyRawJson/<venue>_<年>.json(fetch_weather_hourly.pyの生JSON)を、data/weather_hourly.json にまとめる(Stage2)。
出力: {"<venue_code>_<YYYYMMDD>": {"t": [24点の気温℃], "h": [湿度%], "p": [降水mm/h], "w": [風速m/s(10m)]}}  (時刻は0〜23時のJST。欠けはnull)
使い方: .venv/bin/python3 functions/scrape/parse_weather_hourly.py
"""
import glob, json, os
HERE = os.path.dirname(__file__)
out = {}
for f in sorted(glob.glob(os.path.join(HERE, "weatherHourlyRawJson", "*.json"))):
    v = os.path.basename(f).split("_")[0]
    h = json.load(open(f))["hourly"]
    days = {}
    for i, t in enumerate(h["time"]):
        d = t[:10].replace("-", "")
        e = days.setdefault(d, {"t": [], "h": [], "p": [], "w": []})
        e["t"].append(h["temperature_2m"][i]); e["h"].append(h["relative_humidity_2m"][i])
        e["p"].append(h["precipitation"][i]); e["w"].append(h["wind_speed_10m"][i])
    for d, e in days.items():
        if len(e["t"]) == 24:
            out[f"{v}_{d}"] = e
p = os.path.join(HERE, "..", "..", "data", "weather_hourly.json")
json.dump(out, open(p, "w"), separators=(",", ":"))
print(len(out), "日×場 →", os.path.abspath(p), round(os.path.getsize(p) / 1e6, 1), "MB")
