"""気象データの検証(2026-12-06、段階1)。旧 weather_daily.json と 直した weather_daily_v2.json、時間別(再解析)の突き合わせ。

使い方(fetch_weather_v2.py fetch が終わった後に):
  .venv/bin/python3 -m analytical_aI.analysis.weather_data_check
出力: (a) 降水セルの内訳(--/数値/品質記号/欠測)  (b) 旧との一致と、旧Noneの行のv2での内訳
      (c) 品質記号の件数  (d) 場ごとの 日別(気象庁) vs 時間別(再解析) の相関・降水の一致  (e) 観測所と競馬場の距離
"""
import json, os, sys, collections
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, os.path.join(root, "functions", "scrape"))
import fetch_weather_v2 as F

DATA = os.path.join(root, "data")
old = json.load(open(os.path.join(DATA, "weather_daily.json")))
new = json.load(open(os.path.join(DATA, "weather_daily_v2.json")))
hr = json.load(open(os.path.join(DATA, "weather_hourly.json")))
print(f"旧 {len(old)} 行 / v2 {len(new)} 行 / 時間別 {len(hr)} 行")

# (a) 降水セルの内訳(v2の全行。v2には前月も含む)
c = collections.Counter(); byv = collections.defaultdict(collections.Counter)
for k, r in new.items():
    s = r["precip_status"]
    if s == "value" and "precip" in r.get("flags", {}):
        s = "value+flag"
    c[s] += 1; byv[k[:2]][s] += 1
print("\n(a) 降水セルの内訳(v2)", dict(c), " 全", len(new))
print("  場別 降水='--'(無降水)の割合 / 欠測の割合:")
for v in sorted(byv):
    t = sum(byv[v].values()); print(f"   {v}: none {byv[v]['none']/t:.2f}  missing {byv[v]['missing']/t:.3f}  n={t}")

# (b) 旧との一致
cols = {"temp_mean": "temp_mean", "temp_max": "temp_max", "temp_min": "temp_min", "precip": "precip",
        "wind_speed": "wind_speed", "humidity": "humidity"}
print("\n(b) 旧の値がNoneでない行で、v2と一致するか(共通キー)")
common = [k for k in old if k in new]
print("  共通キー", len(common), " 旧のみ", len(old) - len(common), " v2のみ", len(new) - len(common))
for col in cols:
    n = mm = 0; ex = None
    for k in common:
        o = old[k].get(col); v = new[k].get(col)
        if o is not None:
            n += 1
            if v is None or abs(o - v) > 1e-9:
                mm += 1; ex = ex or (k, o, v)
    print(f"  {col}: 旧非None {n}  不一致 {mm}  例 {ex}")
nn = collections.Counter()
for k in common:
    if old[k].get("precip") is None:
        r = new[k]; nn[r["precip_status"] + ("+flag" if "precip" in r.get("flags", {}) else "")] += 1
print("  旧precipがNoneだった行のv2での内訳:", dict(nn), " (none=「--」無降水)")
new_pos = [k for k in common if old[k].get("precip") is None and new[k]["precip"] not in (None, 0.0)]
print("  旧None→v2が正の降水(品質記号付き数値の可能性):", len(new_pos), new_pos[:3])
# 旧Noneの気温・湿度・風
for col in ("temp_mean", "humidity", "wind_speed"):
    n_old = sum(1 for k in common if old[k].get(col) is None); n_new = sum(1 for k in common if new[k].get(col) is None)
    print(f"  {col} None: 旧 {n_old} → v2 {n_new}")

# (c) 品質記号
fl = collections.Counter()
for r in new.values():
    for col, s in r.get("flags", {}).items():
        fl[(col, s)] += 1
print("\n(c) 品質記号の件数(v2。列・記号):", dict(fl))
miss = collections.Counter()
for r in new.values():
    for col in ("temp_mean", "humidity", "wind_speed"):
        if r.get(col) is None:
            miss[col] += 1
print("    v2の欠測(None):", dict(miss))

# (d) 日別 vs 時間別
print("\n(d) 場ごとの 日別(気象庁v2) vs 時間別(再解析)。共通日数・相関(気温平均/湿度/降水)・降水の一致")
print("   場  n  r_temp  r_humid  r_precip  JMA>=1mmで再解析>=1mm  JMA<1mmで再解析>=1mm  JMA'--'で再解析>=1mm")
rows = []
for v in sorted({k[:2] for k in new}):
    T = []; H = []; P = []; Pj = []; none = []
    for k, r in new.items():
        if k[:2] != v or k not in hr:
            continue
        h = hr[k]
        if r["temp_mean"] is None or r["humidity"] is None or r["precip"] is None:
            continue
        T.append((r["temp_mean"], np.mean(h["t"]))); H.append((r["humidity"], np.mean(h["h"])))
        P.append((r["precip"], np.sum(h["p"]))); none.append(r["precip_status"] == "none")
    if len(T) < 30:
        print("  ", v, "n=", len(T), "(少ない)"); continue
    T, H, P = np.array(T), np.array(H), np.array(P); none = np.array(none)
    hi = P[:, 0] >= 1; lo = P[:, 0] < 1
    print(f"   {v} {len(T):5d}  {np.corrcoef(T.T)[0,1]:.3f}  {np.corrcoef(H.T)[0,1]:.3f}  {np.corrcoef(P.T)[0,1]:.3f}"
          f"     {(P[hi,1]>=1).mean():.2f}      {(P[lo,1]>=1).mean():.2f}     {(P[none,1]>=1).mean():.2f}")

# (e) 距離
print("\n(e) 観測所と競馬場の距離")
F.do_stations()
