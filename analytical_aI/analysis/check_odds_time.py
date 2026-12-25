"""学習の odds_pre(keibaodds の最後の clock)が、発走前に保存した単勝(liveOddsRawData)とどれだけ合うか。締切後の値の混入の確認。
使い方(Windowsの本体フォルダ): .venv-win\\Scripts\\python.exe analytical_aI\\analysis\\check_odds_time.py
入力: work_dnf/data/cache/nar_t0.pkl(odds_pre と確定 odds)、functions/scrape/liveOddsRawData(live_odds_to_O.load_day)。勝敗は読まない。
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.getcwd())
from functions.scrape import live_odds_to_O as L

d = pd.read_pickle("work_dnf/data/cache/nar_t0.pkl")
d = d[d["date"] >= "2026-12-14"][["race_id", "horse_number", "date", "odds_pre", "odds"]].copy(); d["race_id"] = d.race_id.astype(str)
parts = []
for day in sorted(d.date.dt.strftime("%Y%m%d").unique()):
    if not os.path.isdir(os.path.join("functions/scrape/liveOddsRawData", day)):
        continue
    parts.append(L.make_live_O(L.load_day(day, "functions/scrape/liveOddsRawData"))[0])
x = pd.concat(parts); x["race_id"] = x.race_id.astype(str)
m = d.merge(x[["race_id", "horse_number", "o_last"]], on=["race_id", "horse_number"]).dropna(subset=["o_last", "odds_pre", "odds"])
for c in ("o_last", "odds_pre", "odds"):
    m[c] = m[c].astype(float)
share = lambda o: (1 / o) / (1 / o).groupby(m.race_id).transform("sum")
s = {c: share(m[c]) for c in ("o_last", "odds_pre", "odds")}
print("レース", m.race_id.nunique(), "頭", len(m), "日", sorted(m.date.dt.strftime("%m%d").unique()))
for a, b in (("o_last", "odds_pre"), ("o_last", "odds"), ("odds_pre", "odds")):
    print(f"{a} と {b}: 同じ値の馬 {np.isclose(m[a], m[b]).mean():.3f} / 占有率のlog差の絶対値の平均 {np.abs(np.log(s[a]) - np.log(s[b])).mean():.4f}")
same = pd.Series(np.isclose(m.odds_pre, m.odds), index=m.index).groupby(m.race_id).all()
q = m[m.race_id.isin(same[same].index)]
print(f"odds_pre が全頭 確定と同じレース {int(same.sum())}: そのうち発走前の保存も同じ値の馬 {np.isclose(q.o_last, q.odds).mean():.3f}")

# 最後の clock が発走の何分前か(取得元の表示)と、保存の実際の時刻
import json
ts = json.load(open("work_dnf/data/keibaodds_timeseries_nar.json", encoding="utf-8"))
mb = []
for rid, v in ts.items():
    c = [l for l in v["labels"]["tanpuku"] if l["kind"] == "clock"]
    if c and c[-1].get("min_before") is not None:
        mb.append(c[-1]["min_before"])
mb = np.array(mb, dtype=float)
print("最後の clock の min_before: レース", len(mb), "分位(5,25,50,75,95)", np.percentile(mb, [5, 25, 50, 75, 95]).tolist(), "0以下の割合", float((mb <= 0).mean()))
ids = [r for r in m.race_id.unique() if r in ts]
for r in ids[:4]:
    print(r, [(l.get("label"), l.get("min_before")) for l in ts[r]["labels"]["tanpuku"]][-5:])
races = {}
for day in ("20261214", "20261215", "20261216", "20261217"):
    races.update(L.load_day(day, "functions/scrape/liveOddsRawData"))
for k in (10, 5, 2):
    z = [s[k]["mb"] for s in races.values() if k in s]
    print(f"保存 m{k:02d}: 実際の分前の中央値 {np.median(z):.2f} 件 {len(z)}")
