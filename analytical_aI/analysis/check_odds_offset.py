"""発走前に保存した単勝(m30/m10/m05/m02)が、keibaodds のどの時刻表示(clock)の値と合うかを調べる。締切の表示分数 K を決めるため。勝敗は読まない。
使い方(Windowsの本体フォルダ): .venv-win\\Scripts\\python.exe analytical_aI\\analysis\\check_odds_offset.py
"""
import json, os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.getcwd())
from functions.scrape import live_odds_to_O as L

ts = json.load(open("work_dnf/data/keibaodds_timeseries_nar.json", encoding="utf-8"))
live = {}
for day in sorted(os.listdir("functions/scrape/liveOddsRawData")):
    if day.isdigit():
        live.update(L.load_day(day, "functions/scrape/liveOddsRawData"))


def share(o):
    x = 1 / o
    return x / x.sum()


res = {k: [] for k in (30, 10, 5, 2)}
same52 = []
for rid, snaps in live.items():
    v = ts.get(rid)
    if not v:
        continue
    if 5 in snaps and 2 in snaps:
        a, b = snaps[5]["odds"], snaps[2]["odds"]
        ks = set(a) & set(b)
        same52.append(all(np.isclose(a[k], b[k]) for k in ks))
    lab = v["labels"]["tanpuku"]
    for k, s in snaps.items():
        cand = []
        for i, l in enumerate(lab):
            if l["kind"] != "clock" or l["min_before"] is None:
                continue
            pairs = [(s["odds"][int(n)], h["series"]["tanpuku"][i]) for n, h in v["horses"].items()
                     if int(n) in s["odds"] and len(h["series"]["tanpuku"]) > i and h["series"]["tanpuku"][i]]
            pairs = np.array([p for p in pairs if np.isfinite(p[0]) and p[0] > 0 and float(p[1]) > 0], dtype=float)
            if len(pairs) < 4:
                continue
            x, y = share(pairs[:, 0]), share(pairs[:, 1])
            cand.append((float(np.abs(np.log(x) - np.log(y)).mean()), l["min_before"], float(np.isclose(pairs[:, 0], pairs[:, 1]).mean())))
        if cand:
            d, mb, eq = min(cand)
            last = cand[-1]
            res[k].append((mb, s["mb"], d, eq, last[0], last[1]))
print("m05 と m02 が全頭同じレースの割合", round(float(np.mean(same52)), 3), "(", len(same52), "レース)")
for k, r in res.items():
    r = np.array(r, dtype=float)
    print(f"保存 m{k:02d}: {len(r)}レース / 実際の分前の中央値 {np.median(r[:, 1]):.1f} / 最も近い clock の表示分前 分位(25,50,75) {np.percentile(r[:, 0], [25, 50, 75]).tolist()}"
          f" / その差 {r[:, 2].mean():.3f} (同じ値の馬 {r[:, 3].mean():.2f}) / 最後の clock との差 {r[:, 4].mean():.3f}(表示 {np.median(r[:, 5]):.0f}分前)")
    print("   表示分前 − 実際の分前 の分位(25,50,75)", np.percentile(r[:, 0] - r[:, 1], [25, 50, 75]).round(1).tolist())
# K ごとに「K 分以上前の最後の clock が確定と全頭同じ」レースの割合(年別)
d = pd.read_pickle("work_dnf/data/cache/nar_t0.pkl")[["race_id", "horse_number", "date", "odds"]]
final = {r: dict(zip(g.horse_number, g.odds.astype(float))) for r, g in d.groupby(d.race_id.astype(str))}
for K in (0, 5, 10, 15):
    rows = []
    for rid, f in final.items():
        v = ts.get(rid)
        if not v:
            continue
        idx = [i for i, l in enumerate(v["labels"]["tanpuku"]) if l["kind"] == "clock" and (K == 0 or (l["min_before"] is not None and l["min_before"] >= K))]
        if not idx:
            continue
        i = idx[-1]
        eq = [np.isclose(float(h["series"]["tanpuku"][i]), f[int(n)]) for n, h in v["horses"].items()
              if int(n) in f and len(h["series"]["tanpuku"]) > i and h["series"]["tanpuku"][i]]
        if eq:
            rows.append((rid[:4], all(eq)))
    t = pd.DataFrame(rows, columns=["y", "e"])
    print(f"K={K}: 全頭が確定と同じレースの割合 {t.e.mean():.3f}  年別 {t.groupby('y').e.mean().round(3).to_dict()}")
