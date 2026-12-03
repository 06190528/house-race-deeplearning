"""keibaodds時系列オッズの変動(直前の資金の流れ) × 市場残差の検定(事前登録は memos/WORKLOG.md 20261201夜)。
使い方: .venv/bin/python3 analytical_aI/analysis/odds_move_residual_screen.py [--dry]
  --dry: 件数の確認のみ(検定しない)。 前提: data/keibaodds_timeseries.json (parse_keibaodds_timeseries.pyで再生成) と data/cache/track_bias_features.pkl
"""
import json, os, sys, numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import track_bias_pace_screen as T
ts = json.load(open("data/keibaodds_timeseries.json"))
rows = []
for rid, r in ts.items():
    if not r["meta"]["has_final_label"]: continue
    for hn, h in r["horses"].items():
        fo = h["final"]["odds"]; a30 = (h["at_min_before"].get("30") or {}).get("odds"); e = h["early"]["odds"]
        if not fo or fo <= 0: continue
        rows.append(dict(race_id=rid, horse_number=float(hn), x1=np.log(a30 / fo) if a30 else np.nan,
                         x2=np.log(e / fo) if e and h["early"]["kind"] == "clock" else np.nan,
                         x3=np.log(h["last_move_ratio"]) if h.get("last_move_ratio") else np.nan))
o = pd.DataFrame(rows)
f = pd.read_pickle("data/cache/track_bias_features.pkl"); f = f[f.league == "JRA"].copy()
f["race_id"] = f["race_id"].astype(str); o["race_id"] = o["race_id"].astype(str)
m = f.merge(o, on=["race_id", "horse_number"], how="inner")
print(f"keibaodds馬={len(o)} 突合後={len(m)} レース={m.race_id.nunique()} x1有={m.x1.notna().sum()} x2有={m.x2.notna().sum()} x3有={m.x3.notna().sum()}")
if "--dry" in sys.argv: sys.exit()
for k, name in [("x1", "X1 30分前→最終"), ("x2", "X2 最古→最終"), ("x3", "X3 最後の2時点")]:
    T.CONTROLS[k] = []
    r = T.regress(m, k)
    print(name, "→", None if r is None else {a: (round(float(v), 3) if isinstance(v, (float, np.floating)) else v) for a, v in r.items() if a in ("N", "beta_pt_per_sd", "se_pt", "z", "MDE_pt", "n_races")})
