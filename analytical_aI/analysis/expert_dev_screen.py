"""Yahoo専門家4名の印を「人気で割り引いた」偏差 dev の第1段検定。事前登録は memos/WORKLOG.md 20261212。
使い方: .venv/bin/python3 analytical_aI/analysis/expert_dev_screen.py   (前提: data/yahoo_jra_pro.pkl, data/cache/track_bias_features.pkl)
dev = (4名の印スコアの平均) − (その人気順位の平均スコア)。印と人気だけで作る(勝敗は使わない)。
"""
import os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import track_bias_pace_screen as T
p = pd.read_pickle("data/yahoo_jra_pro.pkl"); p["horse_number"] = p["horse_number"].astype(float)
p["s"] = p[["m1", "m2", "m3", "m4"]].mean(axis=1)
f = pd.read_pickle("data/cache/track_bias_features.pkl"); f = f[f.league == "JRA"].copy()
f["date"] = f["date"].astype(str); f["horse_number"] = f["horse_number"].astype(float)
d = f.merge(p[["race_id", "horse_number", "s"]], on=["race_id", "horse_number"], how="inner")
d["pop"] = d["popularity"].clip(upper=12)
d["es"] = d.groupby("pop")["s"].transform("mean"); d["dev"] = d["s"] - d["es"]
print("結合: 馬 %d / レース %d / %s〜%s" % (len(d), d.race_id.nunique(), d.date.min(), d.date.max()))
print("人気別の平均スコアs:", d.groupby("pop")["s"].mean().round(2).to_dict()); print("corr(s, p_mkt)=%.3f corr(dev, p_mkt)=%.3f" % (d.s.corr(d.p_mkt), d.dev.corr(d.p_mkt)))
def show(name, sub):
    r = T.regress(sub, "dev"); print(name, "→", "不成立" if r is None else {k: round(v, 3) if isinstance(v, float) else v for k, v in r.items() if k in ("N", "beta_pt_per_sd", "se_pt", "z", "MDE_pt", "n_races")})
show("全期間", d); show("前半(<=2023)", d[d.date <= "20231231"]); show("後半(>=2024)", d[d.date >= "20240101"])
d["q"] = pd.qcut(d["dev"], 5, duplicates="drop"); print(d.groupby("q", observed=True).agg(N=("win", "size"), win=("win", "mean"), p_mkt=("p_mkt", "mean"), resid=("resid", "mean")).mul({"N": 1, "win": 100, "p_mkt": 100, "resid": 100}).round(2).to_string())
