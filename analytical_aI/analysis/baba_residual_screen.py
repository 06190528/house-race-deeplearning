"""JRA 馬場指標(クッション値・含水率) × 脚質/内外 の市場残差検定(事前登録は memos/WORKLOG.md 20261201夜)。
使い方: .venv/bin/python3 analytical_aI/analysis/baba_residual_screen.py   (data/jra_baba.csv と data/cache/track_bias_features.pkl が必要)
"""
import os, sys, numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import track_bias_pace_screen as T
VEN = {"sapporo":"01","hakodate":"02","fukushima":"03","niigata":"04","tokyo":"05","nakayama":"06","chukyo":"07","kyoto":"08","hanshin":"09","kokura":"10"}
b = pd.read_csv("data/jra_baba.csv", dtype={"date": str, "venue": str}); b["venue"] = b["venue"].map(VEN)
b["turf_m"] = b[["turf_goal", "turf_4c"]].mean(axis=1); b["dirt_m"] = b[["dirt_goal", "dirt_4c"]].mean(axis=1)
b = b.drop_duplicates(["date", "venue"])
for c in ["cushion", "turf_m", "dirt_m"]:
    g = b.groupby("venue")[c]; b[c + "_z"] = (b[c] - g.transform("mean")) / b[c].std()
f = pd.read_pickle("data/cache/track_bias_features.pkl"); f["date"] = f["date"].astype(str)
f = f[f.league == "JRA"].merge(b[["date", "venue", "cushion_z", "turf_m_z", "dirt_m_z"]], on=["date", "venue"], how="left")
f["sgn_in"] = 2 * f["inside"] - 1
print("JRA馬 N=%d、馬場指標あり: cushion %.1f%% turf %.1f%% dirt %.1f%%" % (len(f), f.cushion_z.notna().mean()*100, f.turf_m_z.notna().mean()*100, f.dirt_m_z.notna().mean()*100))
H = [("H1 芝 クッション×前有利", "ターフ", "cushion_z", "x_style"), ("H2 芝 含水率×前有利", "ターフ", "turf_m_z", "x_style"),
     ("H3 ダ 含水率×前有利", "ダ", "dirt_m_z", "x_style"), ("H4 芝 含水率×内外", "ターフ", "turf_m_z", "sgn_in")]
T.CONTROLS.update({"h": ["x_style"], "h_in": ["inside"]})
for name, tt, col, ia in H:
    sub = f[f.track_type.isin(["芝", "ターフ"] if tt == "ターフ" else ["ダ"])].dropna(subset=[col, ia]).copy()
    key = "h_in" if ia == "sgn_in" else "h"; sub[key] = sub[col] * sub[ia]
    r = T.regress(sub, key)
    print(name, "→", None if r is None else {k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items() if k in ("N", "beta_pt_per_sd", "se_pt", "z", "MDE_pt", "n_clusters")})
