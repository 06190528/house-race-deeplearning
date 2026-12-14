"""談話テキストの装具フラグ × 市場残差の検定(事前登録 memos/prereg_gear_text.md)。
使い方: .venv/bin/python3 analytical_aI/analysis/gear_text_screen.py
前提: data/keibabook_syoin.pkl と data/cache/track_bias_features.pkl。syoin_text_screen.py と同じ結合・回帰(T.regress)。
"""
import os, re, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import track_bias_pace_screen as T

s = pd.read_pickle("data/keibabook_syoin.pkl")
f = pd.read_pickle("data/cache/track_bias_features.pkl"); f = f[f.league == "JRA"].copy()
f["date"] = f["date"].astype(str); f["horse_number"] = f["horse_number"].astype(float); s["horse_number"] = s["umaban"].astype(float)
d = f.merge(s[["race_id", "horse_number", "interview", "memo"]], on=["race_id", "horse_number"], how="inner")
d["text"] = d.interview.fillna("") + " || " + d.memo.fillna("")
FL = {"g_blk": r"ブリンカー", "g_blk1": r"初ブリンカー|初.{0,6}ブリンカー|ブリンカー.{0,6}初", "g_shd": r"シャドーロール", "g_chk": r"チーク"}
for k, p in FL.items(): d[k] = d.text.str.contains(p).astype(float)
d["g_any"] = d[list(FL)].max(axis=1)
print("結合 %d 馬 / %d レース / %s〜%s" % (len(d), d.race_id.nunique(), d.date.min(), d.date.max()))
for k in list(FL) + ["g_any"]:
    r = T.regress(d, k)
    print(k, "該当 %d (%.1f%%)" % (d[k].sum(), d[k].mean() * 100), "→", "不成立(N<3000)" if r is None else {a: (round(v, 3) if isinstance(v, float) else v) for a, v in r.items() if a in ("N", "beta_pt_per_sd", "se_pt", "z", "MDE_pt")})
    if d[k].sum() > 0: print("   resid平均: 該当 %.4f / 非該当 %.4f" % (d.loc[d[k] == 1, "resid"].mean(), d.loc[d[k] == 0, "resid"].mean()))
