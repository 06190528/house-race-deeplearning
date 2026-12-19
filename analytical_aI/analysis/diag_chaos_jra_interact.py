"""混戦度×調教評価(oikiri grade)・調子偏差値(baro)の交互作用。JRA、市場残差(事前登録: memos/prereg_chaos_jra_interact.md)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_chaos_jra_interact
前提: data/cache/track_bias_features.pkl, data/oikiri_eval.pkl, data/cache/extra_baro.pkl。混戦度=p_mktのレース内エントロピーの3分位。
出力: 特徴×混戦度(低/中/高)の係数(pt/SD)・SE・z・N、交互作用(高−低)のz、前半(<=2023)/後半の高混戦の係数。
"""
import numpy as np, pandas as pd
from analytical_aI.analysis import track_bias_pace_screen as T
f = pd.read_pickle("data/cache/track_bias_features.pkl"); f = f[f.league == "JRA"].copy()
f["date"] = f["date"].astype(str); f["horse_number"] = f["horse_number"].astype(float); f["race_id"] = f["race_id"].astype(str)
H = (-(f.p_mkt * np.log(f.p_mkt.clip(1e-9)))).groupby(f.race_id).sum()
f["Hq"] = f.race_id.map(pd.qcut(H, 3, labels=["低", "中", "高"]))
o = pd.read_pickle("data/oikiri_eval.pkl"); o = o[(~o.cancelled) & o.grade.isin(list("ABCD"))].copy()
o["grade_num"] = o.grade.map({"A": 4, "B": 3, "C": 2, "D": 1}).astype(float); o["grade_rel"] = o.grade_num - o.groupby("race_id").grade_num.transform("mean")
o["horse_number"] = o.umaban.astype(float); o["race_id"] = o.race_id.astype(str)
f = f.merge(o[["race_id", "horse_number", "grade_num", "grade_rel"]], on=["race_id", "horse_number"], how="left")
b = pd.read_pickle("data/cache/extra_baro.pkl"); b["race_id"] = b.race_id.astype(str); b["horse_number"] = b.horse_number.astype(float)
f = f.merge(b[["race_id", "horse_number", "baro_rel"]], on=["race_id", "horse_number"], how="left")
T.CONTROLS.update({"grade_num": [], "grade_rel": [], "baro_rel": []})
for x in ("grade_num", "grade_rel", "baro_rel"):
    print(f"== {x}  (被覆 {f[x].notna().mean():.3f})")
    res = {}
    for q in ["低", "中", "高"]:
        r = T.regress(f[f.Hq == q], x); res[q] = r
        print(f"  混戦{q}: " + ("不成立" if r is None else f"N={r['N']} 係数{r['beta_pt_per_sd']:+.3f}pt/SD (SE {r['se_pt']:.3f}) z={r['z']:+.2f}"))
    if res["高"] and res["低"]:
        dz = (res["高"]["beta_pt_per_sd"] - res["低"]["beta_pt_per_sd"]) / np.hypot(res["高"]["se_pt"], res["低"]["se_pt"])
        h1 = T.regress(f[(f.Hq == "高") & (f.date <= "20231231")], x); h2 = T.regress(f[(f.Hq == "高") & (f.date >= "20240101")], x)
        print(f"  交互作用(高−低) z={dz:+.2f} / 高混戦の前半 " + (f"{h1['beta_pt_per_sd']:+.3f}(z={h1['z']:+.2f})" if h1 else "不成立") + " 後半 " + (f"{h2['beta_pt_per_sd']:+.3f}(z={h2['z']:+.2f})" if h2 else "不成立"))
