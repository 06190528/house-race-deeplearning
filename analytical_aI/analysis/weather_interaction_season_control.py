"""気温×属性の交互作用が「季節」で説明できるかの診断(事後の補助。weather_interaction_screen の144仮説の判定とは別枠)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.weather_interaction_season_control > logs/weather_interaction_season_20261206.out
  A: 気温を「場×暦月の平均からの偏差」にする(季節の平均を除く。平均は全期間=事後情報なので診断のみ)
  B: A に加えて、属性×暦月ダミー(11個)も説明変数に入れる(属性の効果が季節で動くことを吸収)
  対象: 気温2条件(日別最高気温・発走時気温)× 属性3(牝・馬体重・斤量)× JRA/NAR。回帰・SEは weather_interaction_screen と同じ。
"""
import os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis.weather_interaction_screen import load
from analytical_aI.analysis.track_bias_pace_screen import ols_cluster

def run(sub, c, a, season_dummies):
    s = sub.dropna(subset=[c, a, "resid", "p_mkt", "band"])
    cz = (s[c] - s[c].mean()) / s[c].std(); az = (s[a] - s[a].mean()) / s[a].std()
    cols = [np.ones(len(s)), (cz * az).values, cz.values, az.values, pd.get_dummies(s["band"].astype(str), drop_first=True).astype(float).values, np.log(s["p_mkt"].values)]
    if season_dummies:
        m = pd.get_dummies(s["mon"], drop_first=True).astype(float)
        cols += [m.values, m.values * az.values[:, None]]
    X = np.column_stack(cols)
    b, se = ols_cluster(s["resid"].values, X, s["cl"])
    return b[1] * 100, b[1] / se[1], len(s)

f = load()
f["mon"] = f["date"].astype(str).str[4:6].astype(int)
for lg in ("JRA", "NAR"):
    sub = f[f["league"] == lg].copy()
    for c, cn in (("d_tmax", "日別最高気温"), ("h_temp", "発走時気温")):
        sub[c + "_anom"] = sub[c] - sub.groupby(["venue", "mon"])[c].transform("mean")
        for a, an in (("a_fem", "牝"), ("a_hw", "馬体重"), ("a_wc", "斤量")):
            r0 = run(sub, c, a, False); rA = run(sub, c + "_anom", a, False); rB = run(sub, c + "_anom", a, True)
            print(f"{lg} {cn}×{an}: 元 beta={r0[0]:+.3f}pt z={r0[1]:+.2f} | A(偏差) beta={rA[0]:+.3f} z={rA[1]:+.2f} | B(偏差+属性×月) beta={rB[0]:+.3f} z={rB[1]:+.2f}  N={rB[2]}", flush=True)
