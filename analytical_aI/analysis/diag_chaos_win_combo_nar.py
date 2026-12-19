"""単勝の複数頭買い(eval_nar_win_combo.pyの選択)を、混戦度(市場エントロピーH)の5分位別に見る診断。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_chaos_win_combo_nar [--run nar_O_s100] [--which cand] [--min-ev1 1.0]
出力: 主セル(P>=0.20, theta=1.1)の 基準(単独)/拡張(単独+組合せ)/対照(pm>=0.05かつEV>=1.1の全頭) を、Hの5分位別に
  レース数・1R平均頭数・的中率(レース/1頭)・ROI。Hは全レース(買わないレース含む)で5分位を切る。ROIはブレるので参考。
"""
import argparse
import numpy as np, pandas as pd
from analytical_aI.analysis.eval_nar_win_combo import load, select, MAIN

ap = argparse.ArgumentParser(); ap.add_argument("--run", default="nar_O_s100"); ap.add_argument("--which", default="cand"); ap.add_argument("--min-ev1", type=float, default=1.0)
a = ap.parse_args()
d = load(a.run, a.which); d["race_id"] = d.race_id.astype(str)
pn = d.pk_used / d.groupby("race_id").pk_used.transform("sum")
H = (-(pn * np.log(pn.clip(1e-9)))).groupby(d.race_id).sum()
q = pd.qcut(H, 5, labels=["1(低)", "2", "3", "4", "5(高)"]); d["q"] = d.race_id.map(q)
base, ext = select(d, MAIN[0], MAIN[1], a.min_ev1)
ctrl = set(d.index[(d.pm >= 0.05) & (d.ev1 >= MAIN[1])])
nrace = d.groupby("q", observed=True).race_id.nunique()
def tab(name, rows):
    s = d.loc[sorted(rows)]
    g = s.groupby(["q", "race_id"], observed=True).agg(n=("ret", "size"), r=("ret", "sum"), h=("win", "max")).reset_index()
    o = g.groupby("q", observed=True).agg(買うR=("race_id", "size"), 頭数=("n", "sum"), 払戻=("r", "sum"), 的中R=("h", "sum"))
    o["買う割合"] = o.買うR / nrace; o["1R頭数"] = o.頭数 / o.買うR; o["的中率R"] = o.的中R / o.買うR
    o["的中率1頭"] = s.groupby("q", observed=True).win.mean(); o["ROI"] = o.払戻 / o.頭数 * 100
    print(f"\n== {name} (計{len(g)}R) ==\n" + o[["買うR", "買う割合", "1R頭数", "的中率R", "的中率1頭", "ROI"]].round(3).to_string())
print(f"{a.run}/{a.which} min_ev1={a.min_ev1} 主セルP>={MAIN[0]} theta={MAIN[1]}  全レース/分位={nrace.iloc[0]}")
tab("基準(単独のみ)", base); tab("拡張(単独+組合せ)", ext); tab("対照(pm>=0.05&EV>=1.1全頭)", ctrl)
