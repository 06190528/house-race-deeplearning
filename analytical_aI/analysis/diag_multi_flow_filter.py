"""直前の資金流入の絞り込み検証(事前登録 memos/prereg_multi_flow_filter.md)。馬連・馬単×F1〜F4。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_multi_flow_filter   (前提: data/cache/multi_flow_nar.pkl と multi_flow_nar_others.pkl)
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, fmt, roi_ci, CUT, root


def judge(oot, lab):
    print(fmt(oot, lab + " 検証期間"))
    if len(oot) < 200: print("   判定不能"); return
    yrs = {y: oot[oot.date.dt.year == y].ret.mean() * 100 if (oot.date.dt.year == y).sum() >= 100 else np.nan for y in (2024, 2025, 2026)}
    gs = {g: (oot[oot.grp == g].ret.mean() * 100, int((oot.grp == g).sum())) for g in ("その他", "南関東")}
    print("   年別", {k: round(v, 1) for k, v in yrs.items()}, " 群別(ROI,賭け)", {k: (round(v[0], 1), v[1]) for k, v in gs.items()})
    lo = roi_ci(oot)[2]; ok = lo > 100 and sum(v > 100 for v in yrs.values()) >= 2 and all(n >= 200 and r > 100 for r, n in gs.values())
    print(f"   P1 {'成立(前向き検証の候補止まり)' if ok else '不成立(根拠なし・保留)'}  CI下限{lo:.1f}%")


def main():
    b = build_base(); f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    for t in ("umaren", "umatan"):
        m = b.merge(f[f.type == t][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
        m["rmax"] = m.groupby("race_id").s_mid.transform("max"); m["is_max"] = m.s_mid == m.rmax
        rm_pre = m[m.date < CUT].drop_duplicates("race_id").rmax; rc = rm_pre.quantile(0.75)
        c90, c95, c98 = (pre.s_mid.quantile(q) for q in (.9, .95, .98))
        print(f"\n######## {t}: 線 90%={c90:.3f} 95%={c95:.3f} 98%={c98:.3f}  レース最大値の75%点={rc:.3f}")
        rules = {"F1 上位5%": m.s_mid >= c95, "F2 上位2%": m.s_mid >= c98, "F3 上位10%×動きの大きいレース": (m.s_mid >= c90) & (m.rmax >= rc), "F4 動きの大きいレースの最大1頭": (m.rmax >= rc) & m.is_max}
        for k, mask in rules.items():
            s = m[mask]; print(f"\n-- {t} {k}"); print(fmt(s[s.date < CUT], "参考(規則を決めた期間)")); judge(s[s.date >= CUT], k)


if __name__ == "__main__":
    main()
