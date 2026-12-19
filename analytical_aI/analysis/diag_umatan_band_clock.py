"""馬単F2・F4×「5倍以上」の判定を、確定単勝オッズ(検証で使った定義)と最後のclockの単勝オッズ(買える時点)で比べる記述(prereg_forward_umatan_band.md の但し書き)。判定に使わない。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_umatan_band_clock > memos/logs/diag_umatan_band_clock.txt
前提: data/cache/multi_flow_nar.pkl, multi_flow_nar_others.pkl, extra_O.pkl(o_last=最後のclockの単勝オッズ)。払戻は確定単勝オッズ。
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, CUT, root
from analytical_aI.analysis.diag_umatan_band import roi_line


def main():
    b = build_base(); ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex.race_id.astype(str)
    b = b.merge(ex[["race_id", "horse_number", "o_last"]], on=["race_id", "horse_number"], how="left")
    f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75); c98 = pre.s_mid.quantile(.98)
    rules = {"F2": m[m.s_mid >= c98], "F4": m[(m.rmax >= rc) & (m.s_mid == m.rmax)]}
    for name, s in rules.items():
        print(f"\n######## {name}  (o_last欠損 {s.o_last.isna().mean()*100:.1f}%)")
        for per, sel in (("2021-07〜2023-12", s[s.date < CUT]), ("検証 2024-01〜", s[s.date >= CUT])):
            sel = sel[sel.o_last.notna()]; A = sel[sel.odds >= 5]; Bc = sel[sel.o_last >= 5]; both = sel[(sel.odds >= 5) & (sel.o_last >= 5)]
            print(f"\n  [{per}]"); print(roi_line(A, "確定>=5倍(検証の定義)")); print(roi_line(Bc, "最後のclock>=5倍(買える定義)")); print(roi_line(both, "両方>=5倍"))
            only_f = sel[(sel.odds >= 5) & (sel.o_last < 5)]; only_c = sel[(sel.odds < 5) & (sel.o_last >= 5)]
            print(roi_line(only_f, "確定のみ>=5倍(clockでは<5倍。買えない側)")); print(roi_line(only_c, "clockのみ>=5倍(確定では<5倍)"))
            print(f"    o_last/確定の比(中央値) {np.median(sel.o_last/sel.odds):.3f}、確定<o_last の割合(売買後にオッズ短縮) {(sel.odds < sel.o_last).mean()*100:.1f}%")


if __name__ == "__main__":
    main()
