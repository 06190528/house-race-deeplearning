"""eval_nar_t0 の保存済み予測(選定用4窓)から、単勝の的中率・回収率を出す(記述用。採否には使わない。最終確認用の期間は含まない)。
使い方: python -m analytical_aI.analysis.report_nar_roi --pred 基準=b8ba4abe02 combo5=505465dbd1 [--seeds 100 200]
  runs/nar_t0/<表のID>/s<seed>x5/<ハッシュ>_w*.pkl を読む。購入判断は発走1〜2分前のオッズ、払戻は確定オッズ、1点100円。95%CIはレース単位のブートストラップ。
注意: 競走中止の馬が表に無いため、回収率は高めに出る(EV≥1.1で約3pt)。補正は roi_dnf_adjust.py。
"""
import argparse, json, os
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T


def stat(r, m, rng, B=2000):
    codes = pd.factorize(r.race_id)[0]; k = codes.max() + 1; s = np.bincount(codes, m, k); g = np.bincount(codes, m * r.win * r.o_final, k); h = np.bincount(codes, m * r.win, k)
    idx = rng.integers(0, k, (B, k)); b = np.array([g[i].sum() / s[i].sum() for i in idx]) * 100
    return f"購入 {int(s.sum()):>6}点 / {int((s > 0).sum()):>6}レース  的中率(点) {h.sum()/s.sum()*100:5.1f}%  (レース) {(h > 0).sum()/(s > 0).sum()*100:5.1f}%  回収率 {g.sum()/s.sum()*100:6.1f}% 95%CI[{np.quantile(b,.025):.1f},{np.quantile(b,.975):.1f}]"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--pred", nargs="+", required=True); ap.add_argument("--seeds", nargs="+", default=["100", "200"]); a = ap.parse_args()
    tid = json.load(open(T.META))["id"]; rng = np.random.default_rng(7); fav = False
    for sd in a.seeds:
        for q in a.pred:
            nm, h = q.split("="); ps = [pd.read_pickle(os.path.join(T.root, "runs/nar_t0", tid, f"s{sd}x5", f"{h}_w{i}.pkl")) for i in range(4)]
            r = pd.concat([p.assign(w=i) for i, p in enumerate(ps)], ignore_index=True); r["win"] = r.win.astype(int); ev = r.pm * r.o_used
            if not fav:
                fav = True; print("レース", r.race_id.nunique(), r.date.min().date(), "〜", r.date.max().date())
                print("  1番人気(発走前オッズ最小)を1点", stat(r, r.index.isin(r.groupby("race_id").o_used.idxmin()).astype(float), rng)); print("  全馬", stat(r, np.ones(len(r)), rng))
            print(f"== {nm} seed{sd}"); top = r.index.isin(r.groupby("race_id").pm.idxmax()).astype(float)
            print("  予測1位を1点          ", stat(r, top, rng)); print("  予測1位かつEV≥1.0     ", stat(r, top * (ev >= 1.0), rng))
            for e in (1.0, 1.1, 1.2):
                m = ((r.pm >= .05) & (ev >= e)).astype(float).values; print(f"  勝率≥5%かつEV≥{e} 全部 ", stat(r, m, rng), " 窓別", [round(float((m * r.win * r.o_final)[r.w == i].sum() / m[r.w == i].sum() * 100), 1) for i in range(4)])


if __name__ == "__main__":
    main()
