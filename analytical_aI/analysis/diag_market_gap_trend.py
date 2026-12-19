"""NAR単勝の確定市場の乖離の年次(半年)推移(事前登録 memos/prereg_market_gap_trend.md。記述)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_market_gap_trend > memos/logs/diag_market_gap_trend.txt
指標: M1 較正の傾きb(確定q・最後のclock q)、M2 全頭買いROIのオッズ帯別、M3 馬単F2・F4の5倍以上の的中率/Σq。
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, CUT, root


def fit(x, y, w, it=25):
    a = b = 0.0; b = 1.0
    for _ in range(it):
        z = a + b * x; p = 1 / (1 + np.exp(-z)); g = w * (y - p); h = w * p * (1 - p)
        G = np.array([g.sum(), (g * x).sum()]); H = np.array([[h.sum(), (h * x).sum()], [(h * x).sum(), (h * x * x).sum()]])
        step = np.linalg.solve(H + 1e-9 * np.eye(2), G); a, b = a + step[0], b + step[1]
        if abs(step).max() < 1e-8: break
    return a, b


def slope_ci(d, qcol, B=300, seed=3):
    d = d[d[qcol].notna()]; x = np.log(d[qcol] / (1 - d[qcol])).values; y = d.win.values.astype(float)
    rid, inv = np.unique(d.race_id.values, return_inverse=True); k = len(rid); rng = np.random.default_rng(seed)
    b0 = fit(x, y, np.ones(len(x)))[1]; bs = []
    for _ in range(B):
        c = np.bincount(rng.integers(0, k, k), minlength=k).astype(float); bs.append(fit(x, y, c[inv])[1])
    return b0, np.quantile(bs, .025), np.quantile(bs, .975)


def main():
    b = build_base(); ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex.race_id.astype(str)
    b = b.merge(ex[["race_id", "horse_number", "o_last"]], on=["race_id", "horse_number"], how="left")
    b = b[b.race_id.str[4:6].astype(int) >= 30].copy()
    b["q"] = (1 / b.odds) / b.groupby("race_id").odds.transform(lambda s: (1 / s).sum())
    b["ql"] = (1 / b.o_last) / b.groupby("race_id").o_last.transform(lambda s: (1 / s).sum()); b["ql"] = b.ql.clip(1e-4, 1 - 1e-4); b["q"] = b.q.clip(1e-4, 1 - 1e-4)
    b["per"] = b.date.dt.year.astype(str) + "H" + np.where(b.date.dt.month <= 6, "1", "2")
    f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75); c98 = pre.s_mid.quantile(.98)
    sig = {"F2": m[(m.s_mid >= c98) & (m.odds >= 5)], "F4": m[(m.rmax >= rc) & (m.s_mid == m.rmax) & (m.odds >= 5)]}
    print("期間 | 馬 | レース | M1 b(確定q)[95%CI] | M1 b(最後のclock q) | M2 ROI 〜5倍 / 5〜20倍 / 20倍〜 | M3 F2(的中/Σq, n) | M3 F4")
    rows = []
    for per, d in b.groupby("per"):
        if len(d) < 3000: print(per, "少数", len(d)); continue
        b1, lo, hi = slope_ci(d, "q"); bl = slope_ci(d, "ql", B=100)[0]
        roi = [d[(d.odds >= lo_) & (d.odds < hi_)].ret.mean() * 100 for lo_, hi_ in ((0, 5), (5, 20), (20, 1e9))]
        m3 = []
        for k, s in sig.items():
            s = s[s.per == per]; m3.append(f"{s.win.sum() / s.q.sum():.2f}(n={len(s)})" if len(s) >= 100 else "少数")
        print(f"{per} | {len(d)} | {d.race_id.nunique()} | {b1:.3f} [{lo:.3f},{hi:.3f}] | {bl:.3f} | {roi[0]:.1f} / {roi[1]:.1f} / {roi[2]:.1f} | {m3[0]} | {m3[1]}"); rows.append((per, abs(b1 - 1), roi[1], roi[2]))
    r = pd.DataFrame(rows, columns=["per", "dev", "r5", "r20"]); t = np.arange(len(r))
    print("\n|b-1| の期間番号に対する傾き:", np.polyfit(t, r.dev, 1)[0].round(4), " 5〜20倍ROIの傾き:", np.polyfit(t, r.r5, 1)[0].round(2), " 20倍〜ROIの傾き:", np.polyfit(t, r.r20, 1)[0].round(2))


if __name__ == "__main__":
    main()
