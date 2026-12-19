"""馬単F2・F4の頑健性(事前登録 memos/prereg_umatan_robust.md。規則は固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_umatan_robust > memos/logs/diag_umatan_robust.txt
前提: data/cache/multi_flow_nar.pkl と multi_flow_nar_others.pkl。C1払戻上位20件除外 / C2 4窓 / C3 競馬場別 / C4 開催日ブートストラップ / C5 オッズ帯。
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, fmt, CUT, root


def day_ci(s, B=10000, seed=7):
    rng = np.random.default_rng(seed); g = s.groupby(s.date.dt.date).agg(n=("ret", "size"), r=("ret", "sum")); n, r = g.n.values, g.r.values; k = len(g)
    bs = np.array([r[ix].sum() / n[ix].sum() * 100 for ix in (rng.integers(0, k, k) for _ in range(B))])
    return np.quantile(bs, .025), np.quantile(bs, .975)


def check(s, lab):
    s = s.sort_values("date").reset_index(drop=True); res = {}
    print(f"\n== {lab} ==\n" + fmt(s, "検証期間全体")); print(f"  平均払戻倍率(的中時) {s[s.win].odds.mean():.1f}")
    top = s.sort_values("ret", ascending=False)
    ex = {k: top.iloc[k:].ret.mean() * 100 for k in (5, 10, 20, 50)}; print("  C1 払戻上位を除く:", {k: round(v, 1) for k, v in ex.items()}); res["C1"] = ex[20] > 100
    w = np.array_split(np.arange(len(s)), 4); wr = [s.iloc[i].ret.mean() * 100 for i in w]
    print("  C2 窓別(期間, ROI):", [(f"{s.date.iloc[i[0]].date()}〜{s.date.iloc[i[-1]].date()}", round(r, 1)) for i, r in zip(w, wr)]); res["C2"] = sum(r > 100 for r in wr) >= 3
    s["venue"] = s.race_id.str[4:6]; v = s.groupby("venue").ret.agg(["size", "mean"]); v = v[v["size"] >= 200]; v["mean"] *= 100
    print("  C3 競馬場別(賭け200以上):", {k: (int(r["size"]), round(r["mean"], 1)) for k, r in v.iterrows()}); res["C3"] = (v["mean"] > 100).sum() > len(v) / 2
    lo, hi = day_ci(s); print(f"  C4 開催日ブートストラップ95%CI [{lo:.1f},{hi:.1f}] (開催日{s.date.dt.date.nunique()})"); res["C4"] = lo > 100
    s["band"] = pd.cut(s.odds, [0, 5, 10, 20, 50, 1e9]); bd = s.groupby("band", observed=True).ret.agg(["size", "mean"]); bd = bd[bd["size"] >= 100]; bd["mean"] *= 100
    print("  C5 オッズ帯別(賭け100以上):", {str(k): (int(r["size"]), round(r["mean"], 1)) for k, r in bd.iterrows()}); res["C5"] = (bd["mean"] > 100).sum() > len(bd) / 2
    print("  判定:", res, f" 満たす項目 {sum(res.values())}/5 →", "偏りは目立たない" if sum(res.values()) >= 4 else "集中・偏りあり")
    return s


def main():
    b = build_base(); f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75); c98 = pre.s_mid.quantile(.98)
    print(f"線 98%={c98:.3f} レース最大の75%点={rc:.3f}")
    f2 = m[m.s_mid >= c98]; f4 = m[(m.rmax >= rc) & (m.s_mid == m.rmax)]
    a = check(f2[f2.date >= CUT], "F2 上位2%"); bb = check(f4[f4.date >= CUT], "F4 最大1頭")
    k = lambda d: set(zip(d.race_id, d.horse_number)); A, B = k(a), k(bb)
    print(f"\n重なり: F2 {len(A)} / F4 {len(B)} / 共通 {len(A & B)} (F2の{len(A&B)/len(A)*100:.1f}%, F4の{len(A&B)/len(B)*100:.1f}%)")


if __name__ == "__main__":
    main()
