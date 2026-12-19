"""馬単F2・F4の「オッズ5倍以上」仮説の再現(A: 2021-07〜2023-12)と直近の低下の位置(B)。事前登録 memos/prereg_umatan_band.md。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_umatan_band > memos/logs/diag_umatan_band.txt
前提: data/cache/multi_flow_nar.pkl と multi_flow_nar_others.pkl(読み取りのみ)。
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, fmt, CUT, root


def rb(s, B=3000, seed=7):
    rng = np.random.default_rng(seed); g = s.groupby("race_id").agg(n=("ret", "size"), r=("ret", "sum")); n, r = g.n.values, g.r.values; k = len(g)
    ix = [rng.integers(0, k, k) for _ in range(B)]; return n, r, k, ix


def roi_line(s, lab):
    if len(s) < 30: return f"  {lab}: 賭け{len(s)} (少なすぎる)"
    n, r, k, ix = rb(s); bs = np.array([r[i].sum() / n[i].sum() * 100 for i in ix]); top = s.sort_values("ret", ascending=False)
    return f"  {lab}: 賭け{len(s)} 的中率{s.win.mean()*100:.1f}% ROI {r.sum()/n.sum()*100:.1f}% [{np.quantile(bs,.025):.1f},{np.quantile(bs,.975):.1f}] 上位20件除外 {top.iloc[20:].ret.mean()*100:.1f}%"


def diff_ci(a, b2, B=3000, seed=9):
    rng = np.random.default_rng(seed); ra = a.groupby("race_id").ret.agg(["size", "sum"]); rbb = b2.groupby("race_id").ret.agg(["size", "sum"]); out = []
    for _ in range(B):
        x = ra.values[rng.integers(0, len(ra), len(ra))].sum(0); y = rbb.values[rng.integers(0, len(rbb), len(rbb))].sum(0); out.append(x[1] / x[0] * 100 - y[1] / y[0] * 100)
    return np.quantile(out, .025), np.quantile(out, .975)


def main():
    b = build_base(); f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75); c98 = pre.s_mid.quantile(.98)
    print(f"線 98%={c98:.3f} レース最大75%点={rc:.3f}  期間(線を決めた側) {pre.date.min().date()}〜{pre.date.max().date()}")
    rules = {"F2": m[m.s_mid >= c98], "F4": m[(m.rmax >= rc) & (m.s_mid == m.rmax)]}
    for name, s in rules.items():
        print(f"\n######## {name} A: 別期間 2021-07〜2023-12")
        a = s[s.date < CUT]; lo, hi = a[a.odds < 5], a[a.odds >= 5]
        print(roi_line(a, "全帯")); print(roi_line(lo, "5倍未満")); print(roi_line(hi, "5倍以上"))
        for y in sorted(a.date.dt.year.unique()): print(f"    {y}: 5倍未満 {a[(a.date.dt.year==y)&(a.odds<5)].ret.mean()*100:.1f}%(n={((a.date.dt.year==y)&(a.odds<5)).sum()}) / 5倍以上 {a[(a.date.dt.year==y)&(a.odds>=5)].ret.mean()*100:.1f}%(n={((a.date.dt.year==y)&(a.odds>=5)).sum()})")
        d = hi.ret.mean() * 100 - lo.ret.mean() * 100; dl, dh = diff_ci(hi, lo); n, r, k, ix = rb(hi); lo_ci = np.quantile([r[i].sum() / n[i].sum() * 100 for i in ix], .025)
        rep = hi.ret.mean() * 100 > 100 and d > 0
        print(f"  差(5倍以上-5倍未満) {d:+.1f}pt [{dl:+.1f},{dh:+.1f}]  再現条件(点推定>100かつ差>0): {'満たす' if rep else '満たさない'}  強い再現(下限>100): {'満たす' if lo_ci > 100 else '満たさない'}")
        print(f"\n######## {name} B: 検証期間の最後の窓 vs 最初の3窓")
        v = s[s.date >= CUT].sort_values("date").reset_index(drop=True); w = np.array_split(np.arange(len(v)), 4); last = v.iloc[w[3]]; first = v.iloc[np.concatenate(w[:3])]
        print(f"  最後の窓 {last.date.min().date()}〜{last.date.max().date()}")
        for lab, cond in (("5倍未満", lambda x: x.odds < 5), ("5倍以上", lambda x: x.odds >= 5)):
            l, fi = last[cond(last)], first[cond(first)]
            if len(l) < 100 or len(fi) < 100: print(f"  {lab}: 判定不能"); continue
            dl, dh = diff_ci(l, fi); print(f"  {lab}: 最初の3窓 ROI {fi.ret.mean()*100:.1f}%(n={len(fi)}) / 最後の窓 {l.ret.mean()*100:.1f}%(n={len(l)}) / 差 {l.ret.mean()*100-fi.ret.mean()*100:+.1f}pt [{dl:+.1f},{dh:+.1f}]")


if __name__ == "__main__":
    main()
