"""馬単F2・F4の5倍以上の馬の「的中率/Σq」の低下の有意性(prereg_market_gap_trend.md 追記)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_market_gap_ratio_ci > memos/logs/diag_market_gap_ratio_ci.txt
"""
import os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, CUT, root


def agg(s):
    g = s.groupby("race_id").agg(w=("win", "sum"), q=("q", "sum")); return g.w.values.astype(float), g.q.values


def diff_ci(a, b, B=5000, seed=5):
    wa, qa = agg(a); wb, qb = agg(b); rng = np.random.default_rng(seed); out = []
    for _ in range(B):
        i = rng.integers(0, len(wa), len(wa)); j = rng.integers(0, len(wb), len(wb)); out.append(wa[i].sum() / qa[i].sum() - wb[j].sum() / qb[j].sum())
    return np.quantile(out, .025), np.quantile(out, .975)


def main():
    b = build_base(); b = b[b.race_id.str[4:6].astype(int) >= 30].copy(); b["q"] = (1 / b.odds) / b.groupby("race_id").odds.transform(lambda s: (1 / s).sum()); b["q"] = b.q.clip(1e-4, 1 - 1e-4)
    f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75); c98 = pre.s_mid.quantile(.98)
    rules = {"F2": m[(m.s_mid >= c98) & (m.odds >= 5)], "F4": m[(m.rmax >= rc) & (m.s_mid == m.rmax) & (m.odds >= 5)]}
    per = {"P0 2021-07〜2023-12": (pd.Timestamp("2021-07-01"), CUT), "P1 2024〜2025": (CUT, pd.Timestamp("2026-01-01")), "P2 2026": (pd.Timestamp("2026-01-01"), pd.Timestamp("2027-01-01"))}
    for name, s in rules.items():
        print(f"\n######## {name} (5倍以上)"); d = {k: s[(s.date >= a) & (s.date < z)] for k, (a, z) in per.items()}
        for k, x in d.items(): print(f"  {k}: n={len(x)} 的中率/Σq {x.win.sum() / x.q.sum():.3f}")
        P0, P1, P2 = (d[k] for k in per)
        for lab, x, y in (("P2−P1", P2, P1), ("P2−P0", P2, P0)):
            lo, hi = diff_ci(x, y); pt = x.win.sum() / x.q.sum() - y.win.sum() / y.q.sum()
            print(f"  {lab}: {pt:+.3f} 95%CI [{lo:+.3f},{hi:+.3f}] → {'低下は有意' if hi < 0 else '低下は確認できない(CIが0を跨ぐ)' if lo < 0 else '上昇'}")


if __name__ == "__main__":
    main()
