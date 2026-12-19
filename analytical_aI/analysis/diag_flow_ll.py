"""馬単の資金流入 s_mid の、確定市場に対する対数損失の増分検定(事前登録 memos/prereg_flow_ll.md)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_flow_ll > memos/logs/diag_flow_ll.txt
モデル: レース内softmax、スコア=γ·log q + β·信号。学習 2021-07〜2023-12、評価 2024-01〜(係数固定)。
"""
import os
import numpy as np, pandas as pd
from scipy.optimize import minimize
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, CUT, root


def build_base_only():
    b = build_base(); b = b[b.race_id.str[4:6].astype(int) >= 30].copy()
    b["q"] = ((1 / b.odds) / b.groupby("race_id").odds.transform(lambda s: (1 / s).sum())).clip(1e-6, 1); return b


def build():
    b = build_base(); b = b[b.race_id.str[4:6].astype(int) >= 30].copy()
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex.race_id.astype(str)
    b = b.merge(ex[["race_id", "horse_number", "o_d5_rel"]].rename(columns={"o_d5_rel": "o5"}), on=["race_id", "horse_number"], how="left", suffixes=("_x", ""))
    if "o_d5_rel_x" in b: b = b.drop(columns=["o_d5_rel_x"])
    f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    b = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]].rename(columns={"s_mid": "su"}), on=["race_id", "horse_number"], how="left")
    b["q"] = ((1 / b.odds) / b.groupby("race_id").odds.transform(lambda s: (1 / s).sum())).clip(1e-6, 1)
    ok = b.groupby("race_id").apply(lambda g: g.su.notna().all() and g.o5.notna().all() and g.win.sum() == 1, include_groups=False)
    return b[b.race_id.isin(ok[ok].index)].sort_values(["race_id", "horse_number"]).reset_index(drop=True), ok.mean()


def prep(d, cols):
    rid, inv = np.unique(d.race_id.values, return_inverse=True); X = np.column_stack([np.log(d.q.values)] + [d[c].values for c in cols]); return X, inv, d.win.values.astype(bool), len(rid)


def race_ll(theta, X, inv, win, k):
    s = X @ theta; m = np.zeros(k); np.maximum.at(m, inv, s) if False else None
    mx = pd.Series(s).groupby(inv).transform("max").values; e = np.exp(s - mx); den = np.bincount(inv, e, k); lse = np.log(den) + np.bincount(inv, mx, k) / np.bincount(inv, minlength=k)
    sw = np.zeros(k); sw[inv[win]] = s[win]; return sw - lse


def fit(d, cols):
    X, inv, win, k = prep(d, cols); x0 = np.r_[1.0, np.zeros(len(cols))]
    r = minimize(lambda t: -race_ll(t, X, inv, win, k).mean(), x0, method="BFGS"); return r.x


def boot(delta, B=5000, seed=3):
    rng = np.random.default_rng(seed); n = len(delta); bs = np.array([delta[rng.integers(0, n, n)].mean() for _ in range(B)])
    return delta.mean(), np.quantile(bs, [.005, .025, .975, .995])


def main():
    d, cov = build(); print(f"完全なレースの割合 {cov*100:.1f}%  馬{len(d)} レース{d.race_id.nunique()}  期間 {d.date.min().date()}〜{d.date.max().date()}")
    tr, ev = d[d.date < CUT], d[d.date >= CUT]; print(f"学習 レース{tr.race_id.nunique()}  評価 レース{ev.race_id.nunique()}")
    models = {"M0": [], "MA": ["su"], "MB": ["o5"], "MC": ["su", "o5"]}; th = {k: fit(tr, c) for k, c in models.items()}
    for k, t in th.items(): print(f"  {k}: γ={t[0]:.4f}" + "".join(f" β{c}={v:+.4f}" for c, v in zip(models[k], t[1:])))
    out = {}
    for k, c in models.items():
        X, inv, win, kk = prep(ev, c); out[k] = race_ll(th[k], X, inv, win, kk)
    races = np.unique(ev.race_id.values); first = ev.groupby("race_id").date.first().reindex(races)
    print(f"\n評価期間のレースあたりLL: " + " ".join(f"{k}={v.mean():.5f}" for k, v in out.items()))
    for lab, a, b in (("P1 MA−M0", "MA", "M0"), ("P2 MC−MB", "MC", "MB"), ("参考 MB−M0", "MB", "M0")):
        dl = out[a] - out[b]; m, q = boot(dl)
        print(f"{lab}: ΔLL {m*1e4:+.2f}e-4/レース 95%CI [{q[1]*1e4:+.2f},{q[2]*1e4:+.2f}] 99%CI [{q[0]*1e4:+.2f},{q[3]*1e4:+.2f}]" + ("  → " + ("成立" if q[0] > 0 and (lab != "P1 MA−M0" or th['MA'][1] > 0) else "不成立") if lab.startswith("P") else ""))
    dl = out["MA"] - out["M0"]; print("\n半年ごと ΔLL(MA−M0, e-4/レース, レース数):")
    per = pd.Series([f"{x.year}H{1 if x.month <= 6 else 2}" for x in pd.to_datetime(first.values)], index=range(len(first)))
    for p in sorted(per.unique()):
        v = dl[(per == p).values]; print(f"  {p}: {v.mean()*1e4:+.2f} (n={len(v)})")
    rng = np.random.default_rng(1)
    def shuf(x): x = x.copy(); x["su"] = x.groupby("race_id").su.transform(lambda s: rng.permutation(s.values)); return x
    ptr, pev = shuf(tr), shuf(ev); tp = fit(ptr, ["su"]); X, inv, win, kk = prep(pev, ["su"]); dpl = race_ll(tp, X, inv, win, kk) - out["M0"]
    print(f"\n[対照] 信号をレース内でシャッフルして学習・評価をやり直す: β={tp[1]:+.4f} ΔLL {dpl.mean()*1e4:+.2f}e-4/レース(0付近なら配線は正しい)")
    for p_ in ("2026H1", "2026H2"):
        v = dl[(per == p_).values]; m_, q_ = boot(v); print(f"  {p_} ΔLL {m_*1e4:+.2f}e-4 95%CI [{q_[1]*1e4:+.2f},{q_[2]*1e4:+.2f}]")
    X, inv, win, kk = prep(tr, ["su"]); dtr = race_ll(th["MA"], X, inv, win, kk) - race_ll(th["M0"][:1].tolist() and np.r_[th["M0"], 0.0], X, inv, win, kk); print(f"\n学習期間 ΔLL(MA−M0): {dtr.mean()*1e4:+.2f}e-4/レース")


if __name__ == "__main__":
    main()
