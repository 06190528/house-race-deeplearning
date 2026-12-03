"""eval_v2_horses.py の出力で、事前登録した賭けルールのROIをブートストラップ付きで出す(探索用)。
使い方: python -m analytical_aI.analysis.eval_v2_bets --horses runs/final_base_horses.pkl
"""
import argparse, numpy as np, pandas as pd

def boot(race_codes, stake, ret, rng, n=4000):
    k = race_codes.max() + 1
    s = np.bincount(race_codes, stake, k); r = np.bincount(race_codes, ret, k)
    idx = rng.integers(0, k, (n, k))
    ss, rr = s[idx].sum(1), r[idx].sum(1)
    x = np.where(ss > 0, rr / np.where(ss > 0, ss, 1) * 100, np.nan)
    return np.nanquantile(x, [.025, .975])

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--horses", required=True); a = ap.parse_args()
    d = pd.read_pickle(a.horses)
    d["ev"] = d.pm * d.odds
    cut = pd.Timestamp("2026-04-19")
    rng = np.random.default_rng(7)
    rules = {
        "R0 全馬均等(対照)": (np.ones(len(d)), None),
        "R1 EV>1.00&p>.03": (((d.ev > 1.00) & (d.pm > .03)).astype(float), None),
        "R2 EV>1.00": ((d.ev > 1.00).astype(float), None),
        "R3 EV>1.05&p>.03": (((d.ev > 1.05) & (d.pm > .03)).astype(float), None),
        "R4 EV>1.10&p>.03": (((d.ev > 1.10) & (d.pm > .03)).astype(float), None),
        "R5 比例max(EV-1,0)": ((d.ev - 1).clip(lower=0), None),
    }
    for name, m in (("新期間", d.date >= cut), ("旧HO期間", d.date < cut), ("全体", d.date >= pd.Timestamp("2000-01-01"))):
        x = d[m.values]; codes = pd.factorize(x.race_id)[0]
        print(f"== {name} races={codes.max()+1}")
        for rn, (w, _) in rules.items():
            w = np.asarray(w)[m.values]; stake = w * 100; ret = stake * x.odds.values * x.win.values
            if stake.sum() == 0: print(f" {rn}: 賭けなし"); continue
            lo, hi = boot(codes, stake, ret, rng)
            print(f" {rn}: ROI {ret.sum()/stake.sum()*100:6.1f}% 95%CI[{lo:5.1f},{hi:5.1f}] 賭け馬 {int((w>0).sum()):5d} 賭けレース {len(set(codes[w>0])):5d}")
    print("== EVビン別 実現回収率(全体、均等100円)")
    bins = [0, .8, .9, 1.0, 1.05, 1.1, 1.2, 1.5, 99]
    d["b"] = pd.cut(d.ev, bins)
    g = d.groupby("b", observed=True).apply(lambda z: pd.Series({"n": len(z), "平均EV": z.ev.mean(), "実現回収率": (z.odds * z.win).mean()}))
    print(g.to_string())

if __name__ == "__main__":
    main()
