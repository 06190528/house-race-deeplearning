"""JRAを、発走直前(最後のclock時点)のオッズ(T-0)を土台にして評価する(確定オッズは土台にも賭けにも使わない)。
使い方: python -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_jra_t0 [--seeds 5 --workers 4]
  土台=FEATURE_COLS(35個)からP.DROPを除いたもの(束Rあり)と、さらに束Rの7列を除いたもの(束Rなし)。窓=eval_nar_screenと同じ4窓(2024-05〜)。
  賭けはT-0オッズで期待値を計算し、払戻は確定オッズ(P.summarize)。出力: 対自分の土台・対確定市場のLL差、ROI(EV>1.0/1.05/1.10&p>.03)、束Rの純増。
"""
import argparse, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp
from analytical_aI.data.rating_features import R_COLS

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=4); ap.add_argument("--out", default="runs/jra_t0"); a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False, False)
    print("JRA T-0: レース", d.race_id.nunique(), "頭", len(d), "期間", d.date.min().date(), "〜", d.date.max().date(), flush=True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    sets = {"R35": base, "noR": [f for f in base if f not in R_COLS]}
    seeds = [100 + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True); res = {}
    for tag, feats in sets.items():
        rs = []
        for i, (s0, e0) in enumerate(WINS):
            f = os.path.join(out, f"{tag}_w{i}.pkl")
            if os.path.exists(f): rs.append(pd.read_pickle(f)); continue
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            r = P.fit_predict(tr, te, feats, seeds, a.workers, "odds_pre"); r.to_pickle(f); rs.append(r)
            print(f"  [{tag}] 窓{i} done (train races {tr.race_id.nunique()}, test {te.race_id.nunique()})", flush=True)
        res[tag] = rs
    for tag in sets: P.summarize(f"JRA T-0 {tag}(4窓プール)", pd.concat(res[tag], ignore_index=True), rng)
    diffs, per = [], []
    for rb, rc in zip(res["noR"], res["R35"]):
        x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
    allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
    print(f"束Rの純増(JRA T-0): {allx.mean():+.5f} 99%CI[{np.quantile(bs,.005):+.5f},{np.quantile(bs,.995):+.5f}] 窓別 {[round(p,5) for p in per]}")
    allr = pd.concat(res["R35"], ignore_index=True); w = allr[allr.win].drop_duplicates("race_id")
    print("全買い(単勝、T-0で買い確定払戻)・1番人気だけの回収率:")
    for nm, sel in (("全頭", allr), ("T-0の1番人気", allr.loc[allr.groupby("race_id")["o_used"].idxmin()])):
        print(f"  {nm}: {(sel.win*sel.o_final*100).sum()/(len(sel)*100)*100:.1f}% ({len(sel)}点)")

if __name__ == "__main__":
    main()
