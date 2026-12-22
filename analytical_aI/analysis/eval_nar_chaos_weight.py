"""混戦度別の学習の重み付けの評価(事前登録: memos/prereg_chaos_weight.md)。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_chaos_weight [--weights 1,1,0.5 1,1,1.5] [--workers 6] > logs/nohup_nar_chaos_weight.out 2>&1 &
前提: runs/nar_chaos_s100/base_w*.pkl(eval_nar_chaosが作る、重みなしの基準)。出力: runs/nar_chaosw_<重み>/cand_w*.pkl, result.json
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp
from analytical_aI.analysis.eval_nar_extra import B1
from analytical_aI.analysis.eval_nar_chaos import O_COLS

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--weights", nargs="+", default=["1,1,0.5", "1,1,1.5"]); ap.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    m = key.merge(ex[["race_id", "horse_number"] + O_COLS], on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
    for c in O_COLS: df[c] = m[c].values
    d = P.build(df, 0, False, True)
    base_cols = list(dict.fromkeys([f for f in FEATURE_COLS if f in d.columns and f not in P.DROP] + B1 + O_COLS))
    seeds = [100 + i for i in range(5)]; rng = np.random.default_rng(7)
    b = [pd.read_pickle(os.path.join(root, f"runs/nar_chaos_s100/base_w{i}.pkl")) for i in range(4)]
    for wt in a.weights:
        os.environ["EVAL_CHAOS_W"] = wt
        out = os.path.join(root, f"runs/nar_chaosw_{wt.replace(',', '_')}"); os.makedirs(out, exist_ok=True); c = []
        for i, (s0, e0) in enumerate(WINS):
            fc = os.path.join(out, f"cand_w{i}.pkl")
            if os.path.exists(fc): c.append(pd.read_pickle(fc)); continue
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            cc = P.fit_predict(tr, te, base_cols, seeds, a.workers, "odds_pre"); cc.to_pickle(fc); c.append(cc); print(f"  [{wt}] 窓{i} done", flush=True)
        diffs, per = [], []
        for rb, rc in zip(b, c):
            x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m_, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m_ >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
        print(f"重み(低,中,高)={wt}: プール差 {m_:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        json.dump({"weights": wt, "mean": m_, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, "result.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
