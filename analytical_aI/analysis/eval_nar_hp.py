"""学習設定(HP)の探索。選定用4窓より前(2022-11-01〜2023-11-01)だけで比べ、最良の1案を選ぶ。登録 memos/prereg_hp.md(格子・規則は固定)。
使い方(Windows): python -m analytical_aI.analysis.eval_nar_hp [--shard 0/1]   途中で止めても、済んだ設定は runs/nar_hp/<表のID>/ から再利用する
出力: 設定ごとの勝ち馬log p(市場T-0との差)と、最良の設定。ゲートは eval_nar_t0 compare --cand-hp で別に行う。
"""
import argparse, hashlib, json, os
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp
from analytical_aI.analysis.freeze_nar_v4 import SPEC

W = [("2022-11-01", "2023-05-01"), ("2023-05-01", "2023-11-01")]
GRID = [{"num_leaves": l, "min_child_samples": m} for l in (7, 15, 31, 46) for m in (27, 200, 1000)] \
    + [{"num_leaves": l, "min_child_samples": 200, "feature_fraction": .3} for l in (15, 31)] + [{"num_leaves": 15, "min_child_samples": 200, "lambda_l2": 20.0}]
CUR = {"num_leaves": 46, "min_child_samples": 27}


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--shard", default="0/1"); a = ap.parse_args(); i, n = map(int, a.shard.split("/"))
    meta = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); d = d[d["date"] < W[-1][1]].reset_index(drop=True); f = T.feats_of(SPEC["b1roc"], meta, d)
    out = os.path.join(T.root, "runs/nar_hp", meta["id"]); os.makedirs(out, exist_ok=True)
    path = lambda g, k: os.path.join(out, hashlib.md5(json.dumps(g, sort_keys=True).encode()).hexdigest()[:10] + f"_s{k}.pkl")
    for g in GRID[i::n]:
        os.environ["EVAL_HP_JSON"] = json.dumps(g)   # 学習中に全スレッドが読むので、設定は1つずつ
        def job(k):
            p = path(g, k); s, e = map(pd.Timestamp, W[k])
            if not os.path.exists(p): P.fit_predict(d[d.date < s], d[(d.date >= s) & (d.date < e)], f, [100, 101], 2, "odds_pre").to_pickle(p + ".tmp"); os.replace(p + ".tmp", p)
        with ThreadPoolExecutor(2) as ex: list(ex.map(job, (0, 1)))
        print("済", g, flush=True)
    if not all(os.path.exists(path(g, k)) for g in GRID for k in (0, 1)): print("残りの設定あり"); return
    lp = {json.dumps(g): [winner_logp(pd.read_pickle(path(g, k))) for k in (0, 1)] for g in GRID}; ref = lp[json.dumps(CUR)]
    for g, v in sorted(lp.items(), key=lambda x: -pd.concat(x[1]).mean()):
        x = pd.concat(v) - pd.concat(ref); print(f"{g:<75} log p {pd.concat(v).mean():.5f} 現行との差 {x.mean():+.5f} SE {x.std()/len(x)**.5:.5f} S1 {(v[0]-ref[0]).mean():+.5f} S2 {(v[1]-ref[1]).mean():+.5f}")


if __name__ == "__main__":
    main()
