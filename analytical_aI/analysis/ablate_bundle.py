"""束を1つずつ基準に足して、窓0(seed100)の勝ち馬 log p の差を出す(どの束が効くかの切り分け。採否の判定には使わない)。Windowsの work_dnf、約30分。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.ablate_bundle [組(既定 B2)]
"""
import json, sys
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis.freeze_nar_v5 import SPEC


class A:
    seed_base, seeds, workers = 100, 5, 3


if __name__ == "__main__":
    meta = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); g = json.load(open("data/cache/bundle_cols.json"))[sys.argv[1] if len(sys.argv) > 1 else "B2"]
    T.WINS = T.WINS[:1]; fb = T.feats_of(SPEC["b1roc"], meta, d); base = T.winner_logp(T.predict(d, fb, meta, A)[1][0])
    for n, cols in g.items():
        if not cols: continue
        f = T.feats_of(SPEC["b1roc"] + f"+{n}:{','.join(cols)}", meta, d); y = T.winner_logp(T.predict(d, f, meta, A)[1][0]); assert base.index.equals(y.index)
        x = (y - base).values; print(f"束 {n} 列{len(cols)} 差 {x.mean():+.5f} SE {x.std()/len(x)**.5:.5f}", flush=True)
