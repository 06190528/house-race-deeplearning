"""対照: 意味の無い列を基準に足すと勝ち馬 log p がどれだけ動くか(窓0・seed100)。Windowsの work_dnf、約15分。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.placebo_bundle
対照: 乱数5列 / 乱数135列 / 基準の列の複製135列まで
"""
import json
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis.ablate_bundle import A
from analytical_aI.analysis.freeze_nar_v5 import SPEC

if __name__ == "__main__":
    meta = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); T.WINS = T.WINS[:1]
    fb = T.feats_of(SPEC["b1roc"], meta, d); base = T.winner_logp(T.predict(d, fb, meta, A)[1][0])
    g = np.random.default_rng(3)
    noise = pd.DataFrame(g.random((len(d), 135)), columns=[f"nz{i}" for i in range(135)], index=d.index)
    num = [c for c in fb if d[c].dtype.kind in "fib"]
    copy = pd.DataFrame({f"cp{i}": d[num[i % len(num)]].values for i in range(135)}, index=d.index)
    d = pd.concat([d, noise, copy], axis=1)
    for name, cols in (("乱数5列", list(noise.columns[:5])), ("乱数135列", list(noise.columns)), ("複製135列", list(copy.columns))):
        y = T.winner_logp(T.predict(d, fb + cols, meta, A)[1][0]); assert base.index.equals(y.index)
        x = (y - base).values; print(f"対照 {name} 差 {x.mean():+.5f} SE {x.std()/len(x)**.5:.5f}", flush=True)
