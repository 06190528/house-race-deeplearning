"""run_final_b2 の保存済み予測から、確定単勝オッズとの勝ち馬 log p の差を出す(事後の記述。学習し直さない)。Windowsの work_dnf。
使い方: python -m analytical_aI.analysis.report_final_odds
"""
import glob
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis.eval_nar_screen import winner_logp

if __name__ == "__main__":
    for nm in ("base", "b2"):
        z = []
        for s in (100, 200):
            fs = sorted(glob.glob(f"runs/nar_final_b2/{nm}_s{s}_*.pkl")); assert len(fs) == 2
            r = pd.concat([pd.read_pickle(f) for f in fs]); w = r[r.win].drop_duplicates("race_id").set_index("race_id")
            z.append((winner_logp(r) - np.log(w.pk_final)).dropna())
        assert z[0].index.equals(z[1].index); x = ((z[0] + z[1]) / 2).values; bs = E._boot_means(x, np.random.default_rng(7))
        print(f"{nm} 対 確定オッズ {x.mean():+.5f} 99%CI[{np.quantile(bs, .005):+.5f},{np.quantile(bs, .995):+.5f}] レース {len(x)}", flush=True)
