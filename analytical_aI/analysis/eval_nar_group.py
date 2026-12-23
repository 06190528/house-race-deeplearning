"""「その他」(南関東=場コード42-45以外)だけで学習した専用モデルと、全NARで学習したプールモデルを、「その他」のレースで比べる。事前登録 memos/prereg_group_models.md。
使い方: python -m analytical_aI.analysis.eval_nar_group [--seed-base 100] [--workers 5]   前提: eval_nar_t0 の表(data/cache/nar_t0.pkl)。予測の置き場所も同じ
指標: (1)勝ち馬log p差(専用−プール) (2)確定市場との混合改善 gain(a=0.3、最終が発走前と全頭同じレースを除く)の差。
判定: (2)の99%CI下限>0 かつ4窓中3窓以上で正。
"""
import argparse, json
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis.eval_nar_screen import winner_logp

A = 0.3


def gain(r):
    r = r.copy(); same = pd.Series(np.isclose(r.o_final, r.o_used, rtol=1e-9), index=r.index).groupby(r.race_id).transform("all"); r = r[~same]
    pm = r.pm / r.groupby("race_id").pm.transform("sum"); pk = r.pk_final / r.groupby("race_id").pk_final.transform("sum")
    m = pk ** (1 - A) * pm ** A; m = m / m.groupby(r.race_id).transform("sum"); w = r.win.values
    return pd.Series(np.log(m[w].values) - np.log(pk[w].values), index=r.race_id[w].values)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--workers", type=int, default=5); a = ap.parse_args()
    meta = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); f = T.feats_of("P+R+B1+O", meta, d)
    other = ~d["race_id"].str[4:6].isin(["42", "43", "44", "45"])
    _, pool = T.predict(d, f, meta, a); _, own = T.predict(d[other].reset_index(drop=True), f, meta, a); rng = np.random.default_rng(7)
    for nm, fn in (("LL差", winner_logp), ("gain差(判定)", gain)):
        diffs = []
        for p, o in zip(pool, own):
            x, y = fn(p), fn(o); assert y.index.isin(x.index).all(); diffs.append((y - x.reindex(y.index)).values)
        z = np.concatenate(diffs); bs = E._boot_means(z, rng); lo, hi = np.quantile(bs, [.005, .995]); per = [round(float(v.mean()), 5) for v in diffs]
        print(f"{nm} 専用−プール {z.mean():+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {per} n={len(z)} 条件 {'満たす' if lo > 0 and sum(v > 0 for v in per) >= 3 else '満たさない'}", flush=True)


if __name__ == "__main__":
    main()
