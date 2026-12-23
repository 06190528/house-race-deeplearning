"""束RK(更新幅に下限を付けたレーティング。束Rと同じ7列)の予備比較と列の作成。登録 memos/prereg_rk.md(格子・規則は固定)。
使い方:
  1) Mac: python -m analytical_aI.analysis.build_extra_rk --slim          # 必要な列だけを data/cache/rk_slim.pkl に出す(Windowsへ送る)
  2) Windows: python -m analytical_aI.analysis.build_extra_rk --tune      # 選定用4窓より前だけで24通りを比べ、最良を data/cache/rk_best.json に書く
  3) Windows: python -m analytical_aI.analysis.build_extra_rk --build     # 検査(下限0=束R、切り詰め)が全て0なら data/cache/extra_RK.pkl を保存
"""
import argparse, itertools, json, multiprocessing as mp, os, pickle
import numpy as np, pandas as pd
from analytical_aI.analysis import rating_variants as RV
from analytical_aI.analysis import rating_variants_v2 as V
from analytical_aI.analysis.build_extra_ra import NEED, run
from analytical_aI.data.rating_features import R_COLS

C = os.path.join(RV.root, "data/cache"); SLIM = os.path.join(C, "rk_slim.pkl"); BEST = os.path.join(C, "rk_best.json")


def setup():
    RV.LO, RV.MID, RV.HI = V.D; d = pd.read_pickle(SLIM); RV.init(d[d["date"] < "2023-11-01"].reset_index(drop=True))


def bjob(a):
    k, kw, cut = a; d = pd.read_pickle(SLIM); d = d[d["date"] < cut].reset_index(drop=True) if cut else d
    return k, run(d[NEED], **kw)


def main():
    ap = argparse.ArgumentParser(); [ap.add_argument(x, action="store_true") for x in ("--slim", "--tune", "--build")]; a = ap.parse_args()
    if a.slim:
        d = pickle.load(open(os.path.join(C, "preprocessed.pkl"), "rb"))["df"][NEED + R_COLS].copy(); d["race_id"] = d["race_id"].astype(str)
        d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True).to_pickle(SLIM); print(d.shape, d.date.max())
    if a.tune:
        g = [(k0, n0, km, 0.0, 0.0) for km in (.2, .3, .4, .5) for k0 in (.8, 1.0) for n0 in (5.0, 10.0, 15.0)]
        with mp.get_context("spawn").Pool(4, initializer=setup) as pl: r = pl.map(V.job, [(.8, 25.0, 0.0, 0.0, 0.0)] + g, chunksize=1)
        b, rs = r[0], sorted(r[1:], key=lambda x: x[2].mean()); dd = b[3]; w = dd < V.D[1]; print(f"基準 NLL {b[2].mean():.5f} レース {len(dd)}")
        for x in rs:
            z = x[2] - b[2]; m, s = V.cs(z, dd); m1, m2 = V.cs(z[w], dd[w])[0], V.cs(z[~w], dd[~w])[0]; ok = m1 < 0 and m2 < 0 and m + 2.576 * s < 0
            print(x[0][:3], f"差 {m:+.5f} SE {s:.5f} W1 {m1:+.5f} W2 {m2:+.5f} {'条件を満たす' if ok else '×'}")
            if x is rs[0]: json.dump({"K0": x[0][0], "N0": x[0][1], "kmin": x[0][2], "ok": bool(ok)}, open(BEST, "w"))
    if a.build:
        o = json.load(open(BEST)); assert o.pop("ok"), "予備比較の条件を満たしていない"; kw = {**o, "gam": 0.0}; cut = "2025-06-01"
        with mp.get_context("spawn").Pool(3) as pl: r = dict(pl.map(bjob, [("full", kw, None), ("cut", kw, cut), ("same", dict(K0=.8, N0=15.0, gam=0.0), None)], chunksize=1))
        d = pd.read_pickle(SLIM); f = r["full"]; bad = lambda x, y: sum(int((~np.isclose(x[c].values.astype(float), y[c].values.astype(float), equal_nan=True)).sum()) for c in R_COLS)
        b1, b2 = bad(r["same"], d), bad(r["cut"], f[(d["date"] < cut).values]); print(kw, "下限0と束Rの不一致", b1, "切り詰めの不一致", b2); assert b1 == b2 == 0
        assert not f.duplicated(["race_id", "horse_number"]).any(); f.to_pickle(os.path.join(C, "extra_RK.pkl")); print("保存", f.shape)


if __name__ == "__main__":
    main()
