"""束Rの更新式の比較(穴埋め後の再実行)。事前登録 memos/prereg_rating_variants.md。計算は rating_variants.py と同じで、期間・格子・プラセボだけが違う。
使い方:
  1) Mac: python -m analytical_aI.analysis.rating_variants_v2 --slim      # 前処理キャッシュから必要な列だけを data/cache/rv_slim.pkl に出す
  2) Windows: python -m analytical_aI.analysis.rating_variants_v2 --workers 4   # 出力 data/cache/rating_variants_v2.pkl と標準出力
期間: W1=2021-11-01〜2022-11-01、W2=2022-11-01〜2023-11-01(選定用の窓より前)。それ以後のデータは読まない。
判定: 基準(同格子の最良)との差が W1・W2 の両方で負、かつ全体の99%CI上限<0(日クラスタSE)。各案の最良でプラセボ(レース内で間隔・年齢を入れ替え)も出し、改善の半分以上が残る案は進めない。
"""
import argparse, itertools, multiprocessing as mp, os, pickle, time
import numpy as np, pandas as pd
from analytical_aI.analysis import rating_variants as RV

SLIM = os.path.join(RV.root, "data/cache/rv_slim.pkl")
D = [np.datetime64(x, "D").astype(np.int64) for x in ("2021-11-01", "2022-11-01", "2023-11-01")]
COLS = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "age"]


def setup():
    RV.LO, RV.MID, RV.HI = D; RV.init(pd.read_pickle(SLIM))


def job(cfg):
    c, a, nll, coarse, dd, *_ = RV.work(cfg); return c, a, nll, dd


def cs(d, dd):
    g = pd.Series(d).groupby(dd).agg(["sum", "count"]); n = g["count"].sum(); m = g["sum"].sum() / n
    return m, float(np.sqrt(((g["sum"] - m * g["count"]) ** 2).sum()) / n)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--slim", action="store_true"); ap.add_argument("--workers", type=int, default=4); a = ap.parse_args()
    if a.slim:
        d = pickle.load(open(os.path.join(RV.root, "data/cache/preprocessed.pkl"), "rb"))["df"][COLS].copy(); d["race_id"] = d["race_id"].astype(str)
        d = d.sort_values(["date", "race_id"], kind="stable"); d = d[d["date"] < "2023-11-01"].reset_index(drop=True); d.to_pickle(SLIM); print(d.shape, d.date.max()); return
    grid = list(itertools.product((0.6, 0.8, 1.0), (10.0, 15.0, 25.0))); t = time.time()
    fam = {"kmin": (0.1, 0.2, 0.3), "gam": (0.01, 0.02, 0.03, 0.05, 0.08, 0.12), "lam": (0.1, 0.3, 0.6, 1.0, 1.5, 2.5)}; ix = {"kmin": 2, "gam": 3, "lam": 4}
    def cfg(k, n, f=None, v=0.0):
        c = [k, n, 0.0, 0.0, 0.0]
        if f: c[ix[f]] = v
        return tuple(c)
    cfgs = [cfg(k, n) for k, n in grid] + [cfg(k, n, f, v) for f in fam for v in fam[f] for k, n in grid]
    with mp.get_context("spawn").Pool(a.workers, initializer=setup) as pl:
        res = {}
        for i, r in enumerate(pl.imap_unordered(job, cfgs)):
            res[r[0]] = r
            if i % 10 == 0: print(f"  {i + 1}/{len(cfgs)} {time.time() - t:.0f}s", flush=True)
        base = min((res[cfg(k, n)] for k, n in grid), key=lambda r: r[2].mean()); best = [min((res[cfg(k, n, f, v)] for k, n in grid), key=lambda r: r[2].mean()) for f in fam for v in fam[f]]
        plc = {r[0][:5]: r for r in pl.imap_unordered(job, [b[0] + (1,) for b in best])}
    pickle.dump({"res": res, "plc": plc}, open(os.path.join(RV.root, "data/cache/rating_variants_v2.pkl"), "wb"))
    dd = base[3]; w1 = dd < D[1]; print(f"基準 {base[0][:2]} NLL {base[2].mean():.5f} レース {len(dd)}(W1 {w1.sum()}, W2 {(~w1).sum()})  差=案−基準(負が改善)")
    for b in best:
        assert (b[3] == dd).all(); x = b[2] - base[2]; m, s = cs(x, dd); m1, _ = cs(x[w1], dd[w1]); m2, _ = cs(x[~w1], dd[~w1]); p = float((plc[b[0]][2] - base[2]).mean())
        ok = m1 < 0 and m2 < 0 and m + 2.576 * s < 0; print(f"{str(b[0]):<32} 差 {m:+.5f} SE {s:.5f} W1 {m1:+.5f} W2 {m2:+.5f} プラセボ {p:+.5f}  {'通過' if ok and p > m / 2 else 'プラセボで残る' if ok else '不通過'}")


if __name__ == "__main__":
    main()
