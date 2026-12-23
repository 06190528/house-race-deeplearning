"""束MR(過去の市場が付けた強さ、5列)のJRA版を作る。登録 memos/prereg_mr_jra_20261224.md。計算は build_extra_mrhh と同じ関数、更新の設定もNARで選んだ値で固定。
使い方(Windowsの work_jra、約1分): python -m analytical_aI.analysis.build_extra_mr_jra   → 検査が全て通れば data/cache/extra_MRJ.pkl
前提(data/cache): jra_hist.pkl(補完後)、c5_slim.pkl、jra_t0.pkl、final_odds.pkl(extract_final_odds.py)
"""
import multiprocessing as mp, os
import numpy as np, pandas as pd
from analytical_aI.analysis import build_extra_mrhh as B
KEY, MR, C = B.KEY, B.MR, B.C; KMIN, N0, PRE, CUT, DAY = .1, 3.0, "2023-01-01", "2025-06-01", "2025-05-18"
RES = ["rank", "time", "odds_final"]


def rd(n):
    d = pd.read_pickle(os.path.join(C, n)); d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); return d


def load(cut=None, shuffle=False):
    d = rd("jra_hist.pkl")[KEY + ["horse_id", "date", "odds", "distance", "track_type", "rt_rel"]]; n = len(d); d["track_type"] = d["track_type"].astype(object)
    for f, c in (("c5_slim.pkl", ["rank", "time", "weight_carried"]), ("final_odds.pkl", ["odds_final"])):
        d = d.merge(rd(f)[KEY + c], on=KEY, how="left", validate="1:1", indicator=True); assert len(d) == n and (d.pop("_merge") == "both").all(), f
    assert np.isclose(d["odds"], d["odds_final"]).all(), "③確定オッズが違う"; d = d.drop(columns="odds")
    if cut: d = d[d["date"] < cut]
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True); assert not d.duplicated(["horse_id", "date"]).any()
    if shuffle:
        g = np.random.default_rng(0)
        for _, ix in d.index[d["date"] == DAY].to_series().groupby(d["race_id"]): d.loc[ix, RES] = d.loc[g.permutation(ix.values), RES].values
    return d


def make(j):
    d = load(*j[:2]); coef = j[2]; rid = d["race_id"].values; yc = B.perf(d)[1]; rt = d["rt_rel"].values
    if not j[1]: assert np.nanmax(np.abs(pd.Series(yc).groupby(rid).mean())) < 1e-6, "束Rの期待値が jra_hist と合わない"
    y = B.dm(-np.log(d["odds_final"].values), rid); s, chg = B.market(d, y, KMIN, N0); rel = B.dm(s, rid)
    if coef is None:
        e = (d["date"] < PRE).values; m = e & np.isfinite(rel); coef = float((rel[m] * rt[m]).sum() / (rt[m] ** 2).sum()), float((yc[e] * y[e]).sum() / (y[e] ** 2).sum())
    h = d["horse_id"].astype(str); ov = pd.Series(yc - coef[1] * y); cs = ov.groupby(h).cumsum().values - ov.values; cn = ov.groupby(h).cumcount().values
    op = d[KEY].merge(rd("jra_t0.pkl")[KEY + ["odds_pre"]], on=KEY, how="left")["odds_pre"].values; o = d[KEY + ["date"]].copy()
    o["mr_rel"] = rel; o["mr_chg"] = chg; o["mr_gap_mkt"] = rel - B.dm(-np.log(op), rid); o["mr_gap_rt"] = rel - coef[0] * rt; o["mr_over"] = np.where(cn > 0, np.round(cs, 9) / (cn + 3), np.nan)
    return o, coef


def diff(x, y): return sum(int((~np.isclose(x[c].values, y[c].values, atol=1e-7, equal_nan=True)).sum()) for c in MR)


def main():
    f, coef = make((None, False, None)); print("a, b", coef)
    with mp.get_context("spawn").Pool(2) as p: (c, _), (s, _) = p.map(make, [(CUT, False, coef), (None, True, coef)], chunksize=1)
    m, l = (f["date"] == DAY).values, (f["date"] > DAY).values; r = diff(c, f[f["date"] < CUT]), diff(s[m], f[m]), diff(s[l], f[l]); print("①切り詰め", r[0], "②当日の入れ替え", r[1], "(行", int(m.sum()), ") 翌日以降に変わる値", r[2])
    t = rd("jra_t0.pkl")[KEY].merge(f, on=KEY, how="left", indicator=True); lack = int((t["_merge"] != "both").sum()); print("④キーが無い行", lack, "/", len(t)); assert r[0] == r[1] == lack == 0 and r[2] > 0 and m.sum() > 0
    f[KEY + MR].to_pickle(os.path.join(C, "extra_MRJ.pkl")); print("保存", f.shape, "表での被覆", t[MR].notna().mean().round(3).to_dict()); print(t[MR].describe().T.round(3).to_string())


if __name__ == "__main__":
    main()
