"""束MR(過去の市場が付けた強さ)と束HH(直接対決)の列を作る。定義・規則は memos/prereg_mr_hh_20261224.md で固定。NARのみ。
入力(data/cache): rk_slim.pkl(結果と束R)、final_odds.pkl(extract_final_odds.py)、nar_t0f.pkl(odds_pre と行の並び)
使い方(Windows、各1〜2分):
  python -m analytical_aI.analysis.build_extra_mrhh --pre     # K の選択と、4窓を使う前の関門(2023-11-01より前だけ) → mrhh_pre.json
  python -m analytical_aI.analysis.build_extra_mrhh --build   # リーク検査が全て0なら extra_MR.pkl / extra_HH.pkl を保存
"""
import argparse, itertools, json, multiprocessing as mp, os
import numpy as np, pandas as pd
from scipy.optimize import minimize
from analytical_aI.data.rating_features import run as run_r, K0, N0
root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")); C = os.path.join(root, "data/cache")
MR = ["mr_rel", "mr_chg", "mr_gap_mkt", "mr_gap_rt", "mr_over"]; HH = ["hh_off", "hh_n", "hh_cov"]; KEY = ["race_id", "horse_number"]
PRE, W1, W2 = "2023-11-01", ("2021-11-01", "2022-11-01"), ("2022-11-01", "2023-11-01"); GRID = list(itertools.product((.1, .2, .3, .5), (1.0, 3.0)))


def load(cut=None, shuffle=None):
    d = pd.read_pickle(os.path.join(C, "rk_slim.pkl")); d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    d = d[d["race_id"].str[4:6].astype(int) > 10]
    if cut: d = d[d["date"] < cut]
    n = len(d); d = d.merge(pd.read_pickle(os.path.join(C, "final_odds.pkl")), on=KEY, how="left", validate="1:1"); assert len(d) == n
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    assert not d.duplicated(["horse_id", "date"]).any(), "同じ馬が同じ日に2回"
    if shuffle:                                                       # 検査2: その日の結果と確定オッズをレース内で入れ替える
        g = np.random.default_rng(0)
        for _, ix in d.index[d["date"] == shuffle].to_series().groupby(d["race_id"]):
            d.loc[ix, ["rank", "time", "odds_final"]] = d.loc[g.permutation(ix.values), ["rank", "time", "odds_final"]].values
    return d


def dm(x, rid): return x - pd.Series(x).groupby(rid).transform("mean").values      # レース内平均との差(NaNは除いて平均)


def perf(d):
    """束Rの超過成績 resid と、成績のレース内差 yc(= resid + 期待)。"""
    res = np.full(len(d), np.nan); o, _ = run_r(d, K0, N0, want_feat=False, resid_out=res)
    return res, res + d["rt_rel"].values


def market(d, y, kmin, n0):
    """市場の強さ s(出走前)と前回の更新量。初出走はNaN。1日分を処理してから更新。"""
    h = pd.factorize(d["horse_id"].astype(str))[0]; p = (d["track_type"].astype(str) != "芝").astype(int).values; rid = pd.factorize(d["race_id"])[0]
    st = np.r_[0, np.flatnonzero(np.diff(rid)) + 1, len(d)]; day = d["date"].values.astype("datetime64[D]").astype(int); nh = h.max() + 1
    S = np.full((2, nh), np.nan); N = np.zeros((2, nh)); L = np.full((2, nh), np.nan); s = np.full(len(d), np.nan); c = s.copy(); pend = []
    for q in range(len(st) - 1):
        a, b = st[q], st[q + 1]
        if pend and day[a] != pend[0][0]:
            for _, pp, hh, v, u in pend: S[pp, hh] = v; N[pp, hh] += 1; L[pp, hh] = u
            pend = []
        pp, hh = p[a], h[a:b]; r = S[pp, hh]; s[a:b] = r; c[a:b] = L[pp, hh]; yy = y[a:b]; ok = np.isfinite(yy)
        if ok.sum() < 2: continue
        r0 = np.nan_to_num(r[ok]); K = np.maximum(kmin, 1.0 / (1.0 + N[pp, hh[ok]] / n0)); u = K * (yy[ok] - (r0 - r0.mean())); pend.append((day[a], pp, hh[ok], r0 + u, u))
    return s, c


def h2h(d, res):
    """相手ごとの過去の対戦での超過成績の差を、今日の相手全員で合計する。"""
    h = pd.factorize(d["horse_id"].astype(str))[0].astype(np.int64); nh = h.max() + 1; rid = pd.factorize(d["race_id"])[0]; st = np.r_[0, np.flatnonzero(np.diff(rid)) + 1, len(d)]
    I, J = [], []
    for a, b in zip(st[:-1], st[1:]): i, j = np.triu_indices(b - a, 1); I.append(a + i); J.append(a + j)
    I, J = np.concatenate(I), np.concatenate(J); sg = np.where(h[I] < h[J], 1.0, -1.0); k = np.minimum(h[I], h[J]) * nh + np.maximum(h[I], h[J])
    o = np.argsort(k, kind="stable"); ks = k[o]; x = (np.nan_to_num(res[I] - res[J]) * sg)[o]; new = np.r_[True, ks[1:] != ks[:-1]]; first = np.maximum.accumulate(np.where(new, np.arange(len(ks)), 0))
    cs = np.r_[0.0, np.cumsum(x)]; cum = cs[np.arange(len(ks))] - cs[first]; cnt = np.arange(len(ks)) - first      # 自分より前の対戦だけの合計・回数(行は日付順)
    P = np.empty(len(ks)); P[o] = cum; Q = np.empty(len(ks)); Q[o] = cnt; P *= sg; n = len(d)
    s = np.bincount(I, P, n) - np.bincount(J, P, n); m = np.bincount(I, Q, n) + np.bincount(J, Q, n); met = np.bincount(I, Q > 0, n) + np.bincount(J, Q > 0, n); fs = np.repeat(np.diff(st), np.diff(st))
    return {"hh_off": np.where(m > 0, np.round(s, 9) / (m + 3), np.nan), "hh_n": np.log1p(m), "hh_cov": met / np.maximum(fs - 1, 1)}


def make(cut=None, shuffle=None, kmin=.2, n0=3.0, coef=None, which="both"):
    d = load(cut, shuffle); rid = d["race_id"].values; out = d[KEY + ["date"]].copy(); res, yc = perf(d)
    if which != "MR":
        for c, v in h2h(d, res).items(): out[c] = v
    y = dm(-np.log(d["odds_final"].where(d["odds_final"] > 0).values), rid); s, chg = market(d, y, kmin, n0); rel = dm(s, rid); rt = d["rt_rel"].values
    if coef is None:
        e = (d["date"] < PRE).values; m = e & np.isfinite(rel); m2 = e & np.isfinite(y) & np.isfinite(yc)
        coef = float((rel[m] * rt[m]).sum() / (rt[m] ** 2).sum()), float((yc[m2] * y[m2]).sum() / (y[m2] ** 2).sum())
    ov = pd.Series(np.nan_to_num(yc - coef[1] * y)); ok = pd.Series((np.isfinite(yc) & np.isfinite(y)).astype(float)); ov = ov * ok; hid = d["horse_id"].astype(str)
    cs = ov.groupby(hid).cumsum().values - ov.values; cn = ok.groupby(hid).cumsum().values - ok.values
    op = d[KEY].merge(pd.read_pickle(os.path.join(C, "nar_t0f.pkl"))[KEY + ["odds_pre"]], on=KEY, how="left")["odds_pre"].values
    out["mr_rel"] = rel; out["mr_chg"] = chg; out["mr_gap_mkt"] = rel - dm(-np.log(np.where(op > 0, op, np.nan)), rid); out["mr_gap_rt"] = rel - coef[0] * rt; out["mr_over"] = np.where(cn > 0, np.round(cs, 9) / (cn + 3), np.nan)
    return out, coef


def fit(X, st, w, n):
    """条件付きロジット。X: 行×列(レース順)、w: 勝ち馬の行番号。返り値: 係数と、レースごとの勝ち馬の対数尤度を返す関数"""
    def ll(b, X, st, w): u = X @ b; m = np.maximum.reduceat(u, st); return u[w] - m - np.log(np.add.reduceat(np.exp(u - np.repeat(m, np.diff(np.r_[st, len(u)]))), st))
    return minimize(lambda b: -ll(b, X, st, w).mean(), np.r_[1.0, np.zeros(X.shape[1] - 1)], method="BFGS").x, ll


def races(z, win):
    """対象期間で、勝ち馬がちょうど1頭・オッズがそろうレースの (表, 開始位置, 勝ち馬の位置)"""
    t = z[(z["date"] >= win[0]) & (z["date"] < win[1])]; g = t.groupby("race_id"); ok = (g["win"].transform("sum") == 1) & (g["lp"].transform("count") == g["lp"].transform("size"))
    t = t[ok].reset_index(drop=True); r = pd.factorize(t["race_id"])[0]; return t, np.r_[0, np.flatnonzero(np.diff(r)) + 1], np.flatnonzero(t["win"].values)


def table(x):
    t = pd.read_pickle(os.path.join(C, "nar_t0f.pkl")); t = t[t["date"] < PRE][KEY + ["date", "odds_pre", "rt_rel"]]
    r = pd.read_pickle(os.path.join(C, "rk_slim.pkl"))[KEY + ["rank"]]; r["race_id"] = r["race_id"].astype(str); r["horse_number"] = r["horse_number"].astype(int)
    t = t.merge(r, on=KEY, validate="1:1").merge(x.drop(columns="date"), on=KEY, how="left", validate="1:1"); t["win"] = t["rank"] == 1; t["lp"] = -np.log(t["odds_pre"].where(t["odds_pre"] > 0)); return t.sort_values(["date", "race_id"], kind="stable")


def gate(z, cols):
    """W1で当てはめ、W2での勝ち馬の対数尤度の差(束あり − なし)。"""
    (a, sa, wa), (b, sb, wb) = races(z, W1), races(z, W2); r = []
    for cs in ([], cols):
        f = ["lp", "rt_rel"] + cs; mu, sd = a[f].mean(), a[f].std(); mu["lp"], sd["lp"] = 0, 1
        A, B = [((q[f] - mu) / sd).fillna(0).values for q in (a, b)]; co, ll = fit(A, sa, wa, len(sa)); r.append((co, ll(co, A, sa, wa), ll(co, B, sb, wb)))
    x = r[1][2] - r[0][2]; return {"W1内": float((r[1][1] - r[0][1]).mean()), "W2差": float(x.mean()), "SE": float(x.std() / len(x) ** .5), "レース": [len(sa), len(sb)], "係数": dict(zip(["lp", "rt_rel"] + cols, np.round(r[1][0], 4).tolist()))}


def job(k): x, co = make(cut=PRE, kmin=k[0], n0=k[1], which="MR"); return k, co, x


def bjob(a): return a[0], make(**a[1])[0]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--pre", action="store_true"); ap.add_argument("--build", action="store_true"); a = ap.parse_args(); J = os.path.join(C, "mrhh_pre.json")
    if a.pre:
        with mp.get_context("spawn").Pool(4) as pl: r = pl.map(job, GRID, chunksize=1)
        z = table(make(cut=PRE, kmin=GRID[0][0], n0=GRID[0][1])[0]); sc = []
        for k, co, x in r:
            w, st, wi = races(z.drop(columns=["mr_rel"]).merge(x[KEY + ["mr_rel"]], on=KEY, how="left"), W1); X = w[["lp", "rt_rel", "mr_rel"]].fillna(0).values; b, ll = fit(X, st, wi, 0); sc.append(ll(b, X, st, wi).mean()); print(k, "W1の対数尤度", round(sc[-1], 6), "係数", b.round(3), flush=True)
        i = int(np.argmax(sc)); k, co, x = r[i]; z = z.drop(columns=MR).merge(x[KEY + MR], on=KEY, how="left"); print("選択", k, "a,b", co, "被覆", z[MR + HH].notna().mean().round(3).to_dict())
        g = {n: gate(z, c) for n, c in (("MR", MR), ("HH", HH))}; print(json.dumps(g, ensure_ascii=False, indent=1)); json.dump({"kmin": k[0], "n0": k[1], "coef": co, "gate": g}, open(J, "w"), ensure_ascii=False)
    if a.build:
        o = json.load(open(J)); kw = dict(kmin=o["kmin"], n0=o["n0"], coef=tuple(o["coef"])); cut, dy = "2025-06-01", "2025-05-15"
        with mp.get_context("spawn").Pool(3) as pl: r = dict(pl.map(bjob, [("full", kw), ("cut", dict(cut=cut, **kw)), ("shuf", dict(shuffle=dy, **kw))], chunksize=1))
        f = r["full"]; t = pd.read_pickle(os.path.join(C, "nar_t0f.pkl"))[KEY + ["odds"]].merge(pd.read_pickle(os.path.join(C, "final_odds.pkl")), on=KEY, how="left"); print("確定オッズの不一致(nar_t0fと)", int((~np.isclose(t["odds"], t["odds_final"])).sum()), "/", len(t))
        cmp = lambda x, y: sum(int((~np.isclose(x[c].values.astype(float), y[c].values.astype(float), atol=1e-7, equal_nan=True)).sum()) for c in MR + HH)
        b1 = cmp(r["cut"], f[f["date"] < cut]); m = (f["date"] == dy).values; b2 = cmp(r["shuf"][m], f[m]); later = cmp(r["shuf"][(f["date"] > dy).values], f[f["date"] > dy]); print("切り詰めの不一致", b1, "/ 当日の入れ替えの不一致", b2, "(行", int(m.sum()), ") / 翌日以降に変わる値(0なら検査が空振り)", later); assert b1 == b2 == 0 and later > 0
        for n, c in (("MR", MR), ("HH", HH)): f[KEY + c].to_pickle(os.path.join(C, f"extra_{n}.pkl"))
        print("保存", f.shape, f[MR + HH].describe().T.round(3).to_string())


if __name__ == "__main__":
    main()
