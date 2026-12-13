"""束D・M・C・P・Aの列を作り、data/cache/extra_{D,M,C,P,A}.pkl に保存する。定義は memos/prereg_dmcpa.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_dmcpa [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体で作った値と一致するか(不一致行数が0か)を表示する(保存しない)。
前提: data/cache/preprocessed.pkl に rt(束R)がある。キーは (race_id, horse_number)。
リーク: 馬ごとの過去は「当日より厳密に前」の行だけ。同一レースの他馬の結果・オッズ・人気は使わない。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = {"D": ["d_cog3_diff", "d_cog5_diff", "d_out_range", "d_top3_n", "d_best_diff"],
        "M": ["m_vchg", "m_vnew", "m_nven", "m_lchg", "m_vchg3"],
        "C": ["c_tr_n", "c_ow_n", "c_tr_top", "c_jk_horse_n", "c_jk_horse_wr"],
        "P": ["p_peak_gap", "p_peak_age", "p_rt_sd8", "p_below_mean"],
        "A": ["a_age_rt_dev", "a_gain180", "a_gain365"]}
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "distance", "venue_code", "jockey_id", "trainer_id", "owner_id", "rt", "age"]


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    d["rank"] = pd.to_numeric(d["rank"], errors="coerce"); d["distance"] = pd.to_numeric(d["distance"], errors="coerce")
    d["venue"] = d["venue_code"].astype(str); d["lg"] = (d["race_id"].str[4:6].astype(int) > 10).astype(int)
    return d.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True)


def per_horse(d):
    """D・M・P と、A のうち馬ごとの列(a_gain*)。馬ごとに並んでいる前提。"""
    hid = pd.factorize(d["horse_id"].astype(str))[0]; days = d["date"].values.astype("datetime64[D]").astype(np.int64)
    dist = d["distance"].values; rk = d["rank"].values; rt = d["rt"].values; ven = pd.factorize(d["venue"])[0]; lg = d["lg"].values
    n = len(d); names = [c for k in "DMPA" for c in COLS[k] if c != "a_age_rt_dev"]
    o = {c: np.full(n, np.nan) for c in names}
    starts = np.r_[0, np.flatnonzero(np.diff(hid)) + 1, n]
    for a, b in zip(starts[:-1], starts[1:]):
        dd = days[a:b]; di = dist[a:b]; r = rk[a:b]; t = rt[a:b]; v = ven[a:b]; l = lg[a:b]
        pk = np.searchsorted(dd, dd, side="left")          # 当日より前の走の数(厳密に前)
        for k in range(b - a):
            p = pk[k]; i = a + k
            if p == 0:
                o["d_top3_n"][i] = 0; o["m_nven"][i] = 0
                continue
            pd_ = di[:p]; pr = r[:p]; top = pr <= 3
            o["d_top3_n"][i] = top.sum()
            if top.any():
                dt = pd_[top]; o["d_cog3_diff"][i] = di[k] - np.nanmean(dt)
                o["d_out_range"][i] = max(0.0, di[k] - np.nanmax(dt), np.nanmin(dt) - di[k])
            o["d_cog5_diff"][i] = di[k] - np.nanmean(pd_[-5:])
            if np.isfinite(pr).any():
                best = np.nanmin(pr); j = np.flatnonzero(pr == best)[-1]; o["d_best_diff"][i] = di[k] - pd_[j]
            pv = v[:p]; pl = l[:p]
            o["m_vchg"][i] = float(v[k] != pv[-1]); o["m_vnew"][i] = float(v[k] not in set(pv)); o["m_nven"][i] = len(set(pv))
            o["m_lchg"][i] = float(l[k] != pl[-1])
            q = np.r_[pv[-3:], v[k]]; o["m_vchg3"][i] = float((np.diff(q) != 0).sum())
            pt = t[:p]
            if p >= 3 and np.isfinite(pt).sum() >= 3:
                j = int(np.nanargmax(pt)); o["p_peak_gap"][i] = np.nanmax(pt) - t[k]; o["p_peak_age"][i] = dd[k] - dd[j]
                o["p_below_mean"][i] = t[k] - np.nanmean(pt)
            w = np.r_[t[max(0, k - 7):k], t[k]]
            if len(w) >= 4 and np.isfinite(w).all(): o["p_rt_sd8"][i] = np.std(w)
            for nm, g in (("a_gain180", 180), ("a_gain365", 365)):
                m = np.flatnonzero(dd[:p] <= dd[k] - g)
                if len(m): o[nm][i] = t[k] - t[m[-1]]
    return pd.DataFrame(o)


def race_level(d):
    """C(同レース・騎手×馬)と a_age_rt_dev。行の並びは変えない(馬ごと順のまま)。"""
    o = pd.DataFrame(index=d.index)
    gr = d.groupby(["race_id", "trainer_id"]); o["c_tr_n"] = gr["horse_number"].transform("size").astype(float)
    o["c_ow_n"] = d.groupby(["race_id", "owner_id"])["horse_number"].transform("size").astype(float)
    mx = gr["rt"].transform("max"); o["c_tr_top"] = np.where(d["rt"].isna() | mx.isna(), np.nan, (d["rt"] >= mx).astype(float))
    win = (d["rank"] == 1).astype(float)
    t = d[["horse_id", "jockey_id", "date"]].copy(); t["win"] = win; t["_o"] = np.arange(len(t))
    t = t.sort_values(["horse_id", "jockey_id", "date", "_o"], kind="stable")
    g = t.groupby(["horse_id", "jockey_id"]); gd = t.groupby(["horse_id", "jockey_id", "date"])
    n_ = g.cumcount() - gd.cumcount()
    w_ = (g["win"].cumsum() - t["win"]) - (gd["win"].cumsum() - t["win"])
    t["n"] = n_.astype(float); t["wr"] = w_ / (n_ + 3.0)
    t = t.sort_values("_o"); o["c_jk_horse_n"] = t["n"].values; o["c_jk_horse_wr"] = t["wr"].values
    # a_age_rt_dev: 同リーグ・同年齢の全出走の出走前rt平均(当日より前の累計)
    s = d[["lg", "age", "date", "rt"]].copy(); s["_o"] = np.arange(len(s))
    gg = s.groupby(["lg", "age", "date"]).agg(sm=("rt", "sum"), cn=("rt", "count")).reset_index().sort_values("date", kind="stable")
    cs = gg.groupby(["lg", "age"])[["sm", "cn"]].cumsum(); gg["sm"] = cs["sm"] - gg["sm"]; gg["cn"] = cs["cn"] - gg["cn"]
    s = s.merge(gg, on=["lg", "age", "date"], how="left").sort_values("_o")
    mean = np.where(s["cn"].values >= 200, s["sm"].values / np.maximum(s["cn"].values, 1), np.nan)
    o["a_age_rt_dev"] = d["rt"].values - mean
    return o


def compute(d):
    ph = per_horse(d); rl = race_level(d)
    return pd.concat([ph, rl], axis=1)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d = load(); allc = [c for v in COLS.values() for c in v]
    full = compute(d)
    if a.selftest:
        m = (d["date"] < "2025-06-01").values; sub = d[m].reset_index(drop=True); o = compute(sub); f = full[m].reset_index(drop=True)
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in allc}); return
    key = d[["race_id", "horse_number"]].reset_index(drop=True)
    for k, cs in COLS.items():
        o = pd.concat([key, full[cs].reset_index(drop=True)], axis=1); assert not o.duplicated(["race_id", "horse_number"]).any()
        o.to_pickle(os.path.join(root, f"data/cache/extra_{k}.pkl")); print(k, o.shape, o[cs].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
