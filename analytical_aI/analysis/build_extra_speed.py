"""馬場差補正つきスピード指数(束S)の列を作り、data/cache/extra_speed.pkl に保存する。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_speed [--selftest]
定義・パラメータは memos/prereg_rating.md の追記4で固定。キーは (race_id, horse_number)。
  sf_last / sf_mean3 / sf_best5 / sf_ewm / sf_rel: 前走までの、馬場差補正つきスピード指数(大きいほど速い)の集計。
--selftest: 2025-06-15以降を削って作り直しても、それ以前の列が全く変わらないこと、同日の結果を入れ替えても同日の列が変わらないことを確認する。
"""
import argparse, os, pickle, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
CAP_RATIO, MIN_N, SHR_D = 1.08, 100, 30.0
COLS = ["sf_last", "sf_mean3", "sf_best5", "sf_ewm", "sf_rel"]


def load():
    df = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    df = df[["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "venue_code"]].copy()
    df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int); df["venue_code"] = df["venue_code"].astype(str)
    return df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def compute(df):
    n = len(df)
    dist = pd.to_numeric(df["distance"], errors="coerce").values; t = pd.to_numeric(df["time"], errors="coerce").values
    rk = pd.to_numeric(df["rank"], errors="coerce").values
    pk = t / (dist / 1000.0)
    tw = df.assign(_t=t).groupby("race_id")["_t"].transform("min").values
    ok = np.isfinite(pk) & (t > 0) & np.isfinite(rk) & (t <= tw * CAP_RATIO)
    surf = (df["track_type"].astype(str) != "芝").astype(int).values
    league = (df["race_id"].str[4:6].astype(int) > 10).astype(int).values
    k1 = pd.factorize(pd.Series(list(zip(df["venue_code"], surf, dist))))[0]
    k2 = pd.factorize(pd.Series(list(zip(league, surf, dist))))[0]
    kv = pd.factorize(pd.Series(list(zip(df["date"].values.astype("datetime64[D]").astype(np.int64), df["venue_code"], surf))))[0]
    s1 = np.zeros(k1.max() + 1); c1 = np.zeros(k1.max() + 1); s2 = np.zeros(k2.max() + 1); c2 = np.zeros(k2.max() + 1)
    days = df["date"].values.astype("datetime64[D]").astype(np.int64)
    starts = np.r_[0, np.flatnonzero(np.diff(days)) + 1, n]
    sf = np.full(n, np.nan)
    for a, b in zip(starts[:-1], starts[1:]):
        ix = np.arange(a, b)
        base = np.where(c1[k1[ix]] >= MIN_N, s1[k1[ix]] / np.maximum(c1[k1[ix]], 1), np.where(c2[k2[ix]] >= MIN_N, s2[k2[ix]] / np.maximum(c2[k2[ix]], 1), np.nan))
        res = pk[ix] - base; use = ok[ix] & np.isfinite(res)
        dv = np.zeros(len(ix))
        if use.any():
            g = pd.DataFrame({"kv": kv[ix][use], "r": res[use]}).groupby("kv")["r"].agg(["sum", "count"])
            dvm = (g["sum"] / (g["count"] + SHR_D)); dv = pd.Series(kv[ix]).map(dvm).fillna(0.0).values
        sf[ix] = np.where(ok[ix] & np.isfinite(res), -(res - dv), np.nan)
        u = ok[ix]                                                      # 基準の更新は、その日の終わり
        np.add.at(s1, k1[ix][u], pk[ix][u]); np.add.at(c1, k1[ix][u], 1); np.add.at(s2, k2[ix][u], pk[ix][u]); np.add.at(c2, k2[ix][u], 1)
    hid = pd.factorize(df["horse_id"].astype(str))[0]
    s = pd.Series(sf); g = s.groupby(hid); sh = g.shift(1)
    out = pd.DataFrame(index=df.index)
    out["sf_last"] = sh.values
    out["sf_mean3"] = sh.groupby(hid).rolling(3, min_periods=1).mean().reset_index(level=0, drop=True).sort_index().values
    out["sf_best5"] = sh.groupby(hid).rolling(5, min_periods=1).max().reset_index(level=0, drop=True).sort_index().values
    out["sf_ewm"] = sh.groupby(hid).transform(lambda x: x.ewm(alpha=0.5, ignore_na=True).mean()).values
    out["sf_rel"] = out["sf_mean3"] - out.groupby(df["race_id"].values)["sf_mean3"].transform("mean")
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    df = load()
    if a.selftest:
        full = compute(df); cut = df[df["date"] < "2025-06-01"].reset_index(drop=True); o = compute(cut)
        m = (df["date"] < "2025-06-01").values
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values, full[c].values[m], equal_nan=True)).sum()) for c in COLS})
        d0 = pd.Timestamp("2025-06-15"); sub = df[df["date"] <= d0].reset_index(drop=True); s2 = sub.copy(); mm = (s2["date"] == d0).values
        rng = np.random.default_rng(1)
        for rid, g in s2[mm].groupby("race_id"):
            ix = g.index.values; p = rng.permutation(len(ix)); s2.loc[ix, "time"] = s2.loc[ix, "time"].values[p]; s2.loc[ix, "rank"] = s2.loc[ix, "rank"].values[p]
        o1, o2 = compute(sub), compute(s2)
        print("結果入れ替え(同日): 検査日の行", int(mm.sum()), "変わった行数", {c: int((~np.isclose(o1[c][mm], o2[c][mm], equal_nan=True)).sum()) for c in COLS})
        return
    out = compute(df); o = out.copy(); o.insert(0, "horse_number", df["horse_number"].values); o.insert(0, "race_id", df["race_id"].values)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(os.path.join(root, "data/cache/extra_speed.pkl")); print("保存", o.shape, o[COLS].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
