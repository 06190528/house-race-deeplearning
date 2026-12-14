"""束Z(NAR馬場の推定)の列を作り data/cache/extra_Z.pkl に保存。定義は memos/prereg_z.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_z [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。同日は番号が小さいレースのみ、過去は日付厳密前。オッズ不使用。
"""
import argparse, json, os, pickle
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import K0, N0, run
from analytical_aI.analysis.build_extra_x import excl_mean
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["z_day_eff", "z_day_n", "z_cond_dev", "z_rain72", "z_bin_off", "z_bin_n"]
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "track_condition", "race_grade"]
THR = 0.4


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); d["horse_id"] = d["horse_id"].astype(str)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def excl_by_date(r, keys, val, minn=1):
    """keys(+date)ごとに、当日より前の val の平均(件数minn未満はNaN)。rは1行=1レース。"""
    g = r.assign(_v=r[val].fillna(0.0), _c=r[val].notna().astype(int)).groupby(keys + ["date"], sort=True)[["_v", "_c"]].sum().reset_index()
    g["cs"] = g.groupby(keys)["_v"].cumsum() - g["_v"]; g["cn"] = g.groupby(keys)["_c"].cumsum() - g["_c"]
    m = r[keys + ["date"]].merge(g[keys + ["date", "cs", "cn"]], on=keys + ["date"], how="left")
    return np.where(m["cn"].values >= minn, m["cs"].values / np.maximum(m["cn"].values, 1), np.nan)


def race_level(d):
    r = d.groupby("race_id", sort=True).agg(date=("date", "first"), surf=("track_type", "first"), dist=("distance", "first"), t=("time", "median"), g=("race_grade", "first"), c=("track_condition", "first")).reset_index()
    r["v"] = r["race_id"].str[4:6]; r["n"] = r["race_id"].str[-2:].astype(int)
    r["kmt"] = pd.to_numeric(r["t"], errors="coerce") / pd.to_numeric(r["dist"], errors="coerce") * 1000
    for c in ["surf", "g", "c", "dist"]: r[c] = r[c].astype(str)
    r = r.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    r["base"] = excl_by_date(r, ["v", "surf", "dist", "g"], "kmt", minn=20); r["dm"] = r["kmt"] - r["base"]
    r = r.sort_values(["date", "v", "surf", "n"], kind="stable").reset_index(drop=True)
    gk = [r["date"], r["v"], r["surf"]]; x = r["dm"].fillna(0.0); cnt = r["dm"].notna().astype(int)
    cs = x.groupby(gk).cumsum() - x; cn = cnt.groupby(gk).cumsum() - cnt
    r["z_day_n"] = cn.values; r["z_day_eff"] = np.where(cn > 0, cs / cn.clip(lower=1), np.nan)
    r = r.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    r["z_cond_dev"] = r["z_day_eff"] - excl_by_date(r, ["v", "surf", "c"], "z_day_eff", minn=5)
    r["bin"] = np.where(r["z_day_eff"].isna(), "u", np.where(r["z_day_eff"] < -THR, "fast", np.where(r["z_day_eff"] > THR, "slow", "mid")))
    return r


def rain(r):
    w = json.load(open(os.path.join(root, "data/weather_hourly.json")))
    out = np.full(len(r), np.nan)
    for i, (v, dt) in enumerate(zip(r["v"].values, r["date"].values)):
        day = pd.Timestamp(dt); s = 0.0; ok = True
        for k, sl in ((2, slice(None)), (1, slice(None)), (0, slice(0, 10))):
            e = w.get(f"{v}_{(day - pd.Timedelta(days=k)).strftime('%Y%m%d')}")
            if e is None or "p" not in e: ok = False; break
            s += float(np.nansum(np.array(e["p"], dtype=float)[sl]))
        if ok: out[i] = s
    return out


def compute(d):
    d = d.copy(); resid = np.full(len(d), np.nan)
    run(d, K0, N0, want_feat=False, resid_out=resid); d["resid"] = resid
    r = race_level(d); r["z_rain72"] = rain(r)
    d = d.merge(r[["race_id", "z_day_eff", "z_day_n", "z_cond_dev", "z_rain72", "bin"]], on="race_id", how="left")
    off, n = excl_mean(d, "bin"); unk = (d["bin"] == "u").values
    o = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values})
    o["z_bin_off"] = np.where(unk, np.nan, off); o["z_bin_n"] = np.where(unk, np.nan, n)
    for c in ["z_day_eff", "z_day_n", "z_cond_dev", "z_rain72"]: o[c] = d[c].values
    return o[["race_id", "horse_number"] + COLS]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        full = compute(d0); m = (d0["date"] < "2025-06-01").values
        o = compute(d0[m].reset_index(drop=True)); f = full[full["race_id"].isin(set(o["race_id"]))].reset_index(drop=True)
        print("切り詰め: 行数", len(o), len(f), "不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d0); assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_Z.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict()); print(out[COLS].describe().T.iloc[:, :8])


if __name__ == "__main__":
    main()
