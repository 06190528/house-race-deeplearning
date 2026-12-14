"""束R2(着差の広がり補正つきレーティング)の列を作り data/cache/extra_R2.pkl に保存。定義は memos/prereg_r2.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_r2 [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。scaleは当日より前のレースのみ。オッズ不使用。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import K0, N0, KG, CAP, BANDS, run
from analytical_aI.analysis.build_extra_z import excl_by_date
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["rt2", "rt2_rel", "rt2_n", "rt2_chg", "rt2_diff"]
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "track_condition"]


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); d["horse_id"] = d["horse_id"].astype(str)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def row_scale(d):
    t = pd.to_numeric(d["time"], errors="coerce"); w = pd.to_numeric(d["weight_carried"], errors="coerce"); dist = pd.to_numeric(d["distance"], errors="coerce")
    g = d["race_id"]; dt = t - t.groupby(g).transform("min"); dk = dist.fillna(1600.0).clip(lower=800.0) / 1000.0
    wm = w.groupby(g).transform("mean").fillna(0.0)
    adj = dt / dk - KG * (w - wm).where(w.notna(), 0.0)
    y = np.clip(adj.fillna(CAP), 0, CAP)
    r = pd.DataFrame({"race_id": g, "y": y}).groupby("race_id", sort=False).agg(sp=("y", "std")).reset_index()
    r = r.merge(d.groupby("race_id", sort=False).agg(date=("date", "first"), surf=("track_type", "first"), dist=("distance", "first"), c=("track_condition", "first")).reset_index(), on="race_id")
    r["v"] = r["race_id"].str[4:6]; r["band"] = np.digitize(pd.to_numeric(r["dist"], errors="coerce").fillna(-1).values, BANDS)
    for c in ["surf", "c"]: r[c] = r[c].astype(str)
    r = r.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    num = excl_by_date(r, ["v", "surf", "band", "c"], "sp", minn=30); den = excl_by_date(r, ["v", "surf"], "sp", minn=30)
    r["scale"] = np.clip(np.where(np.isfinite(num) & np.isfinite(den) & (den > 0), num / den, 1.0), 0.5, 2.0)
    return d[["race_id"]].merge(r[["race_id", "scale"]], on="race_id", how="left")["scale"].values


def compute(d):
    d = d.copy(); sc = row_scale(d)
    o2, _ = run(d, K0, N0, scale=sc); o1, _ = run(d, K0, N0)
    o = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values})
    o["rt2"] = o2["rt"]; o["rt2_rel"] = o2["rt_rel"]; o["rt2_n"] = o2["rt_n"]; o["rt2_chg"] = o2["rt_chg"]; o["rt2_diff"] = o2["rt"] - o1["rt"]
    return o


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        full = compute(d0); m = (d0["date"] < "2025-06-01").values
        o = compute(d0[m].reset_index(drop=True)); f = full[m].reset_index(drop=True)
        print("切り詰め: 行数", len(o), "不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d0); assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_R2.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict()); print(out[COLS].describe().T.iloc[:, :8])


if __name__ == "__main__":
    main()
