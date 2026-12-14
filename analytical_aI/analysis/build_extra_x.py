"""束X(超過成績×馬場状態・枠・芝ダ)の列を作り data/cache/extra_X.pkl に保存。定義は memos/prereg_x.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_x [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
超過成績は rating_features.run の resid(実際−レーティング期待)。当日より厳密に前の同一馬の走のみ(同日は使わない)。縮約 SHR=3.0。オッズ不使用。
キー (race_id, horse_number)。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import K0, N0, SHR, run
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["x_cond_off", "x_cond_n", "x_frame_off", "x_frame_n", "x_surf_off"]
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "track_condition"]


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); d["horse_id"] = d["horse_id"].astype(str)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def excl_mean(d, key):
    """key列(+horse_id)ごとに、当日より前の resid の Σ/(n+SHR) と n。"""
    g = d.groupby(["horse_id", key, "date"], sort=True)["resid"].agg(["sum", "count"]).reset_index()
    g["cs"] = g.groupby(["horse_id", key])["sum"].cumsum() - g["sum"]; g["cn"] = g.groupby(["horse_id", key])["count"].cumsum() - g["count"]
    m = d[["horse_id", key, "date"]].merge(g[["horse_id", key, "date", "cs", "cn"]], on=["horse_id", key, "date"], how="left")
    return (m["cs"].values / (m["cn"].values + SHR)), m["cn"].values


def compute(d):
    d = d.copy(); resid = np.full(len(d), np.nan)
    run(d, K0, N0, want_feat=False, resid_out=resid); d["resid"] = resid
    n = d.groupby("race_id")["horse_number"].transform("size"); f = d["horse_number"] / n
    d["frame_b"] = np.where(n < 6, 1, np.where(f <= 1 / 3, 0, np.where(f > 2 / 3, 2, 1)))
    d["cond"] = d["track_condition"].astype(str); d["surf"] = d["track_type"].astype(str)
    o = pd.DataFrame(index=d.index)
    o["x_cond_off"], o["x_cond_n"] = excl_mean(d, "cond"); o["x_frame_off"], o["x_frame_n"] = excl_mean(d, "frame_b"); o["x_surf_off"], _ = excl_mean(d, "surf")
    o.insert(0, "horse_number", d["horse_number"].values); o.insert(0, "race_id", d["race_id"].values)
    return o


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        full = compute(d0); m = (d0["date"] < "2025-06-01").values
        o = compute(d0[m].reset_index(drop=True)); f = full[m].reset_index(drop=True)
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d0); assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_X.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict()); print(out[COLS].describe().T)


if __name__ == "__main__":
    main()
