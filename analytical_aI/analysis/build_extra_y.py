"""束Y(気象×馬の相性)の列を作り data/cache/extra_Y.pkl に保存。定義は memos/prereg_y.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_y [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。過去は日付厳密前。オッズ不使用。
"""
import argparse, json, os
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import K0, N0, run
from analytical_aI.analysis.build_extra_x import excl_mean
from analytical_aI.analysis.build_extra_z import load
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["y_temp_off", "y_temp_n", "y_rain_off", "y_rain_n", "y_hum_off", "y_hum_n"]


def weather_bins(d):
    w = json.load(open(os.path.join(root, "data/weather_hourly.json")))
    k = d[["race_id", "date"]].drop_duplicates("race_id"); k["v"] = k["race_id"].str[4:6]
    rows = []
    for rid, dt, v in zip(k["race_id"], k["date"], k["v"]):
        e = w.get(f"{v}_{pd.Timestamp(dt).strftime('%Y%m%d')}")
        if e is None or not all(x in e for x in "thp"): rows.append((rid, "u", "u", "u")); continue
        t = np.array(e["t"], dtype=float); h = np.array(e["h"], dtype=float); p = np.array(e["p"], dtype=float)
        tm = np.nanmean(t[9:18]); hm = np.nanmean(h[9:18]); pr = np.nansum(p[:17])
        rows.append((rid, "u" if np.isnan(tm) else ("cold" if tm < 8 else "hot" if tm > 22 else "mid"), "rain" if pr >= 1.0 else "dry", "u" if np.isnan(hm) else ("hi" if hm >= 75 else "lo")))
    return pd.DataFrame(rows, columns=["race_id", "tb", "rb", "hb"])


def compute(d):
    d = d.copy(); resid = np.full(len(d), np.nan)
    run(d, K0, N0, want_feat=False, resid_out=resid); d["resid"] = resid
    d = d.merge(weather_bins(d), on="race_id", how="left")
    o = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values})
    for key, name in (("tb", "temp"), ("rb", "rain"), ("hb", "hum")):
        off, n = excl_mean(d, key); unk = (d[key] == "u").values
        o[f"y_{name}_off"] = np.where(unk, np.nan, off); o[f"y_{name}_n"] = np.where(unk, np.nan, n)
    return o[["race_id", "horse_number"] + COLS]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        full = compute(d0); m = (d0["date"] < "2025-06-01").values
        o = compute(d0[m].reset_index(drop=True)); f = full[full["race_id"].isin(set(o["race_id"]))].reset_index(drop=True)
        print("切り詰め: 行数", len(o), len(f), "不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d0); assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_Y.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
