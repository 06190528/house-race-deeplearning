"""束RJ(減量騎手)の列を作り data/cache/extra_RJ.pkl に保存。定義は memos/prereg_rj.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_rj [--selftest]   (--selftest: 2025-06-01以前に切り詰めて作り直し、不一致行数を表示。保存しない)
入力: data/keibagojp_rider.csv.gz(functions/scrape/parse_keibagojp_rider.py)、data/cache/preprocessed.pkl。NARの行だけ。前走は日付が厳密に前。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["rj_kg", "rj_kg_rel", "rj_chg"]


def make(d, k):
    d = d.merge(k, on=["race_id", "horse_number"], how="left", validate="1:1").rename(columns={"kg": "rj_kg"})
    d["rj_kg_rel"] = d["rj_kg"] - d.groupby("race_id")["rj_kg"].transform("mean")
    # 馬×日で1行にし、1つ前の日の値を前走とする(同日に2走しても当日の値は使わない)
    day = d.sort_values(["horse_id", "date", "race_id"], kind="stable").drop_duplicates(["horse_id", "date"], keep="last")[["horse_id", "date", "rj_kg"]]
    day["prev"] = day.groupby("horse_id")["rj_kg"].shift(1); d = d.merge(day[["horse_id", "date", "prev"]], on=["horse_id", "date"], how="left", validate="m:1")
    d["rj_chg"] = d["rj_kg"] - d["prev"]; return d[["race_id", "horse_number"] + COLS]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][["race_id", "horse_id", "horse_number", "date"]].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); d = d[d["race_id"].str[4:6].astype(int) > 10].reset_index(drop=True)
    k = pd.read_csv(os.path.join(root, "data/keibagojp_rider.csv.gz"), dtype={"race_id": str}, usecols=["race_id", "horse_number", "kg"]); o = make(d, k)
    if a.selftest:
        m = d["date"] < "2025-06-01"; x = make(d[m].reset_index(drop=True), k).set_index(["race_id", "horse_number"]); y = o.set_index(["race_id", "horse_number"]).loc[x.index]
        print("切り詰めの不一致", {c: int((~np.isclose(x[c], y[c], equal_nan=True)).sum()) for c in COLS}, "行", len(x)); return
    o.to_pickle(os.path.join(root, "data/cache/extra_RJ.pkl")); print(o.shape, o[COLS].notna().mean().round(3).to_dict()); print(o[COLS].describe().T.to_string())


if __name__ == "__main__":
    main()
