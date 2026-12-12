"""連続出走・レーティングの傾き(束T)の列を作り、data/cache/extra_trend.pkl に保存する。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_trend [--selftest]
前提: data/cache/extra_rating.pkl が最新。定義は memos/prereg_rating.md の追記6。キーは (race_id, horse_number)。
  n60 / n180: 過去60/180日の出走数(当日を含まない)。rt_d2 / rt_d3: 出走前rt - 2走前/3走前のrt。rt_vol: 直近4走の出走前rtの差分の標準偏差。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["n60", "n180", "rt_d2", "rt_d3", "rt_vol"]


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][["race_id", "horse_id", "horse_number", "date"]].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_rating.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    d = d.merge(ex[["race_id", "horse_number", "rt"]], on=["race_id", "horse_number"], how="left")
    return d.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True)


def compute(d):
    hid = pd.factorize(d["horse_id"].astype(str))[0]; days = d["date"].values.astype("datetime64[D]").astype(np.int64); rt = d["rt"].values
    n = len(d); o = {c: np.full(n, np.nan) for c in COLS}
    starts = np.r_[0, np.flatnonzero(np.diff(hid)) + 1, n]
    for a, b in zip(starts[:-1], starts[1:]):
        dd = days[a:b]; r = rt[a:b]; m = b - a
        for k in range(m):
            past = dd[:k]
            o["n60"][a + k] = ((dd[k] - past) <= 60).sum() if k else 0; o["n180"][a + k] = ((dd[k] - past) <= 180).sum() if k else 0
            if k >= 2: o["rt_d2"][a + k] = r[k] - r[k - 2]
            if k >= 3: o["rt_d3"][a + k] = r[k] - r[k - 3]
            if k >= 4: o["rt_vol"][a + k] = np.std(np.diff(r[k - 4:k + 1]))
    return pd.DataFrame(o)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d = load()
    if a.selftest:
        full = compute(d); m = (d["date"] < "2025-06-01").values; sub = d[m].reset_index(drop=True); o = compute(sub)
        # 切り詰めは馬ごとに並んでいるので、同じキーで突き合わせる
        f = pd.concat([d[["race_id", "horse_number"]], full], axis=1)[m].reset_index(drop=True)
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values, f[c].values, equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d); o = pd.concat([d[["race_id", "horse_number"]], out], axis=1)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(os.path.join(root, "data/cache/extra_trend.pkl")); print("保存", o.shape, o[COLS].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
