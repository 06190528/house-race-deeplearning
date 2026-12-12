"""騎手・調教師・馬主・父馬の「上乗せ効果」(束J)の列を作り、data/cache/extra_effect.pkl に保存する。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_effect [--selftest]
前提: data/cache/extra_rating.pkl(束Rのrt_rel)が最新であること。定義は memos/prereg_rating.md の追記5。キーは (race_id, horse_number)。
  u = レース内成績yc(束Rと同じ定義) - rt_rel。実体ごとに、前日までのuの合計/(出走数+K)。K=30。
"""
import argparse, os, pickle, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
CAP, KG, K = 3.0, 0.0625, 30.0
COLS = ["jk_eff", "tr_eff", "ow_eff", "sire_eff", "jk_eff_rel", "tr_eff_rel"]
ENT = {"jk_eff": "jockey_id", "tr_eff": "trainer_id", "ow_eff": "owner_id", "sire_eff": "sire_bloodline"}


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    keep = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "weight_carried", "jockey_id", "trainer_id", "owner_id", "sire_bloodline", "rt_rel"]
    d = d[keep].copy(); d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    for c in ENT.values(): d[c] = d[c].astype(str)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def compute(d):
    n = len(d)
    t = pd.to_numeric(d["time"], errors="coerce").values; w = pd.to_numeric(d["weight_carried"], errors="coerce").values
    dist = pd.to_numeric(d["distance"], errors="coerce").values
    rid = d["race_id"].values
    g = d.assign(_t=t, _w=w).groupby("race_id")
    dt = t - g["_t"].transform("min").values; wm = g["_w"].transform("mean").fillna(0.0).values
    dk = np.maximum(np.where(np.isfinite(dist), dist, 1600.0), 800.0) / 1000.0
    adj = dt / dk - KG * np.where(np.isfinite(w), w - wm, 0.0)
    y = -np.clip(np.nan_to_num(adj, nan=CAP), 0, CAP)
    yc = y - pd.Series(y).groupby(rid).transform("mean").values
    u = yc - d["rt_rel"].values
    days = d["date"].values.astype("datetime64[D]").astype(np.int64)
    starts = np.r_[0, np.flatnonzero(np.diff(days)) + 1, n]
    out = {c: np.full(n, np.nan) for c in COLS}
    ids = {c: pd.factorize(d[e])[0] for c, e in ENT.items()}
    S = {c: np.zeros(ids[c].max() + 1) for c in ENT}; C = {c: np.zeros(ids[c].max() + 1) for c in ENT}
    for a, b in zip(starts[:-1], starts[1:]):
        ix = np.arange(a, b)
        for c in ENT: out[c][ix] = S[c][ids[c][ix]] / (C[c][ids[c][ix]] + K)
        ok = np.isfinite(u[ix])
        for c in ENT:
            np.add.at(S[c], ids[c][ix][ok], u[ix][ok]); np.add.at(C[c], ids[c][ix][ok], 1)
    o = pd.DataFrame(out)
    o["jk_eff_rel"] = o["jk_eff"] - o.groupby(rid)["jk_eff"].transform("mean").values
    o["tr_eff_rel"] = o["tr_eff"] - o.groupby(rid)["tr_eff"].transform("mean").values
    return o


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d = load()
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_rating.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    d = d.drop(columns=["rt_rel"]).merge(ex[["race_id", "horse_number", "rt_rel"]], on=["race_id", "horse_number"], how="left")
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    print("rt_rel欠損率", d["rt_rel"].isna().mean().round(4))
    if a.selftest:
        full = compute(d); m = (d["date"] < "2025-06-01").values; o = compute(d[m].reset_index(drop=True))
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values, full[c].values[m], equal_nan=True)).sum()) for c in COLS})
        d0 = pd.Timestamp("2025-06-15"); sub = d[d["date"] <= d0].reset_index(drop=True); s2 = sub.copy(); mm = (s2["date"] == d0).values
        rng = np.random.default_rng(1)
        for r, g in s2[mm].groupby("race_id"):
            ix = g.index.values; p = rng.permutation(len(ix)); s2.loc[ix, "time"] = s2.loc[ix, "time"].values[p]
        o1, o2 = compute(sub), compute(s2)
        print("結果入れ替え(同日): 行", int(mm.sum()), "変わった行数", {c: int((~np.isclose(o1[c][mm], o2[c][mm], equal_nan=True)).sum()) for c in COLS})
        return
    out = compute(d); o = out.copy(); o.insert(0, "horse_number", d["horse_number"].values); o.insert(0, "race_id", d["race_id"].values)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(os.path.join(root, "data/cache/extra_effect.pkl")); print("保存", o.shape, o[COLS].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
