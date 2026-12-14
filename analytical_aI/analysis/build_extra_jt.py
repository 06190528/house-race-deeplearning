"""束J2(騎手・調教師・馬主の超過成績)と束T2(転厩履歴)の列を作り data/cache/extra_J.pkl / extra_T2.pkl に保存。
定義は memos/prereg_j.md / prereg_t2.md(固定)。使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_jt [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。過去は日付厳密前(同日は使わない)。オッズ不使用。超過成績は rating_features.run の resid。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import K0, N0, run
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
JCOLS = ["j2_jockey", "j2_trainer", "j2_owner", "j2_jt", "j2_jt_n", "j2_jockey90"]
TCOLS = ["t2_chg", "t2_n_cur", "t2_days_cur", "t2_gain", "t2_first"]
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "jockey_id", "trainer_id", "owner_id"]
SHR = 20.0


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    for c in ["race_id", "horse_id", "jockey_id", "trainer_id", "owner_id"]: d[c] = d[c].astype(str)
    d["horse_number"] = d["horse_number"].astype(int)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def ent_mean(d, key, window=None):
    """key(エンティティ)ごとに、当日より前の resid の Σ/(n+SHR) と n。windowは日数(直近のみ)。"""
    g = d.groupby([key, "date"], sort=True)["resid"].agg(["sum", "count"]).reset_index()
    out = np.empty(len(d)); outn = np.empty(len(d))
    # 日単位の累積を、エンティティごとに行い、当日を除く
    g["cs"] = g.groupby(key)["sum"].cumsum() - g["sum"]; g["cn"] = g.groupby(key)["count"].cumsum() - g["count"]
    if window:
        dd = g["date"].values.astype("datetime64[D]").astype(np.int64)
        cs = np.zeros(len(g)); cn = np.zeros(len(g))
        for _, ix in g.groupby(key).indices.items():
            t = dd[ix]; s = np.r_[0, np.cumsum(g["sum"].values[ix])]; c = np.r_[0, np.cumsum(g["count"].values[ix])]
            hi = np.arange(len(ix)); lo = np.searchsorted(t, t - window, side="left")
            cs[ix] = s[hi] - s[lo]; cn[ix] = c[hi] - c[lo]
        g["cs"], g["cn"] = cs, cn
    m = d[[key, "date"]].merge(g[[key, "date", "cs", "cn"]], on=[key, "date"], how="left")
    return m["cs"].values / (m["cn"].values + SHR), m["cn"].values


def compute(d):
    d = d.copy(); resid = np.full(len(d), np.nan)
    run(d, K0, N0, want_feat=False, resid_out=resid); d["resid"] = resid
    d["jt"] = d["jockey_id"] + "|" + d["trainer_id"]
    j = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values})
    j["j2_jockey"], _ = ent_mean(d, "jockey_id"); j["j2_trainer"], _ = ent_mean(d, "trainer_id"); j["j2_owner"], _ = ent_mean(d, "owner_id")
    j["j2_jt"], jtn = ent_mean(d, "jt"); j["j2_jt_n"] = np.log1p(jtn); j["j2_jockey90"], _ = ent_mean(d, "jockey_id", window=90)
    # 転厩: 馬ごとの時系列(同日複数走は無視できるほど稀。日付の厳密前は searchsorted で確保)
    d["_o"] = np.arange(len(d)); tr_off = j["j2_trainer"].values; h = d.sort_values(["horse_id", "date", "race_id"], kind="stable")
    hid = h["horse_id"].values; dates = h["date"].values.astype("datetime64[D]").astype(np.int64); tid = h["trainer_id"].values; o = h["_o"].values
    chg = np.full(len(d), np.nan); ncur = np.full(len(d), np.nan); dcur = np.full(len(d), np.nan); gain = np.full(len(d), np.nan); first = np.full(len(d), np.nan)
    starts = np.r_[0, np.flatnonzero(hid[1:] != hid[:-1]) + 1, len(h)]
    for a, b in zip(starts[:-1], starts[1:]):
        dt = dates[a:b]; tt = tid[a:b]; oo = o[a:b]; pk = np.searchsorted(dt, dt, side="left")
        for k in range(b - a):
            p = pk[k]
            if p == 0: continue
            i = oo[k]; prev = tt[p - 1]; cur = tt[k]; chg[i] = float(prev != cur)
            same = np.flatnonzero(tt[:p] == cur); ncur[i] = np.log1p(len(same)); dcur[i] = (dt[k] - dt[same[0]]) if len(same) else 0.0; first[i] = float(len(same) == 0)
            gain[i] = 0.0 if prev == cur else tr_off[i] - tr_off[oo[p - 1]]
    t = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values, "t2_chg": chg, "t2_n_cur": ncur, "t2_days_cur": dcur, "t2_gain": gain, "t2_first": first})
    return j, t


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        jf, tf = compute(d0); m = (d0["date"] < "2025-06-01").values
        jo, to = compute(d0[m].reset_index(drop=True)); ok = lambda x, y, cs: {c: int((~np.isclose(x[c].values.astype(float), y[m][c].values.astype(float), equal_nan=True)).sum()) for c in cs}
        print("切り詰め J:", ok(jo, jf, JCOLS)); print("切り詰め T2:", ok(to, tf, TCOLS)); return
    j, t = compute(d0)
    for n, x, c in (("J", j, JCOLS), ("T2", t, TCOLS)):
        assert not x.duplicated(["race_id", "horse_number"]).any(); x.to_pickle(os.path.join(root, f"data/cache/extra_{n}.pkl")); print(n, x.shape, x[c].notna().mean().round(3).to_dict()); print(x[c].describe().T.iloc[:, [1, 2, 3, 7]])


if __name__ == "__main__":
    main()
