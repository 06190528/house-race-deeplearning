"""束RA(年齢による変化を入れたレーティング。束Rと同じ7列)を作り data/cache/extra_RA.pkl に保存。定義は memos/prereg_rating_variants.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_ra [--selftest]
  --selftest: (1)γ=0で前処理済みの束Rと一致するか (2)2025-06-01以前に切り詰めて作り直しても一致するか、の不一致行数を表示(保存しない)。
計算は data/rating_features.run と同じ+出走前の年齢ドリフト。rating_features.py を変えると前処理キャッシュが無効になるので分けている。1日分を処理してから更新、オッズ不使用。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
from analytical_aI.data.rating_features import CAP, KG, R_COLS, prep
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
K0, N0, GAM = 0.8, 10.0, 0.12
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "age"]


def run(df, K0=K0, N0=N0, gam=GAM, kmin=0.0):
    hid, pool, dist, _, starts, days = prep(df); nh = hid.max() + 1
    t, w, rk, age = [pd.to_numeric(df[c], errors="coerce").values.astype(float) for c in ("time", "weight_carried", "rank", "age")]
    drift = gam * np.clip(4.5 - np.nan_to_num(age, nan=4.5), -3, 1.5)
    R = np.zeros((4, nh)); N = np.zeros((4, nh)); last_day = np.full(nh, -10**9, dtype=np.int64); last_delta = np.zeros(nh); hist = [[] for _ in range(nh)]
    nrace = len(starts) - 1; race_days = days[starts[:-1]]; out = {k: np.full(len(df), np.nan) for k in R_COLS}; i = 0
    while i < nrace:
        j = i
        while j < nrace and race_days[j] == race_days[i]: j += 1
        pend = []
        for q in range(i, j):
            a, b = starts[q], starts[q + 1]; h = hid[a:b]; p = pool[a]; s = slice(a, b)
            gap = np.where(last_day[h] < -10**8, 0.0, days[a] - last_day[h].astype(float)); dr = drift[s] * np.minimum(gap, 365) / 365
            r = R[p, h] + dr; e = r - r.mean()
            out["rt"][s] = r; out["rt_rel"][s] = e; out["rt_n"][s] = np.log1p(N[p, h]); out["rt_chg"][s] = last_delta[h]
            for k, hh in enumerate(h):
                pa, pb, pc = [], [], []
                for qq in hist[hh][-5:]:
                    c, d_ = starts[qq], starts[qq + 1]
                    if d_ - c < 2: continue
                    oh = hid[c:d_]; orank = rk[c:d_]; me = np.flatnonzero(oh == hh)
                    if len(me) != 1: continue
                    ro = R[pool[c], oh]; mask = np.ones(len(oh), bool); mask[me[0]] = False
                    ahead = mask & (orank < orank[me[0]]); behind = mask & (orank > orank[me[0]]); pc.append(ro[mask].mean())
                    if ahead.any(): pa.append(ro[ahead].mean())
                    if behind.any(): pb.append(ro[behind].mean())
                if pc:
                    out["opp_all5"][a + k] = np.mean(pc)
                    if pa: out["opp_ahead5"][a + k] = np.mean(pa)
                    if pb: out["opp_behind5"][a + k] = np.mean(pb)
            dt = t[s] - t[s].min(); dk = max(dist[a] if np.isfinite(dist[a]) else 1600.0, 800.0) / 1000.0
            wm = np.nanmean(w[s]) if np.isfinite(w[s]).any() else 0.0; adj = dt / dk - KG * np.where(np.isfinite(w[s]), w[s] - wm, 0.0)
            y = -np.clip(np.nan_to_num(adj, nan=CAP), 0, CAP); pend.append((p, h, dr, y - y.mean() - e, np.maximum(kmin, K0 / (1.0 + N[p, h] / N0)), q))
        for p, h, dr, resid, K, q in pend:
            R[p, h] += dr + K * resid; N[p, h] += 1; last_delta[h] = K * resid; last_day[h] = days[starts[q]]
            for hh in h: hist[hh].append(q)
        i = j
    o = pd.DataFrame(out); o.insert(0, "horse_number", df["horse_number"].astype(int).values); o.insert(0, "race_id", df["race_id"].values); return o


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED + (R_COLS if a.selftest else [])].copy(); d["race_id"] = d["race_id"].astype(str)
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    bad = lambda x, y: {c: int((~np.isclose(x[c].values.astype(float), y[c].values.astype(float), equal_nan=True)).sum()) for c in R_COLS}
    if a.selftest:
        print("γ=0と束Rの不一致", bad(run(d, 0.8, 15.0, 0.0), d), flush=True); m = d["date"] < "2025-06-01"; full = run(d)[m.values]; print("切り詰めの不一致", bad(run(d[m].reset_index(drop=True)), full), "行", int(m.sum())); return
    o = run(d); assert not o.duplicated(["race_id", "horse_number"]).any(); o.to_pickle(os.path.join(root, "data/cache/extra_RA.pkl")); print(o.shape, o[R_COLS].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
