"""馬のレーティング(束R)の計算本体。前処理(preprocessor)と、解析用の列作成(analysis/build_extra_rating.py)の両方から使う。
定義・パラメータは memos/prereg_rating.md で固定(結果を見て変えない)。入力は (date, race_id) 順に並んだDataFrame。
"""
import numpy as np, pandas as pd
R_COLS = ["rt", "rt_rel", "rt_n", "rt_chg", "opp_ahead5", "opp_behind5", "opp_all5"]
K0, N0 = 0.8, 15.0          # 2022-05〜2024-05の勝ち馬NLLで選択(--tune+拡張格子)。K0=0.8,N0=15 が最良(2.0396)。評価窓(2024-05以降)は使っていない
CAP, KG, LAYOFF, SHR = 3.0, 0.0625, 90, 3.0
BANDS = [1400, 1800, 2200]


def prep(df):
    hid = pd.factorize(df["horse_id"].astype(str))[0]
    league = (df["race_id"].str[4:6].astype(int) > 10).astype(int).values
    surf = (df["track_type"].astype(str) != "芝").astype(int).values
    pool = league * 2 + surf
    dist = pd.to_numeric(df["distance"], errors="coerce").values
    band = np.digitize(dist, BANDS)
    rid = pd.factorize(df["race_id"])[0]
    starts = np.r_[0, np.flatnonzero(np.diff(rid)) + 1, len(df)]       # レースの区切り(ソート済み)
    days = df["date"].values.astype("datetime64[D]").astype(np.int64)
    return hid, pool, dist, band, starts, days


def run(df, K0, N0, want_feat=True, tune_range=None, resid_out=None, scale=None):
    hid, pool, dist, band, starts, days = prep(df)
    nh = hid.max() + 1
    t = pd.to_numeric(df["time"], errors="coerce").values; w = pd.to_numeric(df["weight_carried"], errors="coerce").values
    rk = pd.to_numeric(df["rank"], errors="coerce").values
    R = np.zeros((4, nh)); N = np.zeros((4, nh)); RES = np.zeros((4, nh, 4)); CNT = np.zeros((4, nh, 4))
    last_day = np.full(nh, -10**9, dtype=np.int64); last_gap = np.full(nh, np.nan); tat = np.zeros(nh); last_delta = np.zeros(nh)
    hist = [[] for _ in range(nh)]                  # 馬ごとの過去レース番号(新しい順に使う)
    nrace = len(starts) - 1; race_days = days[starts[:-1]]
    out = {k: np.full(len(df), np.nan) for k in ("rt", "rt_rel", "rt_n", "rt_chg", "opp_ahead5", "opp_behind5", "opp_all5", "rt_dist_off", "rt_dist_n", "tataki", "prev_gap_log")} if want_feat else None
    nll_rows = []                                   # チューニング用: (race, 勝ち馬のr, フィールドのr)
    i = 0
    while i < nrace:
        j = i
        while j < nrace and race_days[j] == race_days[i]: j += 1     # 同じ日のレース i..j-1
        pend = []
        for q in range(i, j):
            a, b = starts[q], starts[q + 1]; ix = np.arange(a, b)
            h = hid[ix]; p = pool[a]; r = R[p, h]; rm = r.mean(); e = r - rm
            if want_feat:
                out["rt"][ix] = r; out["rt_rel"][ix] = e; out["rt_n"][ix] = np.log1p(N[p, h]); out["rt_chg"][ix] = last_delta[h]
                bd = band[a]
                if 0 <= bd <= 3:
                    out["rt_dist_n"][ix] = CNT[p, h, bd]; out["rt_dist_off"][ix] = RES[p, h, bd] / (CNT[p, h, bd] + SHR)
                gap = days[a] - last_day[h]; first = last_day[h] < -10**8
                tt = np.where(first | (gap >= LAYOFF), 0.0, np.minimum(tat[h] + 1, 5.0)); out["tataki"][ix] = tt
                out["prev_gap_log"][ix] = np.log1p(last_gap[h])
                for k, hh in enumerate(h):                                  # 相手の「今日時点の」レーティング(直近5走)
                    pa, pb, pc = [], [], []
                    for qq in hist[hh][-5:]:
                        c, d_ = starts[qq], starts[qq + 1]
                        if d_ - c < 2: continue
                        oh = hid[c:d_]; orank = rk[c:d_]; me = np.flatnonzero(oh == hh)
                        if len(me) != 1: continue
                        ro = R[pool[c], oh]; mask = np.ones(len(oh), bool); mask[me[0]] = False
                        myr = orank[me[0]]; ahead = mask & (orank < myr); behind = mask & (orank > myr)
                        pc.append(ro[mask].mean())
                        if ahead.any(): pa.append(ro[ahead].mean())
                        if behind.any(): pb.append(ro[behind].mean())
                    if pc:
                        out["opp_all5"][ix[k]] = np.mean(pc)
                        if pa: out["opp_ahead5"][ix[k]] = np.mean(pa)
                        if pb: out["opp_behind5"][ix[k]] = np.mean(pb)
            if tune_range is not None and tune_range[0] <= race_days[q] < tune_range[1] and len(ix) >= 4 and (rk[ix] == 1).sum() == 1:
                nll_rows.append((r[rk[ix] == 1][0], r))
            # 更新量(日が終わってから適用)
            dt = t[ix] - t[ix].min(); dk = (dist[a] if np.isfinite(dist[a]) else 1600.0); dk = max(dk, 800.0) / 1000.0
            wm = np.nanmean(w[ix]) if np.isfinite(w[ix]).any() else 0.0
            adj = dt / dk - KG * np.where(np.isfinite(w[ix]), w[ix] - wm, 0.0)
            if scale is not None: adj = adj / scale[a]              # 束R2用: レースごとの着差の広がり補正(既定はNone=従来どおり)
            y = -np.clip(np.nan_to_num(adj, nan=CAP), 0, CAP); yc = y - y.mean()
            if resid_out is not None: resid_out[ix] = yc - e          # 束X用: 行ごとの超過成績(出力列には影響しない)
            pend.append((p, h, ix, yc - e, K0 / (1.0 + N[p, h] / N0), band[a], q))
        for p, h, ix, resid, K, bd, q in pend:
            R[p, h] += K * resid; N[p, h] += 1; last_delta[h] = K * resid
            if 0 <= bd <= 3: RES[p, h, bd] += resid; CNT[p, h, bd] += 1
            d0 = days[starts[q]]; gap = d0 - last_day[h]; first = last_day[h] < -10**8
            tat[h] = np.where(first | (gap >= LAYOFF), 0.0, np.minimum(tat[h] + 1, 5.0)); last_gap[h] = np.where(first, np.nan, gap); last_day[h] = d0
            for hh in h: hist[hh].append(q)
        i = j
    return out, nll_rows




def add_rating_features(df):
    """dfにR_COLSの7列を足して返す(dfの並び・indexは変えない)。リーク防止: 1日分を処理してから更新、オッズ不使用。"""
    need = ["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried"]
    w = df[need].copy(); w["race_id"] = w["race_id"].astype(str); w["_pos"] = np.arange(len(df))
    w = w.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    out, _ = run(w, K0, N0)
    pos = w["_pos"].values
    for c in R_COLS:
        v = np.full(len(df), np.nan); v[pos] = out[c]; df[c] = v
    return df
