"""対戦相手を調整した馬のレーティング(束R)と、距離・休み明けの「変わり身」(束V)の列を作り、data/cache/extra_rating.pkl に保存する。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_rating [--tune]   (--tune: 2022-05〜2024-05でK0,N0を選ぶだけ。決めた値は事前登録に書く)
事前登録: memos/prereg_rating.md(定義・パラメータは固定、結果を見て変えない)。キーは (race_id, horse_number)。
定義(すべて「そのレース日より前」の結果だけ。1日分を処理してから更新=同日・同一レースの他馬の結果は入らない。オッズは使わない):
  レーティング r[プール, 馬] (プール=リーグ(JRA/NAR)×面(芝/ダ))。レース内の成績 y = -clip(勝ち馬とのタイム差/(距離km) - 0.0625*(斤量-レース平均斤量), 0, 3.0)、レース内で平均を引く。
  期待 e = r - レース平均r。更新 r += K*(y_centered - e)、K = K0/(1+n/N0)(n=そのプールでの出走数)。新馬は0。
束R: rt(出走前レーティング) rt_rel(レース内相対) rt_n(log1p 出走数) rt_chg(前回の更新量) opp_ahead5(直近5走で先着された相手の「今日時点の」レーティング平均) opp_behind5(先着した相手) opp_all5(全相手)
束V: rt_dist_off(今回の距離帯での、レーティング予測との残差の縮約平均) rt_dist_n(その距離帯の出走数) tataki(休み明け(90日以上)から何戦目か、0=休み明け初戦、最大5) prev_gap_log(前走の前の間隔 log1p日)
"""
import argparse, os, sys, time
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
K0, N0 = 0.8, 15.0          # 2022-05〜2024-05の勝ち馬NLLで選択(--tune+拡張格子)。K0=0.8,N0=15 が最良(2.0396)。評価窓(2024-05以降)は使っていない
CAP, KG, LAYOFF, SHR = 3.0, 0.0625, 90, 3.0
BANDS = [1400, 1800, 2200]


def load():
    import pickle
    df = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    df = df[["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried"]].copy()
    df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int)
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    return df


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


def run(df, K0, N0, want_feat=True, tune_range=None):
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
            y = -np.clip(np.nan_to_num(adj, nan=CAP), 0, CAP); yc = y - y.mean()
            pend.append((p, h, ix, yc - e, K0 / (1.0 + N[p, h] / N0), band[a], q))
        for p, h, ix, resid, K, bd, q in pend:
            R[p, h] += K * resid; N[p, h] += 1; last_delta[h] = K * resid
            if 0 <= bd <= 3: RES[p, h, bd] += resid; CNT[p, h, bd] += 1
            d0 = days[starts[q]]; gap = d0 - last_day[h]; first = last_day[h] < -10**8
            tat[h] = np.where(first | (gap >= LAYOFF), 0.0, np.minimum(tat[h] + 1, 5.0)); last_gap[h] = np.where(first, np.nan, gap); last_day[h] = d0
            for hh in h: hist[hh].append(q)
        i = j
    return out, nll_rows


def tune_score(nll_rows):
    best = None
    for a in (0.5, 1, 2, 4, 8):
        s = np.mean([-(a * w - np.log(np.exp(a * r).sum())) for w, r in nll_rows])
        best = s if best is None or s < best else best
    return best


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--tune", action="store_true"); a = ap.parse_args()
    df = load()
    if a.tune:
        lo, hi = np.datetime64("2022-05-01", "D").astype(np.int64), np.datetime64("2024-05-01", "D").astype(np.int64)
        for k0 in (0.05, 0.1, 0.2, 0.4):
            for n0 in (2.0, 6.0):
                t0 = time.time(); _, rows = run(df[df["date"] < "2024-05-01"].reset_index(drop=True), k0, n0, want_feat=False, tune_range=(lo, hi))
                print(f"K0={k0} N0={n0}: 勝ち馬NLL(softmax(a*r)、aを最良) {tune_score(rows):.5f} (レース {len(rows)}) {time.time()-t0:.0f}s", flush=True)
        sys.exit(0)
    K0 = float(os.environ.get("RT_K0", K0)); N0 = float(os.environ.get("RT_N0", N0))
    out, _ = run(df, K0, N0)
    o = pd.DataFrame(out); o.insert(0, "horse_number", df["horse_number"].values); o.insert(0, "race_id", df["race_id"].values)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(os.path.join(root, "data/cache/extra_rating.pkl")); print("保存", o.shape, o.notna().mean().round(3).to_dict())
