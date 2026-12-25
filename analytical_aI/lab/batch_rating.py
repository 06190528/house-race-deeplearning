"""毎日、前日までの全レースをまとめて解き直すレーティング(馬 + 騎手の同時推定。後から分かった相手の強さが過去の対戦にも効く)。
使い方: python batch_rating.py <名前> <y> <半減期日> <λ馬> <λ騎手> [最終日]   y = time / mkt / l3f / early
  y_行 = θ馬 + φ騎手 + レースの平均 + 誤差、重み 2^(-経過日/半減期)、L2つき最小二乗。前処理つき共役勾配を前日の解から続ける。
  使うのは対象日より前の日付の行だけ(同じ日のレースは使わない)。mkt は過去走の確定オッズ。
出力: br_<名前>.npz (rid_hn の並びは labkit と同じ: th, ph, ne=重みの合計)
"""
import sys, time, numpy as np, pandas as pd, labkit as K
nm, yk, hl, lh, lj = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5]); D = K.load(); C = r"..\work_dnf\data\cache" + "\\"
d = pd.read_pickle(C + "c5_slim.pkl")[["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried"]]; d["race_id"] = d.race_id.astype(str)
x = pd.read_pickle("ids.pkl.gz"); x = x[x.horse_number.notna()].copy(); x["horse_number"] = x.horse_number.astype(int); x = x.drop_duplicates(["race_id", "horse_number"])
d = d.merge(x[["race_id", "horse_number", "jockey_id", "last_3f", "c1"]], on=["race_id", "horse_number"], how="left"); 
if yk == "mkt": o = pd.read_pickle(C + "final_odds.pkl"); o["race_id"] = o.race_id.astype(str); d = d.merge(o.drop_duplicates(["race_id", "horse_number"]), on=["race_id", "horse_number"], how="left")
d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
import os
if os.environ.get("BR_CUT"): d = d[d.date < os.environ["BR_CUT"]].reset_index(drop=True); nm += "_cut"   # 切り詰め検査
race = pd.factorize(d.race_id)[0]; h, hu = pd.factorize(d.horse_id.astype(str)); j = pd.factorize(d.jockey_id.astype(str))[0]; nh, nj = h.max() + 1, j.max() + 1
day = d.date.values.astype("datetime64[D]").astype(int); w0 = np.where(d.track_type.astype(str).str.startswith("芝"), .3, 1.); n = np.bincount(race)[race]
def rmin(a): return pd.Series(a).groupby(race).transform("min").values
if yk == "time":
    t = d.time.values.astype(float); dk = np.maximum(np.nan_to_num(d.distance.values.astype(float), nan=1600), 800) / 1000; wc = d.weight_carried.values.astype(float); wm = pd.Series(wc).groupby(race).transform("mean").values
    y = -np.clip((t - rmin(t)) / dk - .0625 * np.nan_to_num(wc - wm), -1, 3)
elif yk == "mkt": y = -np.log(d.odds_final.values.astype(float)); y[~np.isfinite(y)] = np.nan
elif yk == "l3f": a = d.last_3f.values.astype(float); a[a <= 20] = np.nan; y = -np.clip(a - rmin(a), 0, 5)
else: y = -(d.c1.values.astype(float) - 1) / np.maximum(n - 1, 1); y[(d.c1.values <= 0)] = np.nan
ok = np.isfinite(y); y, h, j, race, day, w0 = y[ok], h[ok], j[ok], race[ok], day[ok], w0[ok]; race = pd.factorize(race)[0]; cn = np.bincount(race).astype(float); y = y - (np.bincount(race, y) / cn)[race]
# 評価行
tg = pd.DataFrame({"race_id": D.rid, "horse_number": D.hn}).merge(d[["race_id", "horse_number", "horse_id", "jockey_id"]], on=["race_id", "horse_number"], how="left"); assert len(tg) == len(D.rid)
if os.environ.get("BR_CUT"): assert d.date.max() < pd.Timestamp(os.environ["BR_CUT"])
gh = pd.Index(hu).get_indexer(tg.horse_id.astype(str)); ju = pd.factorize(d.jockey_id.astype(str))[1]; gj = pd.Index(ju).get_indexer(tg.jockey_id.astype(str)); print("評価行の馬の欠け", (gh < 0).sum(), "騎手の欠け", (tg.jockey_id.isna()).sum(), "行", len(y), "馬", nh, "騎手", nj, flush=True)
gday = D.date.astype("datetime64[D]").astype(int); days = np.unique(gday); th = np.zeros(nh); ph = np.zeros(nj); O = np.full((len(gday), 3), np.nan, "float32"); t0 = time.time(); cut = int(hl * 3.5)
for q, T in enumerate(days):
    a, b = np.searchsorted(day, T - cut), np.searchsorted(day, T)
    if a == b: continue   # 学べる過去が無い日
    H, J, r = h[a:b], j[a:b], race[a:b] - race[a]; w = w0[a:b] * .5 ** ((T - day[a:b]) / hl); c = np.bincount(r).astype(float); Y = y[a:b]; nr = len(c)
    def A(u, v):
        s = u[H] + v[J]; s -= (np.bincount(r, s, nr) / c)[r]; s *= w; return np.bincount(H, s, nh) + lh * u, np.bincount(J, s, nj) + lj * v
    dh, dj = np.bincount(H, w, nh), np.bincount(J, w, nj); Mh, Mj = dh * .9 + lh, dj + lj; bh, bj = np.bincount(H, w * Y, nh), np.bincount(J, w * Y, nj)
    Au, Av = A(th, ph); ru, rv = bh - Au, bj - Av; zu, zv = ru / Mh, rv / Mj; pu, pv = zu, zv; rz = ru @ zu + rv @ zv; b2 = bh @ (bh / Mh) + bj @ (bj / Mj); it = 0
    while rz > 1e-5 * b2 and it < (60 if q == 0 else 12):
        Au, Av = A(pu, pv); al = rz / (pu @ Au + pv @ Av); th = th + al * pu; ph = ph + al * pv; ru, rv = ru - al * Au, rv - al * Av; zu, zv = ru / Mh, rv / Mj; rn = ru @ zu + rv @ zv; pu, pv = zu + rn / rz * pu, zv + rn / rz * pv; rz = rn; it += 1
    a, b = np.searchsorted(gday, T), np.searchsorted(gday, T, "right"); s = slice(a, b); O[s, 0] = th[gh[s]]; O[s, 1] = ph[gj[s]]; O[s, 2] = dh[gh[s]]
    if q % 200 == 0: print(q, len(days), "反復", it, "残差比", f"{rz / b2:.1e}", f"{time.time() - t0:.0f}s", flush=True)
np.savez(f"br_{nm}.npz", O=O); print("済", f"{time.time() - t0:.0f}s")
# 粗い点検: 確定オッズ・5分前オッズの残差とのスコア検定(2023-11 より前)
k = D.date < np.datetime64("2023-11-01"); R = D.race[k]
for lab, v in (("θ", O[k, 0]), ("φ", O[k, 1]), ("θ+φ", O[k, 0] + O[k, 1])):
    v = np.nan_to_num(v.astype(float))
    for m, lp in (("確定", D.lpf[k]), ("5分前", D.lpk[k])): p = np.exp(lp); m_ = np.bincount(R, p * v); e = v - m_[R]; print(lab, m, "z", round(float((e * (D.y[k] - p)).sum() / np.sqrt((e * e * p).sum())), 1))
