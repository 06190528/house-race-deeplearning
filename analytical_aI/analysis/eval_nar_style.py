"""NAR T-0土台で、自作脚質(位置取り)の改良3束(S1/S2/S3)を、基準Pに足して純貢献を4窓WFで判定する。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_style [--bundles S1,S2,S3] [--seeds 5] > logs/nohup_nar_style.out 2>&1 &
  事前登録: memos/WORKLOG.md「自作脚質の改良(NAR) 事前登録」。判定はeval_nar_screenと同じ(プール差>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正)。
  基準Pの予測は runs/nar_screen/base_w{i}.pkl を再利用。基準の特徴量は暦(doy_*)を除いた26個(キャッシュ済み基準と揃える)。
特徴量(馬ごとに日付順で、当該走より前の走だけを使う。当該レースの通過順位は使わない):
  c1 = corner_passing[0] / field_size(第1コーナー順位の割合。小さいほど前)
  S1: st_c1_n3, st_c1_n5, st_c1_exp(3走未満NaN), st_c1_w5(直近5走、重み0.5^k), st_front_rate5(直近5走のc1順位<=2の割合)
  S2(S1を含む): st_rivals_front(自馬以外のst_front_rate5合計), st_ahead(自馬以外でst_c1_n5が小さい頭数/頭数), st_inter(st_c1_n5*st_rivals_front)
  S3(S1を含む): st_c1_band(同距離帯の過去走のc1平均), st_c1_band_diff(=st_c1_band-st_c1_exp), st_band_n(同距離帯の過去走数)
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp

S1 = ["st_c1_n3", "st_c1_n5", "st_c1_exp", "st_c1_w5", "st_front_rate5"]
S2 = S1 + ["st_rivals_front", "st_ahead", "st_inter"]
S3 = S1 + ["st_c1_band", "st_c1_band_diff", "st_band_n"]
S3a = S1 + ["st_c1_band", "st_c1_band_diff"]   # 診断(後付け): 距離帯の経験数を除く
S3n = ["st_band_n"]                            # 診断(後付け): 経験数だけ(脚質を含まない)
# 束K(事前登録 WORKLOG「自作脚質 改良v2」): 全過去走の、近さ×直近×縮約の重みつき平均
K_HALF_DAYS, K_DIST_SCALE, K_TT_OTHER, K_VENUE_OTHER, K_SHRINK, K_PRIOR = 180.0, 400.0, 0.5, 0.7, 1.0, 0.5
S1K = S1 + ["st_k_est", "st_k_w"]
S1K_PL = S1 + ["pl_k_est", "pl_k_w"]   # 対照: S1Kの2列を、同じ日の馬の間で並べ替えたもの(情報なし)
BUNDLES = {"S1": S1, "S2": S2, "S3": S3, "S3a": S3a, "S3n": S3n, "S1K": S1K, "S1K_PL": S1K_PL}

def add_style(df):
    cp = df["corner_passing"]
    first = cp.map(lambda x: float(x[0]) if isinstance(x, list) and len(x) > 0 else np.nan)
    fs = pd.to_numeric(df["field_size"], errors="coerce")
    c1 = first / fs
    fr = (first <= 2).astype(float).where(first.notna())
    hid = df["horse_id"]
    g = c1.groupby(hid); gf = fr.groupby(hid)
    sh = np.stack([g.shift(k).values for k in range(1, 6)], axis=1)       # 過去1..5走前
    shf = np.stack([gf.shift(k).values for k in range(1, 6)], axis=1)
    with np.errstate(all="ignore"):
        df["st_c1_n3"] = np.nanmean(sh[:, :3], axis=1)
        df["st_c1_n5"] = np.nanmean(sh, axis=1)
        w = 0.5 ** np.arange(5); m = ~np.isnan(sh)
        df["st_c1_w5"] = np.where(m.any(1), np.nansum(np.where(m, sh, 0) * w, 1) / (m * w).sum(1), np.nan)
        df["st_front_rate5"] = np.nanmean(shf, axis=1)
    v = c1.notna().astype(float); c0 = c1.fillna(0.0)
    cs = c0.groupby(hid).cumsum() - c0; cn = v.groupby(hid).cumsum() - v
    df["st_c1_exp"] = (cs / cn).where(cn >= 3)
    # S2: 同一レースの他馬の「過去走から作った値」だけ(当該レースの結果は使わない)
    rid = df["race_id"]; f5 = df["st_front_rate5"]
    df["st_rivals_front"] = f5.fillna(0).groupby(rid).transform("sum") - f5.fillna(0)
    rk = df["st_c1_n5"].groupby(rid).rank(method="min", na_option="keep") - 1
    df["st_ahead"] = rk / fs
    df["st_inter"] = df["st_c1_n5"] * df["st_rivals_front"]
    # S3: 距離帯別
    band = pd.cut(pd.to_numeric(df["distance"], errors="coerce"), [0, 1200, 1500, 1800, 2100, 99999], labels=False)
    key = [hid, band]
    gb = c0.groupby(key); csb = gb.cumsum() - c0; cnb = v.groupby(key).cumsum() - v
    df["st_c1_band"] = (csb / cnb).where(cnb >= 1)
    df["st_c1_band_diff"] = df["st_c1_band"] - df["st_c1_exp"]
    df["st_band_n"] = cnb.where(band.notna())
    return add_k(df, c1)

def add_k(df, c1):
    """st_k_est = (sum w*c1 + k*prior)/(sum w + k), w = 0.5^(日数/180) * exp(-|距離差|/400) * (同トラック種別1/他0.5) * (同場1/他0.7)。当該走より前の走だけ。st_k_w = sum w。"""
    days = ((df["date"] - pd.Timestamp("2000-01-01")).dt.days).values.astype(float)
    dist = pd.to_numeric(df["distance"], errors="coerce").values.astype(float)
    tt = df["track_type"].astype(str).values; vc = df["race_id"].astype(str).str[4:6].values
    cv = c1.values; est = np.full(len(df), np.nan); sw = np.full(len(df), np.nan)
    for idx in df.groupby("horse_id", sort=False).indices.values():
        if len(idx) < 2:
            continue
        idx = np.sort(idx)   # df は(date,race_id)順
        for r in range(1, len(idx)):
            j, t = idx[:r], idx[r]
            ok = ~np.isnan(cv[j])
            if not ok.any():
                continue
            j = j[ok]
            w = 0.5 ** ((days[t] - days[j]) / K_HALF_DAYS) * np.exp(-np.nan_to_num(np.abs(dist[t] - dist[j]), nan=1e4) / K_DIST_SCALE)
            w = w * np.where(tt[j] == tt[t], 1.0, K_TT_OTHER) * np.where(vc[j] == vc[t], 1.0, K_VENUE_OTHER)
            est[t] = (w @ cv[j] + K_SHRINK * K_PRIOR) / (w.sum() + K_SHRINK); sw[t] = w.sum()
    df["st_k_est"], df["st_k_w"] = est, sw
    rng = np.random.default_rng(11)
    for src, dst in (("st_k_est", "pl_k_est"), ("st_k_w", "pl_k_w")):
        df[dst] = df.groupby("date")[src].transform(lambda x: rng.permutation(x.values))
    return df

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--bundles", default="S1,S2,S3"); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10); ap.add_argument("--seed0", type=int, default=100); ap.add_argument("--extra", default="")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    df = add_style(df)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP and not f.startswith("doy_")]
    print(f"基準の特徴量数 {len(base)}(暦除く)", flush=True)
    print("欠損率(NAR行): " + ", ".join(f"{c}={d[c].isna().mean():.3f}" for c in S2 + S3[5:]), flush=True)
    seeds = [a.seed0 + i for i in range(a.seeds)]; sfx = ("" if a.seed0 == 100 else f"_s{a.seed0}") + ("" if a.seeds == 5 else f"_n{a.seeds}"); rng = np.random.default_rng(7)
    out = os.path.join(root, "runs/nar_screen")
    b = []
    for i, (s0, e0) in enumerate(WINS):
        te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        fb = os.path.join(out, f"base_w{i}.pkl" if sfx == "" else f"style_base{sfx}_w{i}.pkl")
        if not os.path.exists(fb):
            tr = d[d["date"] < pd.Timestamp(s0)]; P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre").to_pickle(fb); print(f"  基準 窓{i} done", flush=True)
        bb = pd.read_pickle(fb); sb, st_ = set(bb["race_id"]), set(te["race_id"]); print(f"窓{i}: 基準{len(sb)} テスト{len(st_)} 基準外{len(sb-st_)} 欠け{len(st_-sb)}", flush=True)
        b.append(bb)
    for name in a.bundles.split(","):
        cols = BUNDLES[name]; c = []
        for i, (s0, e0) in enumerate(WINS):
            f = os.path.join(out, f"style_{name}{sfx}_w{i}.pkl")
            if os.path.exists(f): c.append(pd.read_pickle(f)); continue
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            r = P.fit_predict(tr, te, base + cols, seeds, a.workers, "odds_pre"); r.to_pickle(f); c.append(r)
            print(f"  [{name}] 窓{i} done", flush=True)
        diffs, per = [], []
        for rb, rc in zip(b, c):
            x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
        print(f"{name}: 追加{cols}\n  プール差 {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        json.dump({"bundle": name, "cols": cols, "mean": m, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, f"result_style_{name}{sfx}.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
