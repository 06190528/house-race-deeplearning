"""気象の再検証(2026-12-06): 追加列の作成(build)・評価(run)・交互作用の検定(interact)。
事前登録: memos/prereg_weather_20261206.md  (結果ログ: memos/logs/*_weather_recheck.md)

使い方(プロジェクトルートで):
  # 1) 追加列(data/cache/extra_<名前>.pkl、(race_id, horse_number)キー、全馬に展開)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather build wd_old      # 旧 weather_daily.json の旧6列(旧ローダ同様、降水None→0.0)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather build wd_v2same   # v2データ、旧と同じ6列の定義(降水 --=0、欠測=NaN)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather build wd_v2new    # v2データ、新6列(range・前3日降水を含む)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather build wh1         # 時間別H1の7列(発走時刻の時点で終わった時間のみ)
  # 2) 評価(eval_v2 run と同じ。基準 runs/resid_nofill。5seeds=100〜104)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather run wd_v2same --out runs/w_wd_v2same [--seed-base 100 --workers 2]
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2 compare --base runs/resid_nofill --cand runs/w_wd_v2same
  # 3) 交互作用(JRA・NAR別、条件10×属性14/13)
  .venv/bin/python3 -m analytical_aI.analysis.eval_weather interact [--out memos/logs/weather_interact.csv]

注意: eval_v2_extra.py の merged_loader を再利用するが、eval_v2*.py/preprocessor/feature_engineering は編集しない。
リーク: 気象は日付・場・発走時刻だけで決まる(結果に依存しない)。日別値は発走後の時間帯を含む。
時間別は、floor(発走分/60) 時までの値だけ(Open-Meteoの降水は「直前1時間合計」なので、その時までに終わった時間)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
CACHE = os.path.join(root, "data", "cache")
DATA = os.path.join(root, "data")

SETS = {
    "wd_old": ["weather_temp_mean", "weather_temp_max", "weather_temp_min", "weather_precip", "weather_wind_speed", "weather_humidity"],
    "wd_v2same": ["w2_temp_mean", "w2_temp_max", "w2_temp_min", "w2_precip", "w2_wind_speed", "w2_humidity"],
    "wd_v2new": ["wd_temp_mean", "wd_temp_range", "wd_precip", "wd_humidity", "wd_wind", "wd_precip_prev3d"],
    "wh1": ["ht_temp", "ht_humid", "ht_wind", "ht_p1h", "ht_p3h", "ht_p24h", "ht_dry_hours"],
}


def extra_path(n):
    return os.path.join(CACHE, f"extra_{n}.pkl")


def keys_df():
    """loaderと同じdf(preprocessed.pkl)から race_id, horse_number, date(文字列YYYYMMDD), venue を取る"""
    d = pd.read_pickle(os.path.join(CACHE, "preprocessed.pkl"))["df"][["race_id", "horse_number", "date"]].copy()
    d["horse_number"] = d["horse_number"].astype(int)
    d["ymd"] = pd.to_datetime(d["date"]).dt.strftime("%Y%m%d")
    d["venue"] = d["race_id"].str[4:6]
    return d


def _prev_day(ymd, k):
    return (pd.Timestamp(ymd) - pd.Timedelta(days=k)).strftime("%Y%m%d")


def race_daily_table(kind, races):
    """races: DataFrame[race_id, venue, ymd] (レース単位)。kind: old / v2same / v2new"""
    if kind == "old":
        w = json.load(open(os.path.join(DATA, "weather_daily.json")))
        out = []
        for v, d in zip(races["venue"], races["ymd"]):
            r = w.get(f"{v}_{d}")
            if r is None:
                out.append([np.nan] * 6); continue
            g = lambda k: np.nan if r.get(k) is None else r[k]
            out.append([g("temp_mean"), g("temp_max"), g("temp_min"),
                        0.0 if r.get("precip") is None else r["precip"], g("wind_speed"), g("humidity")])
        return pd.DataFrame(out, columns=SETS["wd_old"], index=races.index)
    w = json.load(open(os.path.join(DATA, "weather_daily_v2.json")))
    g = lambda r, k: np.nan if (r is None or r.get(k) is None) else r[k]
    rows = []
    for v, d in zip(races["venue"], races["ymd"]):
        r = w.get(f"{v}_{d}")
        if kind == "v2same":
            rows.append([g(r, "temp_mean"), g(r, "temp_max"), g(r, "temp_min"), g(r, "precip"), g(r, "wind_speed"), g(r, "humidity")])
        else:
            tmx, tmn = g(r, "temp_max"), g(r, "temp_min")
            p3 = [g(w.get(f"{v}_{_prev_day(d, k)}"), "precip") for k in (1, 2, 3)]
            rows.append([g(r, "temp_mean"), tmx - tmn, g(r, "precip"), g(r, "humidity"), g(r, "wind_speed"),
                         np.nan if np.isnan(p3).any() else float(sum(p3))])
    return pd.DataFrame(rows, columns=SETS["wd_v2" + kind[2:]] if kind == "v2same" else SETS["wd_v2new"], index=races.index)


def race_hourly_table(races):
    """races: DataFrame[race_id, venue, ymd]。発走時刻は race_conditions.json の post_time。"""
    wh = json.load(open(os.path.join(DATA, "weather_hourly.json")))
    rc = json.load(open(os.path.join(DATA, "race_conditions.json")))
    cols = SETS["wh1"]
    out = np.full((len(races), 7), np.nan)

    def series(v, d, f):
        r = wh.get(f"{v}_{d}")
        return None if r is None else r[f]

    for i, (rid, v, d) in enumerate(zip(races["race_id"], races["venue"], races["ymd"])):
        c = rc.get(rid)
        if not c or not c.get("post_time"):
            continue
        pm = int(c["post_time"][:2]) * 60 + int(c["post_time"][3:])
        h = pm // 60
        t, hu, wd, p = (series(v, d, k) for k in ("t", "h", "w", "p"))
        if t is None:
            continue
        out[i, 0], out[i, 1], out[i, 2] = t[h], hu[h], wd[h]
        # 降水: 当日 index<=h と、必要なら前日の末尾。 flat = 前日0..23 + 当日0..23 → 当日hは 24+h
        pp = series(v, _prev_day(d, 1), "p")
        pp2 = series(v, _prev_day(d, 2), "p")
        flat = (pp if pp else [np.nan] * 24) + p
        out[i, 3] = p[h]
        w3 = flat[24 + h - 2: 24 + h + 1]
        out[i, 4] = np.nan if np.isnan(w3).any() else sum(w3)
        w24 = flat[24 + h - 23: 24 + h + 1]
        out[i, 5] = np.nan if np.isnan(w24).any() else sum(w24)
        # 乾いた時間数: hから遡って p<0.1 が続く時間数(上限48)。前々日まで
        full = (pp2 if pp2 else [np.nan] * 24) + flat
        k, idx = 0, 48 + h
        while k < 48 and idx - k >= 0 and not np.isnan(full[idx - k]) and full[idx - k] < 0.1:
            k += 1
        out[i, 6] = k if (k == 48 or (idx - k >= 0 and not np.isnan(full[idx - k]))) else np.nan
    return pd.DataFrame(out, columns=cols, index=races.index)


def build(name):
    d = keys_df()
    races = d.drop_duplicates("race_id")[["race_id", "venue", "ymd"]].reset_index(drop=True)
    if name == "wh1":
        tbl = race_hourly_table(races)
    else:
        tbl = race_daily_table(name[3:], races)
    t = pd.concat([races[["race_id"]], tbl], axis=1)
    o = d[["race_id", "horse_number"]].merge(t, on="race_id", how="left")
    assert len(o) == len(d) and not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path(name))
    print("保存", extra_path(name), o.shape)
    print(o[SETS[name]].describe().T.to_string())
    print("非欠損率(レース単位)", tbl.notna().mean().round(3).to_dict())


def run(a):
    from analytical_aI.analysis import eval_v2_extra as X
    from analytical_aI.analysis import eval_v2 as E
    cols = SETS[a.name]
    X.merged_loader([a.name], set(cols))
    ns = argparse.Namespace(out=a.out, seeds=a.seeds, seed_base=a.seed_base, workers=a.workers,
                            exclude=[], include=cols, holdout=False, objective="resid")
    E.cmd_run(ns)


# ---------------------------------------------------------------- 交互作用
COND_DAILY = {"d_humid": ("humidity", lambda s: s >= 80), "d_hot": ("temp_max", lambda s: s >= 30),
              "d_cold": ("temp_mean", lambda s: s < 5), "d_rain": ("precip", lambda s: s >= 1.0),
              "d_wind": ("wind_speed", lambda s: s >= 5)}
COND_HOUR = {"h_humid": ("ht_humid", lambda s: s >= 80), "h_hot": ("ht_temp", lambda s: s >= 28),
             "h_cold": ("ht_temp", lambda s: s < 5), "h_rain3h": ("ht_p3h", lambda s: s >= 1.0),
             "h_wind": ("ht_wind", lambda s: s >= 25)}
SIRES = ["サンデーサイレンス系", "Mr. Prospector系", "Roberto系", "Bold Ruler系", "Storm Bird系"]
Z_BONF = 3.75
MIN_ROWS = 3000


def _frame():
    f = pd.read_pickle(os.path.join(CACHE, "track_bias_features.pkl"))
    f["horse_number"] = f["horse_number"].astype(int)
    pre = pd.read_pickle(os.path.join(CACHE, "preprocessed.pkl"))["df"][["race_id", "horse_number", "horse_weight", "sire_bloodline"]]
    pre["horse_number"] = pre["horse_number"].astype(int)
    pre = pre.drop_duplicates(["race_id", "horse_number"])
    f = f.merge(pre, on=["race_id", "horse_number"], how="left")
    f["ymd"] = f["date"].astype(str).str.replace("-", "").str[:8]
    races = f.drop_duplicates("race_id")[["race_id", "venue", "ymd"]].reset_index(drop=True)
    dv = race_daily_table("v2same", races)
    hv = race_hourly_table(races)
    rt = pd.concat([races[["race_id"]], dv, hv], axis=1)
    rt = rt.rename(columns={"w2_temp_mean": "temp_mean", "w2_temp_max": "temp_max", "w2_temp_min": "temp_min",
                            "w2_precip": "precip", "w2_wind_speed": "wind_speed", "w2_humidity": "humidity"})
    f = f.merge(rt, on="race_id", how="left")
    conds = {}
    for k, (c, fn) in {**COND_DAILY, **COND_HOUR}.items():
        conds[k] = (c, fn(f[c]).astype(float).where(f[c].notna()))
    attrs = {"牝": (f["sex"] == "牝").astype(float), "3歳": (f["age"] == 3).astype(float),
             "重い(>=500kg)": (f["horse_weight"] >= 500).astype(float).where(f["horse_weight"].notna()),
             "軽い(<440kg)": (f["horse_weight"] < 440).astype(float).where(f["horse_weight"].notna()),
             "前寄り": (f["x_style"] <= 0.25).astype(float).where(f["x_style"].notna()),
             "芝": (f["track_type"] == "芝").astype(float),
             "短距離(<=1400)": (f["distance"] <= 1400).astype(float), "長距離(>=2000)": (f["distance"] >= 2000).astype(float),
             "斤量>=57": (f["weight_carried"] >= 57).astype(float).where(f["weight_carried"].notna())}
    for s in SIRES:
        attrs["父_" + s] = (f["sire_bloodline"] == s).astype(float).where(f["sire_bloodline"].notna())
    return f, conds, attrs


def interact(a):
    from analytical_aI.analysis.track_bias_pace_screen import ols_cluster, pval
    f, conds, attrs = _frame()
    band = pd.get_dummies(f["band"].astype(str), drop_first=True).astype(float)
    base = pd.concat([pd.Series(1.0, index=f.index, name="const"), band, np.log(f["p_mkt"]).rename("logp")], axis=1)
    res = []
    for lg in ("JRA", "NAR"):
        m = (f["league"] == lg).values
        n_races = f.loc[m, "race_id"].nunique()
        print(f"[{lg}] 行 {m.sum()} レース {n_races}", flush=True)
        for ck, (_, cv) in conds.items():
            for ak, av in attrs.items():
                if lg == "NAR" and ak == "芝":
                    continue
                ok = m & cv.notna().values & av.notna().values
                if ok.sum() < MIN_ROWS:
                    res.append(dict(league=lg, cond=ck, attr=ak, N=int(ok.sum()), note="n<3000")); continue
                c, at = cv.values[ok], av.values[ok]
                if c.std() == 0 or at.std() == 0 or (c * at).std() == 0:
                    res.append(dict(league=lg, cond=ck, attr=ak, N=int(ok.sum()), note="定数")); continue
                Xm = np.column_stack([base.values[ok], c, at, c * at])
                y = f["resid"].values[ok]
                b, se = ols_cluster(y, Xm, f["cl"][ok])
                z = b[-1] / se[-1]
                n11 = int(((c == 1) & (at == 1)).sum())
                res.append(dict(league=lg, cond=ck, attr=ak, N=int(ok.sum()), n_cond=int(c.sum()), n_attr=int(at.sum()), n_both=n11,
                                beta_pt=b[-1] * 100, se_pt=se[-1] * 100, z=z, p=pval(z), MDE_pt=2.8 * se[-1] * 100,
                                main_cond_z=b[-3] / se[-3], note=""))
        print(f"[{lg}] 完了", flush=True)
    r = pd.DataFrame(res)
    out = a.out or os.path.join(root, "memos", "logs", "weather_interact.csv")
    r.to_csv(out, index=False)
    v = r.dropna(subset=["z"])
    print("検定数", len(v), " 事前登録の仮説数(JRA140+NAR130)=270")
    for lg in ("JRA", "NAR"):
        g = v[v.league == lg]
        print(lg, "n", len(g), " |z|>2:", int((g.z.abs() > 2).sum()), f"(ヌル期待 {0.0455*len(g):.1f})",
              " |z|>%.2f:" % Z_BONF, int((g.z.abs() > Z_BONF).sum()), " 中央のMDE(pt)", round(g.MDE_pt.median(), 2))
    print(v.reindex(v.z.abs().sort_values(ascending=False).index).head(15)[
        ["league", "cond", "attr", "N", "n_both", "beta_pt", "se_pt", "z", "MDE_pt"]].to_string(index=False))
    print("保存", out)


ROBUST_CELLS = [("NAR", "d_hot", "重い(>=500kg)"), ("NAR", "d_hot", "牝"), ("NAR", "h_hot", "牝"),
                ("NAR", "h_hot", "重い(>=500kg)"), ("NAR", "d_hot", "軽い(<440kg)"), ("NAR", "d_rain", "牝"),
                ("JRA", "d_hot", "牝"), ("JRA", "d_hot", "重い(>=500kg)")]


def robust(a):
    """interact で|z|が大きかったセルの追加確認(事後。事前登録の仮説ではなく、再現・交絡の確認)。
    (1) 期間を2分割(2021-07-01で)  (2) 属性×月ダミーを制御(季節との交絡)  (3) 属性3つ(牝・重い・軽い)を同時に入れる"""
    from analytical_aI.analysis.track_bias_pace_screen import ols_cluster
    f, conds, attrs = _frame()
    band = pd.get_dummies(f["band"].astype(str), drop_first=True).astype(float)
    base = pd.concat([pd.Series(1.0, index=f.index, name="const"), band, np.log(f["p_mkt"]).rename("logp")], axis=1)
    month = pd.get_dummies(f["ymd"].str[4:6], drop_first=True).astype(float)
    late = (f["ymd"] >= "20210701").values
    def fit(mask, c, at, extra=None, inter=None):
        ok = mask & c.notna().values & at.notna().values
        cc, aa = c.values[ok], at.values[ok]
        cols = [base.values[ok], cc[:, None], aa[:, None], (cc * aa)[:, None]]
        if extra is not None:
            cols.append(extra.values[ok])
        Xm = np.column_stack(cols)
        b, se = ols_cluster(f["resid"].values[ok], Xm, f["cl"][ok])
        k = base.shape[1] + 2
        return b[k] * 100, se[k] * 100, b[k] / se[k], int(ok.sum())
    rows = []
    for lg, ck, ak in ROBUST_CELLS:
        m = (f["league"] == lg).values
        c, at = conds[ck][1], attrs[ak]
        r = dict(cell=f"{lg} {ck}×{ak}")
        for nm, mk in (("全期間", m), ("前半(~2021-06)", m & ~late), ("後半(2021-07~)", m & late)):
            b, se, z, n = fit(mk, c, at); r[nm] = f"{b:+.2f}pt (z={z:+.1f}, N={n})"
        # 月ダミー × 属性 を制御
        ex = month.mul(at.fillna(0), axis=0); ex.columns = ["m_" + str(x) for x in ex.columns]
        ex2 = month.copy(); ex2.columns = ["mm_" + str(x) for x in ex2.columns]
        b, se, z, n = fit(m, c, at, pd.concat([ex, ex2], axis=1)); r["月×属性を制御"] = f"{b:+.2f}pt (z={z:+.1f})"
        rows.append(r); print(r, flush=True)
    pd.DataFrame(rows).to_csv(os.path.join(root, "memos", "logs", "weather_interact_robust.csv"), index=False)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build"); b.add_argument("name", choices=list(SETS))
    r = sub.add_parser("run"); r.add_argument("name", choices=list(SETS)); r.add_argument("--out", required=True)
    r.add_argument("--seeds", type=int, default=5); r.add_argument("--seed-base", type=int, default=100)
    r.add_argument("--workers", type=int, default=2)
    i = sub.add_parser("interact"); i.add_argument("--out", default=None)
    sub.add_parser("robust")
    a = ap.parse_args()
    {"build": lambda: build(a.name), "run": lambda: run(a), "interact": lambda: interact(a), "robust": lambda: robust(a)}[a.cmd]()


if __name__ == "__main__":
    main()
