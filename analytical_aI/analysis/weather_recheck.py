"""気象データの再検証(memos/prompts/A_weather_recheck.md、事前登録は memos/WORKLOG.md 20261206)。

使い方(プロジェクトルートで):
  .venv/bin/python3 -m analytical_aI.analysis.weather_recheck stations   # 競馬場と観測所の距離(km)
  .venv/bin/python3 -m analytical_aI.analysis.weather_recheck nones      # 旧版 precip None の内訳(新パーサの分類)
  .venv/bin/python3 -m analytical_aI.analysis.weather_recheck compare    # JMA日値(v2)と、再解析(時間別)の相関(場ごと)
  .venv/bin/python3 -m analytical_aI.analysis.weather_recheck build dold|dv2|hourly|hourly_placebo   # data/cache/extra_weather_<名>.pkl
  # 評価(10分以上かかるのでWindowsで。基準は runs/resid_nofill):
  #   eval_v2_extra run --extra weather_dv2 --cols wd_temp_mean ... --out runs/x_weather_dv2 --seeds 5 --seed-base 100
列(すべて (race_id, horse_number) キー):
  dold/dv2 : wd_temp_mean, wd_temp_max, wd_temp_min, wd_precip, wd_wind, wd_humidity   (日別。発走後を含む=実運用不可の上限・参考)
             dold = 旧 data/weather_daily.json(precipのNone=NaN)、dv2 = data/weather_daily_jma_v2.json
  (風速: 時間別はOpen-Meteoの10m風速でkm/h、JMA日値はm/s。単位が違うので、標準化して使う)
  hourly   : w_temp_post, w_hum_post, w_wind_post, w_p1, w_p3, w_p24, w_rain_start, w_rain_stop
             発走時刻の時台(post_minutes//60)以前だけ。Open-Meteoのh時の値は(h-1,h]の合計/瞬時値なので、発走前に確定。
リーク3点: (1)時間別は発走時台以下の時刻だけ (2)他馬の結果は使わない(レース・日・場の値) (3)確定オッズ等は使わない。
"""
import argparse, json, math, os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, "functions", "scrape"))
CACHE = os.path.join(root, "data", "cache")

# 競馬場の位置(fetch_weather_hourly.py の VENUES と同じ)
VENUES = {
    "01": (43.07, 141.33), "02": (41.78, 140.76), "03": (37.76, 140.48), "04": (37.95, 139.15), "05": (35.66, 139.48),
    "06": (35.72, 139.96), "07": (35.07, 136.99), "08": (34.91, 135.73), "09": (34.78, 135.36), "10": (33.84, 130.88),
    "30": (42.47, 142.05), "35": (39.68, 141.17), "36": (39.13, 141.14), "42": (35.85, 139.65), "43": (35.69, 139.99),
    "44": (35.59, 139.74), "45": (35.53, 139.70), "46": (36.65, 136.65), "47": (35.37, 136.77), "48": (35.08, 136.84),
    "50": (34.75, 135.41), "51": (34.82, 134.69), "54": (33.55, 133.55), "55": (33.30, 130.30),
}
# 気象庁 (prec_no, block_no) -> アメダステーブルのID(座標の照合用。https://www.jma.go.jp/bosai/amedas/const/amedastable.json)
AMEDAS = {(14, 47412): "14163", (23, 47430): "23232", (36, 47595): "36127", (54, 47604): "54232", (44, 47662): "44132",
          (45, 47682): "45212", (51, 47636): "51106", (61, 47759): "61286", (63, 47770): "63518", (81, 47762): "81428",
          (22, 47426): "22327", (33, 47584): "33431", (43, 47626): "43056", (46, 47670): "46106", (56, 47605): "56227",
          (52, 47632): "52586", (63, 47769): "63383", (74, 47893): "74182", (85, 47813): "85142"}
NAME = {"01": "札幌", "02": "函館", "03": "福島", "04": "新潟", "05": "東京", "06": "中山", "07": "中京", "08": "京都", "09": "阪神",
        "10": "小倉", "30": "門別", "35": "盛岡", "36": "水沢", "42": "浦和", "43": "船橋", "44": "大井", "45": "川崎", "46": "金沢",
        "47": "笠松", "48": "名古屋", "50": "園田", "51": "姫路", "54": "高知", "55": "佐賀"}
DCOLS = ["wd_temp_mean", "wd_temp_max", "wd_temp_min", "wd_precip", "wd_wind", "wd_humidity"]
HCOLS = ["w_temp_post", "w_hum_post", "w_wind_post", "w_p1", "w_p3", "w_p24", "w_rain_start", "w_rain_stop"]


def extra_path(n):
    return os.path.join(CACHE, f"extra_{n}.pkl")


def haversine(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def cmd_stations(amedas_json):
    from fetch_weather_jma_raw import STATION
    t = json.load(open(amedas_json))
    rows = []
    for v, st in STATION.items():
        s = t[AMEDAS[st]]
        pos = (s["lat"][0] + s["lat"][1] / 60, s["lon"][0] + s["lon"][1] / 60)
        rows.append({"venue": v, "name": NAME[v], "station": s["kjName"], "dist_km": round(haversine(VENUES[v], pos), 1),
                     "alt_diff_m": None})
    df = pd.DataFrame(rows).sort_values("dist_km", ascending=False)
    print(df.drop(columns="alt_diff_m").to_string(index=False))
    return df


def cmd_nones():
    from parse_weather_jma import parse_file
    old = json.load(open(os.path.join(root, "data", "weather_daily.json")))
    new = json.load(open(os.path.join(root, "data", "weather_daily_jma_v2.json")))
    import collections
    c = collections.Counter(); n_old_none = 0
    for k, v in old.items():
        if v.get("precip") is None:
            n_old_none += 1
            r = new.get(k)
            c["v2に無い" if r is None else {0: "'--'(降水なし)", 1: "0.0", 2: "0.5以上(旧が落とした)", None: "欠測/×/空"}[r["precip_kind"]]] += 1
    print("旧版 precip None:", n_old_none, dict(c))
    # 旧 None 以外で、旧と新が食い違う値
    diff = collections.Counter()
    for k, v in old.items():
        r = new.get(k)
        if not r: diff["v2に無い"] += 1; continue
        for a, b in (("temp_mean", "temp_mean"), ("temp_max", "temp_max"), ("temp_min", "temp_min"), ("humidity", "humidity"),
                     ("wind_speed", "wind_speed"), ("precip", "precip")):
            if v.get(a) is None and r.get(b) is not None: diff[a + ": 旧None→新に値"] += 1
            elif v.get(a) is not None and r.get(b) is None: diff[a + ": 旧に値→新None"] += 1
            elif v.get(a) is not None and abs(v[a] - r[b]) > 1e-9: diff[a + ": 値が違う"] += 1
    print(dict(diff))
    new_only = [k for k in new if k not in old]
    print("v2にあって旧に無い(場×日):", len(new_only), "場別:", collections.Counter(k[:2] for k in new_only).most_common(8))


def cmd_compare():
    d2 = json.load(open(os.path.join(root, "data", "weather_daily_jma_v2.json")))
    hr = json.load(open(os.path.join(root, "data", "weather_hourly.json")))
    rows = []
    for k, r in d2.items():
        h = hr.get(k)
        if not h: continue
        t = [x for x in h["t"] if x is not None]; hu = [x for x in h["h"] if x is not None]; p = [x for x in h["p"] if x is not None]
        if len(t) < 24 or r["temp_mean"] is None: continue
        rows.append((k[:2], r["temp_mean"], np.mean(t), r["humidity"], np.mean(hu), r["precip"], sum(p), r["wind_speed"],
                     np.mean([x for x in h["w"] if x is not None])))
    df = pd.DataFrame(rows, columns=["v", "jt", "ht", "jh", "hh", "jp", "hp", "jw", "hw"])
    out = []
    for v, g in df.groupby("v"):
        def cr(a, b):
            m = g[[a, b]].dropna(); return m[a].corr(m[b]) if len(m) > 30 else np.nan
        gp = g.dropna(subset=["jp"])
        out.append({"venue": v, "name": NAME[v], "n": len(g), "r_temp": cr("jt", "ht"), "r_hum": cr("jh", "hh"), "r_precip": cr("jp", "hp"),
                    "r_wind": cr("jw", "hw"),
                    "jma>=1_hr>=1": ((gp.jp >= 1) & (gp.hp >= 1)).sum() / max((gp.jp >= 1).sum(), 1),
                    "jma<1_hr>=1": ((gp.jp < 1) & (gp.hp >= 1)).sum() / max((gp.jp < 1).sum(), 1)})
    o = pd.DataFrame(out)
    print(o.round(3).to_string(index=False))
    print("全体 n=", len(df), "r_temp", round(df.jt.corr(df.ht), 3), "r_hum", round(df.jh.corr(df.hh), 3),
          "r_precip", round(df.dropna(subset=["jp"]).jp.corr(df.dropna(subset=["jp"]).hp), 3))


def _race_date(df):
    """JRAは df['date']、NARは race_id(YYYY VV MMDD RR)から。track_bias_pace_screen と同じ慣習。"""
    rid = df["race_id"].astype(str)
    d = df["date"].dt.strftime("%Y%m%d")
    nar = rid.str[4:6].astype(int) >= 30
    alt = rid.str[:4] + rid.str[6:10]
    bad = (nar & (alt != d)).sum()
    print(f"[date] NARでdateとrace_id由来が違う行: {bad}")
    return np.where(nar, alt, d)


def _loader_df():
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    d = df[["race_id", "horse_number", "date"]].copy()
    d["horse_number"] = d["horse_number"].astype(int)
    d["race_id"] = d["race_id"].astype(str)
    d["ymd"] = _race_date(d)
    d["ven"] = d["race_id"].str[4:6]
    return d


def build_daily(kind):
    d = _loader_df()
    src = "weather_daily.json" if kind == "dold" else "weather_daily_jma_v2.json"
    w = json.load(open(os.path.join(root, "data", src)))
    keys = (d["ven"] + "_" + d["ymd"]).values
    m = {"wd_temp_mean": "temp_mean", "wd_temp_max": "temp_max", "wd_temp_min": "temp_min",
         "wd_precip": "precip", "wd_wind": "wind_speed", "wd_humidity": "humidity"}
    cache = {k: w.get(k) for k in set(keys)}
    o = d[["race_id", "horse_number"]].copy()
    for c, f in m.items():
        o[c] = np.array([(cache[k].get(f) if cache[k] and cache[k].get(f) is not None else np.nan) for k in keys], dtype=float)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path(f"weather_{kind}"))
    print("保存", extra_path(f"weather_{kind}"), o.shape)
    print(o[DCOLS].notna().mean().round(3).to_string())


def hourly_features(d):
    """d: race_id, ven, ymd 列。post_minutes は race_conditions.json。発走時台 h 以前だけ使う。"""
    hr = json.load(open(os.path.join(root, "data", "weather_hourly.json")))
    rc = json.load(open(os.path.join(root, "data", "race_conditions.json")))
    import datetime as dt
    def series(v, ymd, key):
        a = hr.get(f"{v}_{ymd}")
        y = (dt.datetime.strptime(ymd, "%Y%m%d") - dt.timedelta(days=1)).strftime("%Y%m%d")
        b = hr.get(f"{v}_{y}")
        if a is None: return None
        prev = np.array([np.nan if x is None else x for x in b[key]], float) if b else np.full(24, np.nan)
        cur = np.array([np.nan if x is None else x for x in a[key]], float)
        return np.concatenate([prev, cur])
    cols = {c: [] for c in HCOLS}
    cache = {}
    for rid, v, ymd in zip(d["race_id"].values, d["ven"].values, d["ymd"].values):
        k = (rid)
        if k in cache:
            for c in HCOLS: cols[c].append(cache[k][c])
            continue
        r = rc.get(rid); pt = r.get("post_time") if r else None
        res = {c: np.nan for c in HCOLS}
        if pt:
            h = int(pt[:2]) + 24  # 48点配列のindex(前日0〜23、当日24〜47)
            T, H, P, W = (series(v, ymd, x) for x in ("t", "h", "p", "w"))
            if T is not None:
                res["w_temp_post"], res["w_hum_post"], res["w_wind_post"] = T[h], H[h], W[h]
                res["w_p1"] = P[h]; res["w_p3"] = np.nansum(P[h - 2:h + 1]) if not np.isnan(P[h - 2:h + 1]).all() else np.nan
                res["w_p24"] = np.nansum(P[h - 23:h + 1]) if not np.isnan(P[h - 23:h + 1]).all() else np.nan
                pre = P[h - 2:h]
                if not (np.isnan(P[h]) or np.isnan(pre).any()):
                    res["w_rain_start"] = float(P[h] > 0 and pre.sum() == 0)
                    res["w_rain_stop"] = float(P[h] == 0 and pre.sum() > 0)
        cache[k] = res
        for c in HCOLS: cols[c].append(res[c])
    return pd.DataFrame(cols, index=d.index)


def build_hourly(shift_days=0, name="weather_hourly"):
    """shift_days>0: プラセボ。同じ場・同じ発走時刻で、気象だけ shift_days 日前の日のものを使う(日付の識別・列追加による見かけの検査用)。"""
    d = _loader_df()
    if shift_days:
        import datetime as dt
        d["ymd"] = [(dt.datetime.strptime(x, "%Y%m%d") - dt.timedelta(days=shift_days)).strftime("%Y%m%d") for x in d["ymd"]]
    f = hourly_features(d)
    o = pd.concat([d[["race_id", "horse_number"]], f], axis=1)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path(name))
    print("保存", extra_path(name), o.shape)
    print(o[HCOLS].describe().T.round(3).to_string())


def build_anom_cal():
    """(A) 偏差束 extra_weather_anom: 気温・湿度・風を「場×暦月の全期間平均」との差に + 降水5列はそのまま。全期間平均=事後情報(診断の上限。実運用の特徴量ではない)。
    (C) 暦のみ extra_weather_cal: doy_sin, doy_cos(日付の年周期)。"""
    d = _loader_df()
    f = hourly_features(d)
    mon = d["ymd"].str[4:6].values
    o = pd.concat([d[["race_id", "horse_number"]], f], axis=1)
    g = pd.DataFrame({"v": d["ven"].values, "m": mon})
    for c in ("w_temp_post", "w_hum_post", "w_wind_post"):
        o[c] = o[c].values - o[c].groupby([g["v"], g["m"]]).transform("mean").values
    o.to_pickle(extra_path("weather_anom"))
    doy = pd.to_datetime(d["ymd"], format="%Y%m%d").dt.dayofyear.values
    c = d[["race_id", "horse_number"]].copy()
    c["doy_sin"] = np.sin(2 * np.pi * doy / 365.25); c["doy_cos"] = np.cos(2 * np.pi * doy / 365.25)
    c.to_pickle(extra_path("weather_cal"))
    print("保存 anom/cal", o.shape, c.shape)
    print(o[HCOLS].describe().T.round(3).to_string())


def main():
    ap = argparse.ArgumentParser(); sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("stations"); s.add_argument("--amedas", default=os.path.join(root, "data", "cache", "amedastable.json"))
    sub.add_parser("nones"); sub.add_parser("compare")
    b = sub.add_parser("build"); b.add_argument("name", choices=["dold", "dv2", "hourly", "hourly_placebo", "anom_cal"])
    a = ap.parse_args()
    if a.cmd == "stations": cmd_stations(a.amedas)
    elif a.cmd == "nones": cmd_nones()
    elif a.cmd == "compare": cmd_compare()
    elif a.cmd == "build":
        if a.name == "hourly": build_hourly()
        elif a.name == "anom_cal": build_anom_cal()
        elif a.name == "hourly_placebo": build_hourly(364, "weather_hourly_placebo")
        else: build_daily(a.name)


if __name__ == "__main__":
    main()
