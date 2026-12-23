"""JRA T-0(最後のclockの単勝オッズ土台)の評価用の表を作る。芝の外回りで欠けている距離・芝ダを data/race_course_jra.json で補ってから、前処理を通しで計算する。
使い方: python -m analytical_aI.analysis.build_jra_t0   (Windowsでも可。--selftest は、計算を省いても使う列が変わらないことの確認。Macで約1分)
前提: functions/scrape/parse_race_course.py の出力。前処理のコード(preprocessor.py)・既存の preprocessed.pkl・nar_t0.pkl は変えない。
出力: data/cache/jra_t0.pkl(JRA、発走前オッズが全頭にあるレース。キー+date/label/odds/odds_pre+P/R/B1/O)と jra_t0.json(ID、P)、
      data/cache/jra_hist.pkl(JRA全レースのキー・日付・距離・芝ダ・P・R。検査用)。NARの列が補完でどれだけ変わるかも数えて出す。
"""
import hashlib, json, os, time
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.build_extra_o import make
from analytical_aI.config.index import DATA_PATH
from analytical_aI.data import preprocessor as PP
from analytical_aI.data.preprocessor import FEATURE_COLS

C = os.path.join(T.root, "data/cache"); TABLE = os.path.join(C, "jra_t0.pkl"); META = os.path.join(C, "jra_t0.json")


def fill(raw, course):
    """track_type が欠けているJRAのレースだけを補う。既に値のあるレースは触らない。"""
    n = set(); left = set()
    for r in raw:
        i = str(r["race_id"])
        if i[4:6] > "10" or r.get("track_type"): continue
        c = course.get(i)
        if not c: left.add(i); continue
        r["track_type"], r["direction"], r["distance"] = c[0], c[1] if c[1] in ("右", "左") else None, int(c[3]); n.add(i)
    return len(n), len(left)


def load_compact(course):
    """loader.load_and_process_race_data と同じ行を、レースの束ごとに表へ変換しながら読む(辞書190万個を持たず、メモリを減らす)。列の辞書を返す(preprocess_data はそのまま受け取れる)。"""
    fs = [f for f in os.listdir(DATA_PATH) if f.endswith(".json")]; out, nf, nl = [], 0, 0; share = {}
    for k in range(0, len(fs), 8000):
        rows = []
        for f in fs[k:k + 8000]:
            x = json.load(open(os.path.join(DATA_PATH, f), encoding="utf-8")); assert isinstance(x, dict) and "horses" in x, f
            i = x.get("race_info") or {}; pace = i.get("pace") or {}; rid = x.get("race_id", f[:-5])
            for h in x["horses"]:
                rows.append({**h, "race_id": rid, "track_type": i.get("track_type"), "direction": i.get("direction"), "distance": i.get("distance"), "weather": i.get("weather"),
                             "track_condition": i.get("track_condition"), "race_first_3f": pace.get("first_3f"), "race_last_3f": pace.get("last_3f")})
        a, b = fill(rows, course); nf += a; nl += b; d = pd.DataFrame(rows)
        for c in d.columns[d.dtypes == object]: d[c] = [share.setdefault(v, v) if type(v) is str else v for v in d[c]]   # 同じ文字列を1つにまとめる
        out.append(d)
    d = pd.concat(out, ignore_index=True); print("行", len(d), "補完したレース・補完できないレース", (nf, nl), flush=True)
    return {c: d[c] for c in d.columns}


# 表に使わない候補列の計算。省いても、使う列(P・R・B1)が変わらないことを --selftest で確かめてある
SKIP_COL = ["load_ratio_bucket", "jockey_track_win_rate", "prev_time_diff_w3", "trainer_win_rate", "running_style", "jockey_trainer_win_rate", "prev_rank", "horse_win_rate", "jockey_venue_win_rate",
            "avg_time_gap", "horse_venue_win_rate", "jockey_recent_win_rate", "horse_place_rate", "corner_chase", "prev_odds_expanding", "horse_prize_expanding", "horse_career_count",
            "prev_track_type_match", "horse_weight_trend", "horse_weight_trend_3m", "horse_weight_trend_weighted"]
SKIP_DF = ["popularity_features", "last3f_pace_features", "lap_features", "margin_features", "sire_track_type_win_rate", "frame_track_win_rate", "frame_course_bias", "season_features",
           "seasonal_interaction_features", "jockey_distance_win_rate", "trainer_distance_win_rate", "omega_features"]


def preprocess_slim(cols):
    """preprocess_data を、使わない列の計算を省き、受け取った元データを途中で手放して動かす。preprocessor.py は変えない。"""
    old = dict(vars(PP)); first = PP.calculate_jockey_win_rate
    def release(df): cols.clear(); return first(df)
    try:
        PP.calculate_jockey_win_rate = release
        for n in SKIP_COL: assert hasattr(PP, "calculate_" + n), n; setattr(PP, "calculate_" + n, lambda df, **k: np.float32("nan"))
        for n in SKIP_DF: assert hasattr(PP, "calculate_" + n), n; setattr(PP, "calculate_" + n, lambda df: df)
        return PP.preprocess_data(cols)[0]
    finally:
        for k in ["calculate_jockey_win_rate"] + ["calculate_" + n for n in SKIP_COL + SKIP_DF]: setattr(PP, k, old[k])


def selftest(step=12):
    """一部のレースで、省いた前処理と元の前処理の、使う列が一致するかを見る。"""
    global DATA_PATH
    import resource, shutil, tempfile
    src = str(DATA_PATH); t = tempfile.mkdtemp()
    for f in sorted(os.listdir(src))[::step]: os.symlink(os.path.join(src, f), os.path.join(t, f))
    DATA_PATH = t; c = json.load(open(os.path.join(T.root, "data/race_course_jra.json"))); peak = lambda: resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30
    x = load_compact(c); m0 = peak(); b = preprocess_slim(x); m1 = peak(); a = PP.preprocess_data(load_compact(c))[0]; m2 = peak(); shutil.rmtree(t)
    use = list(dict.fromkeys(T.KEY + ["horse_id", "date", "label", "odds", "distance"] + [f for f in FEATURE_COLS if f not in P.DROP] + T.B1)); bad = []
    for k in use:
        u, v = a[k], b[k]; same = np.array_equal(u.astype(float), v.astype(float), equal_nan=True) if pd.api.types.is_numeric_dtype(u) else bool((u.astype(str).values == v.astype(str).values).all())
        if not same: bad.append(k)
    print(f"行 {len(a)} {len(b)} 使う列 {len(use)} 違う列 {bad} メモリ最大 読込 {m0:.2f} 省いた版 {m1:.2f} 元の版 {m2:.2f}GB 列数 {b.shape[1]} / {a.shape[1]}"); assert not bad


def main():
    t0 = time.time(); df = preprocess_slim(load_compact(json.load(open(os.path.join(T.root, "data/race_course_jra.json"))))); print(f"前処理 {time.time()-t0:.0f}s {df.shape}", flush=True)
    p = [f for f in FEATURE_COLS if f not in P.DROP and f not in T.R]; df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int)
    df = df[list(dict.fromkeys(T.KEY + ["horse_id", "date", "label", "odds", "distance"] + p + T.R + T.B1))].sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    j = df["race_id"].str[4:6] <= "10"; nar = df[~j]; df = df[j].reset_index(drop=True); df.to_pickle(os.path.join(C, "jra_hist.pkl"))
    o = pd.read_pickle(T.TABLE); num = [c for c in p + T.R + T.B1 if pd.api.types.is_numeric_dtype(o[c])]; m = o[T.KEY + num].merge(nar[T.KEY + num], on=T.KEY, suffixes=("", "__new"), validate="1:1")
    ch = {c: float((~np.isclose(m[c].astype(float), m[c + "__new"].astype(float), equal_nan=True)).mean()) for c in num}; print("NARの表", len(o), "照合", len(m), "変わる行の割合", {k: round(v, 4) for k, v in ch.items() if v > 0}, flush=True); del nar, o, m
    finish(df, p)


def finish(df, p):
    """JRA全レースの列(jra_hist.pkl)に、発走前オッズと束Oを付けて表にする。--finish で、前処理をやり直さずにここだけ動かせる。"""
    d = P.build(df, 0, False, False); x, bad = make(json.load(open(os.path.join(T.root, "data/keibaodds_timeseries.json")))); print("時刻違反", bad); assert bad == 0
    d = T.join(d, x, T.O); d.to_pickle(TABLE + ".tmp"); os.replace(TABLE + ".tmp", TABLE); h = hashlib.md5(open(TABLE, "rb").read()).hexdigest()[:8]
    json.dump({"id": "jra_" + h, "P": p, "rows": len(d), "races": int(d.race_id.nunique()), "built": time.strftime("%F %T")}, open(META, "w"), ensure_ascii=False)
    print(h, d.shape, d.race_id.nunique(), "races", d.date.min(), d.date.max(), "被覆", d[p + T.R + T.O].notna().mean().round(3).to_dict()); print(d.drop_duplicates("race_id").groupby(d.date.dt.to_period("Q")).size().to_dict())


if __name__ == "__main__":
    import sys
    if "--selftest" in sys.argv: selftest()
    elif "--finish" in sys.argv: finish(pd.read_pickle(os.path.join(C, "jra_hist.pkl")), [f for f in FEATURE_COLS if f not in P.DROP and f not in T.R])
    else: main()
