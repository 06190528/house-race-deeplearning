"""NAR T-0 の表に、JRAの距離・芝ダの補完を反映した版(nar_t0f.pkl)を作る。登録 memos/prereg_nar_fill.md
使い方(Windowsの work_jra): python -m analytical_aI.analysis.build_nar_t0_fill [--workers 2]
前提: work_jra の racedata・data/race_course_jra.json・data/race_dates.json・data/cache の nar_t0/jra_hist/c5_slim/extra_{M,A,R2,T2,F,JC5}.pkl
処理: 補完の影響を受ける列だけを、既存の関数で前処理と同じ順番に計算し直す(ばんえい・障害を除く前に計算する列は、racedata から読み直す)。
出力: data/cache/nar_t0f.pkl・.json(旧い表と同じ行・列順。影響する列だけ上書きし、combo5の24列を <束>__<列> の名前で末尾に付ける)
検査: ①補完なし=旧い表 ②補完あり=jra_hist(JRA全行) ③combo5のJRAの行=extra_JC5、変わらないはずのレーティング列は不変 ④変わる行の割合=前処理を通しで動かした時の記録
"""
import argparse, hashlib, json, multiprocessing as mp, os, time
import numpy as np, pandas as pd
from analytical_aI.analysis import build_extra_jra_c5 as C5
from analytical_aI.analysis.eval_nar_t0 import R
C, KEY, root = C5.C, C5.KEY, C5.root
PRE = ["distance_diff", "horse_track_win_rate", "horse_fast_pace_rank_ratio", "horse_distance_win_rate_relative", "prev_speed_index_expanding", "prev_speed_index_expanding_relative"]
RT = ["rt_chg", "opp_ahead5", "opp_behind5", "opp_all5"]
REC = dict(zip(PRE + RT, [.0021, .0014, .1521, .2024, .2370, .8314, .0280, .1139, .1056, .1141]))


def pre(filled):
    from analytical_aI.analysis.build_jra_t0 import fill
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data import feature_engineering as FE
    course = json.load(open(os.path.join(root, "data/race_course_jra.json"), encoding="utf-8")) if filled else {}
    fs = [f for f in os.listdir(DATA_PATH) if f.endswith(".json")]; out, nf, share = [], 0, {}
    hs = ["horse_id", "horse_number", "rank", "odds", "time", "weight_carried"]
    for k in range(0, len(fs), 8000):
        rows = []
        for f in fs[k:k + 8000]:
            x = json.load(open(os.path.join(DATA_PATH, f), encoding="utf-8")); i = x.get("race_info") or {}; rid = x.get("race_id", f[:-5])
            for h in x["horses"]:
                rows.append({**{c: h.get(c) for c in hs}, "race_id": rid, "track_type": i.get("track_type"), "direction": i.get("direction"), "distance": i.get("distance"),
                             "track_condition": i.get("track_condition"), "race_first_3f": (i.get("pace") or {}).get("first_3f")})
        nf += fill(rows, course)[0]; d = pd.DataFrame(rows).drop(columns="direction")
        for c in ("race_id", "horse_id", "track_type", "track_condition"): d[c] = d[c].astype(object); d[c] = [share.setdefault(v, v) if type(v) is str else v for v in d[c]]
        out.append(d)
    d = pd.concat(out, ignore_index=True); del out, rows
    for c in ("rank", "horse_number", "weight_carried", "odds", "distance"): d[c] = pd.to_numeric(d[c], errors="coerce")
    d["date"] = pd.to_datetime(d["race_id"].astype(str).map(json.load(open(os.path.join(root, "data/race_dates.json")))), format="%Y%m%d"); assert d["date"].notna().all()
    d = d[d["odds"].notna() & (d["odds"] > 0)].dropna(subset=["rank", "horse_number"]).copy(); d["rank"] = d["rank"].astype(int)   # ここから preprocess_data と同じ順番
    d["field_size"] = d.groupby("race_id")["race_id"].transform("count")
    d = FE.add_advanced_features(d); d = FE.calculate_pace_features(d); d = FE.calculate_distance_win_rate(d)
    d["venue_code"] = d["race_id"].astype(str).str[4:6].astype("category"); d = d[d["venue_code"].astype(str) != "65"].copy()
    d = d[d.groupby("race_id")["time"].transform("min") <= 160].copy(); d = FE.calculate_speed_index(d)
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); print("補完レース", nf, "行", len(d), flush=True); return d[KEY + PRE].reset_index(drop=True)


def rating(filled):
    from analytical_aI.data.rating_features import K0, N0, run
    d = C5.table(filled, None); o = run(d, K0, N0)[0]; out = d[KEY].copy()
    for c in R: out[c] = o[c]
    return out


def job(a):
    t = time.time(); k, filled = a
    if k in ("pre", "rating"): p = os.path.join(C, f"nftmp_{k}_{int(filled)}.pkl"); (pre if k == "pre" else rating)(filled).to_pickle(p); print(k, filled, f"{time.time()-t:.0f}s", flush=True)
    else: p = C5.job((k, True, None))[1]
    return a, p


def cmp(x, y, cs, tol=1e-6, nm=""):
    """x の全行をキーで y と突き合わせ、違う行の割合と、キーが無い行数を返す。"""
    m = x[KEY + cs].merge(y[KEY + cs], on=KEY, how="left", validate="1:1", suffixes=("", "__y"), indicator=True); lack = int((m["_merge"] != "both").sum())
    r = {c: float((~np.isclose(m[c].astype(float), m[c + "__y"].astype(float), rtol=tol, equal_nan=True)).mean()) for c in cs}; print(nm, len(x), "行 キー無し", lack, {c: round(v, 6) for c, v in r.items() if v} or "違い0", flush=True); return r, lack


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--workers", type=int, default=2); a = ap.parse_args(); ctx = mp.get_context("spawn"); P = {}
    for w, js in ((1, [("pre", False), ("pre", True)]), (a.workers, [("rating", False), ("rating", True), ("R2", True), ("MA", True), ("T2", True)])):
        with ctx.Pool(w, maxtasksperchild=1) as pl: P.update(pl.imap_unordered(job, js))
    g = lambda k, f=True: pd.read_pickle(P[(k, f)]); t = pd.read_pickle(os.path.join(C, "nar_t0.pkl")); h = pd.read_pickle(os.path.join(C, "jra_hist.pkl")); n0 = list(t.columns); ok = True
    for q in (t, h): q["race_id"] = q["race_id"].astype(str); q["horse_number"] = q["horse_number"].astype(int)
    zero = lambda r: sum(r[0].values()) == 0 and r[1] == 0
    ok &= zero(cmp(t, g("pre", False), PRE, nm="①補完なし 前処理の列")); ok &= zero(cmp(t, g("rating", False), R, nm="①補完なし レーティング"))
    pf, rf = g("pre"), g("rating"); ok &= zero(cmp(h, pf, PRE, nm="②補完あり 前処理の列(JRA)")); ok &= zero(cmp(h, rf, R, nm="②補完あり レーティング(JRA)"))
    ok &= zero(cmp(t, rf, [c for c in R if c not in RT], nm="③変わらないはずのレーティング"))
    r = {**cmp(t, pf, PRE, 1e-5, "④NARで変わる割合")[0], **cmp(t, rf, RT, 1e-5, "④同")[0]}; bad = {c: (round(v, 4), REC[c]) for c, v in r.items() if abs(round(v, 4) - REC[c]) > 1e-9}; print("④記録と違う列", bad); ok &= not bad
    jc = pd.read_pickle(os.path.join(C, "extra_JC5.pkl")); S = C5.SETS; src = {"M": g("MA"), "A": g("MA"), "R2": g("R2"), "T2": g("T2"), "F": pd.read_pickle(os.path.join(C, "extra_F.pkl"))}; src["F"]["race_id"] = src["F"]["race_id"].astype(str)
    for n, cs in S.items(): ok &= zero(cmp(jc, src[n], cs, nm=f"③{n} JRAの行=extra_JC5"))
    for cs, s in ((PRE, pf), (RT, rf)):
        m = t[KEY].merge(s[KEY + cs], on=KEY, how="left", validate="1:1")
        for c in cs: t[c] = m[c].values.astype(t[c].dtype)
    assert list(t.columns) == n0
    for n, cs in S.items():
        m = t[KEY].merge(src[n][KEY + cs], on=KEY, how="left", validate="1:1", indicator=True); ok &= bool((m["_merge"] == "both").all()); old = pd.read_pickle(os.path.join(C, f"extra_{n}.pkl")); old["race_id"] = old["race_id"].astype(str)
        for c in cs: t[f"{n}__{c}"] = m[c].values
        cmp(t[KEY].join(m[cs]), old, cs, 1e-5, f"  補完で変わるNARの割合 {n}")
    assert ok, "検査で不一致"
    p = os.path.join(C, "nar_t0f.pkl"); t.to_pickle(p); q = json.load(open(os.path.join(C, "nar_t0.json"))); q.update(id="f_" + hashlib.md5(open(p, "rb").read()).hexdigest()[:8], base=q["id"], built=time.strftime("%F %T"))
    json.dump(q, open(os.path.join(C, "nar_t0f.json"), "w"), ensure_ascii=False); print("保存", q["id"], t.shape, "検査すべて合格")
    for x in P.values(): os.remove(x)


if __name__ == "__main__":
    main()
