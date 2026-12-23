"""combo5(M・A・R2・T2・F の24列)を、JRAの距離・芝ダの補完を入れて計算し直し、JRAの行だけ data/cache/extra_JC5.pkl に保存する。登録 memos/prereg_jra_c5.md
使い方(Windowsの work_jra。前処理はやり直さない):
  1) python -m analytical_aI.analysis.build_extra_jra_c5 --slim    # racedata から調教師・馬場状態だけを読み、rk_slim.pkl に足して c5_slim.pkl へ
  2) python -m analytical_aI.analysis.build_extra_jra_c5 --build   # 計算と検査。全て通った時だけ保存
前提: data/cache の rk_slim.pkl(補完前)・jra_hist.pkl・jra_t0.pkl(補完後)・補完なしの extra_{M,A,R2,T2,F}.pkl(検査と、補完の影響を受けないM・F用)、data/race_course_jra.json
検査: ①補完なしの計算が既存の extra_* と全行一致 ②補完後の rt が jra_hist と全行一致 ③2025-06-01で切り詰めても一致 ④jra_t0 の全行にキーがある
既存の build_extra_* の load() は使わない(Windowsの preprocessed.pkl は古い版のため)。計算は必ずNAR込みの全行で行う。
"""
import argparse, json, multiprocessing as mp, os, time
import numpy as np, pandas as pd
from analytical_aI.analysis import build_extra_dmcpa as D, build_extra_jt as JT, build_extra_r2 as R2
from analytical_aI.analysis.build_extra_f import COLS as FCOLS
root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")); C = os.path.join(root, "data/cache"); SLIM = os.path.join(C, "c5_slim.pkl")
KEY = ["race_id", "horse_number"]; CUT = "2025-06-01"
SETS = {"M": D.COLS["M"], "A": D.COLS["A"], "R2": R2.COLS, "T2": JT.TCOLS, "F": FCOLS}


def slim():
    from analytical_aI.config.index import DATA_PATH
    b = pd.read_pickle(os.path.join(C, "rk_slim.pkl")).drop(columns=["rt_rel", "rt_n", "rt_chg", "opp_ahead5", "opp_behind5", "opp_all5"])
    b["race_id"] = b["race_id"].astype(str); want = set(b["race_id"]); r, h, t, c = [], [], [], []
    for f in os.listdir(DATA_PATH):
        if not f.endswith(".json"): continue
        x = json.load(open(os.path.join(DATA_PATH, f), encoding="utf-8")); rid = str(x.get("race_id", f[:-5]))
        if rid not in want: continue
        cond = (x.get("race_info") or {}).get("track_condition")
        for q in x["horses"]:
            n = pd.to_numeric(q.get("horse_number"), errors="coerce")
            if n == n: r.append(rid); h.append(int(n)); t.append(str(q.get("trainer_id"))); c.append(cond)
    e = pd.DataFrame({"race_id": r, "horse_number": h, "trainer_id": t, "track_condition": c}); del r, h, t, c
    n = len(b); b = b.merge(e.drop_duplicates(KEY), on=KEY, how="left", validate="1:1", indicator=True); print("行", n, len(b), "racedataに無い行", int((b["_merge"] != "both").sum()), "重複", int(e.duplicated(KEY).sum()))
    b = b.drop(columns="_merge").sort_values(["date", "race_id"], kind="stable").reset_index(drop=True); b.to_pickle(SLIM); print(b.dtypes, b[["trainer_id", "track_condition"]].isna().mean())


def table(filled, cut):
    """計算に渡す表。filled=距離・芝ダを補完する。"""
    d = pd.read_pickle(SLIM); d["track_type"] = d["track_type"].astype(object); d["horse_id"] = d["horse_id"].astype(str)
    if cut: d = d[d["date"] < cut].reset_index(drop=True)
    if filled:
        c = json.load(open(os.path.join(root, "data/race_course_jra.json"), encoding="utf-8")); m = (d["race_id"].str[4:6] <= "10") & d["track_type"].isna()
        ids = d.loc[m, "race_id"]; ok = ids.isin(set(c)); ix = ids.index[ok]
        d.loc[ix, "track_type"] = [c[i][0] for i in ids[ok]]; d.loc[ix, "distance"] = [float(c[i][3]) for i in ids[ok]]
        print("補完レース", ids[ok].nunique(), "できない", ids[~ok].nunique(), "補完レースの馬場状態の欠損", round(d.loc[ix].drop_duplicates("race_id")["track_condition"].isna().mean(), 4), "全JRA", round(d[d.race_id.str[4:6] <= "10"].drop_duplicates("race_id")["track_condition"].isna().mean(), 4), flush=True)
    for k in ("jockey_id", "owner_id"): d[k] = "0"     # これを使う列(C・J2)は捨てる
    return d


def job(a):
    kind, filled, cut = a; t0 = time.time(); d = table(filled, cut); out = d[KEY].copy()
    if kind == "R2":
        o = R2.compute(d); out["rt"] = (o["rt2"] - o["rt2_diff"]).values; out[R2.COLS] = o[R2.COLS].values
    elif kind == "T2": out[JT.TCOLS] = JT.compute(d)[1][JT.TCOLS].values
    else:
        if filled:   # A は補完後のレーティングで計算する
            from analytical_aI.data.rating_features import K0, N0, run
            d["rt"] = run(d, K0, N0)[0]["rt"]; out["rt"] = d["rt"].values
        d["venue_code"] = d["race_id"].str[4:6]; d["venue"] = d["venue_code"]; d["lg"] = (d["venue"].astype(int) > 10).astype(int); d["_o"] = np.arange(len(d))
        s = d.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True); o = D.compute(s); o["_o"] = s["_o"].values
        o = o.sort_values("_o"); cs = SETS["M"] + SETS["A"]; out[cs] = o[cs].values
    p = os.path.join(C, f"c5tmp_{kind}_{int(filled)}_{int(bool(cut))}.pkl"); out.to_pickle(p); print(kind, "補完" if filled else "補完なし", cut or "全体", f"{time.time()-t0:.0f}s", out.shape, flush=True); return a, p


def diff(x, y, cs, cy=None):
    """キーで突き合わせた、値の違う行数と、キーが無い行数。"""
    m = x[KEY + cs].merge(y[KEY + (cy or cs)].rename(columns=dict(zip(cy or cs, [c + "__y" for c in cs]))), on=KEY, how="left", validate="1:1", indicator=True)
    return {c: int((~np.isclose(m[c].astype(float), m[c + "__y"].astype(float), rtol=1e-9, atol=1e-9, equal_nan=True)).sum()) for c in cs}, int((m["_merge"] != "both").sum())


def build(workers):
    rd = lambda n: pd.read_pickle(os.path.join(C, n)).assign(race_id=lambda q: q["race_id"].astype(str), horse_number=lambda q: q["horse_number"].astype(int))
    jobs = [(k, f, c) for f, c in ((False, None), (True, None), (True, CUT)) for k in ("R2", "T2", "MA")]
    with mp.get_context("spawn").Pool(workers, maxtasksperchild=1) as pl: P = dict(pl.imap_unordered(job, jobs))
    bad = 0
    def chk(nm, r): nonlocal bad; n = sum(r[0].values()) + r[1]; bad += n; print(nm, "不一致", n, r if n else "", flush=True)
    for k, ns in (("R2", ["R2"]), ("T2", ["T2"]), ("MA", ["M", "A"])):
        a, f, c = (pd.read_pickle(P[(k, *z)]) for z in ((False, None), (True, None), (True, CUT)))
        for n in ns:
            old = rd(f"extra_{n}.pkl"); chk(f"①補完なし {n}(全{len(a)}行)", diff(a, old, SETS[n])); chk(f"③切り詰め {n}", diff(c, f, SETS[n]))
            z = diff(f[f.race_id.str[4:6] <= "10"], a, SETS[n])[0]; print(f"  補完で変わったJRAの行 {n}", z)
        if k != "T2": h = rd("jra_hist.pkl"); chk(f"②rt {k}(jra_hist {len(h)}行)", diff(h, f, ["rt"]))
        if k == "MA": M = f
    t = rd("jra_t0.pkl")[KEY]; o = t.copy()
    for n, src in (("M", M), ("A", M), ("R2", pd.read_pickle(P[("R2", True, None)])), ("T2", pd.read_pickle(P[("T2", True, None)])), ("F", rd("extra_F.pkl"))):
        m = o[KEY].merge(src[KEY + SETS[n]], on=KEY, how="left", validate="1:1", indicator=True); lack = int((m["_merge"] != "both").sum()); bad += lack; print("④キーが無い行", n, lack); o[SETS[n]] = m[SETS[n]].values
    cs = [c for v in SETS.values() for c in v]; assert len(cs) == 24 and bad == 0, f"検査で不一致 {bad}"
    o.to_pickle(os.path.join(C, "extra_JC5.pkl")); print("保存", o.shape, o[cs].notna().mean().round(3).to_dict())
    for p in P.values(): os.remove(p)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--slim", action="store_true"); ap.add_argument("--build", action="store_true"); ap.add_argument("--workers", type=int, default=2); a = ap.parse_args()
    if a.slim: slim()
    if a.build: build(a.workers)
