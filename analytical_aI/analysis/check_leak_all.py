"""基準の全列(FEATURE_COLS+B1+combo5)の先読み検査。NARのみ、Mac、約2〜3分。ファイルは保存しない。
使い方: .venv/bin/python3 -W ignore -m analytical_aI.analysis.check_leak_all [--start 20241101] [--day 20250515] [--later 20250901]
検査1: その日の結果(着順・タイム・上がり・通過順・賞金・オッズ)をレース内で入れ替えて前処理し直し、その日の列が変わるか
検査2: その日より後のデータを足して前処理し直し、その日以前の列が変わるか
出力: 変わった列だけ(割合、平均の差/標準偏差、欠損の違い)。束Oは発走前オッズから作るので対象外。
既知(20261224): 検査1=競走中止の馬が表から除かれるため相対値の列が約3.6%の行でわずかに変わる / 検査2=ペース・スピード指数の3列
"""
import argparse, json, multiprocessing as mp, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")); D = os.path.join(root, "functions/scrape/raceData"); K = ["race_id", "horse_number"]
RES = ["rank", "time", "margin", "corner_passing", "last_3f", "prize", "odds", "popularity"]


def rows(r, shuffle):
    x = json.load(open(os.path.join(D, r + ".json"))); i = x["race_info"]; h = x["horses"]; pc = i.get("pace") or {}
    if shuffle:
        g = np.random.default_rng(int(r) % 2**32).permutation(len(h)); h = [{**p, **{k: h[j].get(k) for k in RES}} for p, j in zip(h, g)]
        h.sort(key=lambda z: z["rank"] if isinstance(z["rank"], int) else 99)             # 実ファイルと同じ着順の並びにする
    b = {**{k: i.get(k) for k in ("track_type", "direction", "distance", "weather", "track_condition")}, "race_id": r, "race_first_3f": pc.get("first_3f"), "race_last_3f": pc.get("last_3f")}
    return [{**p, **b} for p in h]


def combo5(d):
    from analytical_aI.analysis import build_extra_f as F, build_extra_jra_c5 as C
    d = d.copy()
    for c in ("race_id", "horse_id", "trainer_id"): d[c] = d[c].astype(str)
    d["horse_number"] = d["horse_number"].astype(int); d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True); x = d.assign(jockey_id="0", owner_id="0")
    d[C.R2.COLS] = C.R2.compute(x)[C.R2.COLS].values; d[C.JT.TCOLS] = C.JT.compute(x)[1][C.JT.TCOLS].values; d[F.COLS] = F.compute(x)[F.COLS].values
    x["venue_code"] = x["race_id"].str[4:6]; x["venue"] = x["venue_code"]; x["lg"] = 1; x["_o"] = np.arange(len(x)); q = x.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True)
    o = C.D.compute(q); o["_o"] = q["_o"].values; cs = C.SETS["M"] + C.SETS["A"]; d[cs] = o.sort_values("_o")[cs].values; return d


def run(j):
    from analytical_aI.data.preprocessor import preprocess_data
    start, end, day = j; dt = json.load(open(os.path.join(root, "data/race_dates.json")))
    rs = sorted(r for r in (f[:-5] for f in os.listdir(D) if f.endswith(".json")) if int(r[4:6]) > 10 and r[4:6] != "65" and start <= str(dt.get(r, "0")) <= end)
    return combo5(preprocess_data([y for r in rs for y in rows(r, str(dt[r]) == day)])[0])


def cmp(x, y, F, name):
    m = x[K + F].merge(y[K + F], on=K, suffixes=("", "_y"), validate="1:1"); print(name, "行", len(x), "突合", len(m), "列", len(F))
    for f in F:
        u, v = m[f], m[f + "_y"]
        if u.dtype.kind not in "ifb": bad, sz, na = (u.astype(str) != v.astype(str)).mean(), np.nan, 0.0
        else: na = (u.isna() != v.isna()).mean(); u, v = u.astype(float), v.astype(float); bad = (~np.isclose(u, v, atol=1e-9, equal_nan=True)).mean(); sz = (u - v).abs().mean() / u.std()
        if bad > 0: print(f"  {f} 違う割合 {bad:.4f} 平均差/SD {sz:.5f} 欠損の違い {na:.4f}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--start", default="20241101"); ap.add_argument("--day", default="20250515"); ap.add_argument("--later", default="20250901"); a = ap.parse_args()
    from analytical_aI.analysis import build_extra_jra_c5 as C
    from analytical_aI.analysis.eval_nar_extra import B1
    from analytical_aI.data.preprocessor import FEATURE_COLS
    F = [f for f in dict.fromkeys(FEATURE_COLS + B1 + sum(C.SETS.values(), [])) if f not in ("avg_odds", "popularity_change")]
    with mp.get_context("spawn").Pool(3) as p: b, s, l = p.map(run, [(a.start, a.day, ""), (a.start, a.day, a.day), (a.start, a.later, "")], chunksize=1)
    t = pd.Timestamp(a.day); x, y = b[b["date"] == t], s[s["date"] == t]; w = x.merge(y, on=K, suffixes=("", "_y")); ch = (w["rank"] != w["rank_y"]).mean(); print("着順が変わった行", round(float(ch), 3)); assert ch > 0.5, "入れ替えが効いていない"
    cmp(x, y, F, "検査1 当日の結果の入れ替え:"); cmp(b, l[l["date"] <= t], F, "検査2 先のデータの追加:")


if __name__ == "__main__":
    main()
