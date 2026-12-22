"""NAR T-0土台に、JRAのG1束(クラス4列+距離帯4列。日次除外版)を足して、純貢献を4窓WFで判定する(eval_nar_weatherの派生)。
使い方: python -m analytical_aI.analysis.eval_nar_g1 [--seeds 5] [--seed-base 100] --out runs/nar_g1_s100 [--bundles CLS DIST G1]
  基準P=FEATURE_COLS(28個。暦を含む)からP.DROPを除いたもの。基準は --out/base_w*.pkl に作る。
  束: CLS=クラス4列(前処理済み) / DIST=騎手・調教師×距離帯4列(extra_distcond.pkl) / G1=CLS+DIST。
  判定はeval_nar_screenと同じ(プール差>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp

CLS = ["race_grade", "class_uplift", "horse_avg_race_level", "horse_quality_win_rate"]
DIST = ["jd_win", "jd_win_rel", "td_win", "td_win_rel"]
SIRE = ["sire_track_condition_win_rate", "sire_track_condition_win_rate_relative", "sire_distance_shorten_win_rate", "sire_distance_shorten_win_rate_relative", "sire_course_win_rate", "sire_course_win_rate_relative", "sire_track_type_win_rate", "sire_track_type_win_rate_relative"]   # 父×馬場状態・父×距離短縮・父×コース・父×トラック種別(前処理済み、日次除外済み)
BUNDLES = {"SIRE": ("", SIRE), "CLS": ("", CLS), "DIST": ("distcond", DIST), "G1": ("distcond", CLS + DIST)}

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--bundles", nargs="+", default=["G1"])
    ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--out", default="runs/nar_g1_s100")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_distcond.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    m = key.merge(ex[["race_id", "horse_number"] + DIST], on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
    for c in DIST: df[c] = m[c].values
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]   # 現行28個(暦を含む)
    seeds = [a.seed_base + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)   # runs/nar_screen は他のセッションの基準(今のデータとレース集合が2件ずれていた)なので使わず、基準も自分で取り直す
    for bn in a.bundles:
        cols = BUNDLES[bn][1]
        print(f"[{bn}] 被覆(NAR行): " + ", ".join(f"{c}={d[c].notna().mean():.3f}" for c in cols), flush=True)
        b, c = [], []
        for i, (s0, e0) in enumerate(WINS):
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            fb = os.path.join(out, f"base_w{i}.pkl")
            if os.path.exists(fb):
                bb = pd.read_pickle(fb); miss = set(te["race_id"]) - set(bb["race_id"]); assert set(bb["race_id"]) <= set(te["race_id"]), f"窓{i}: 基準にテストに無いレースがある"; print(f"  窓{i}: 基準が予測しなかったテストのレース {len(miss)}/{te['race_id'].nunique()}", flush=True)   # fit_predict は予測できないレースを落とす(約2件)
            else:
                bb = P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre"); bb.to_pickle(fb)
            b.append(bb)
            fc = os.path.join(out, f"{bn}_w{i}.pkl")
            if os.path.exists(fc): c.append(pd.read_pickle(fc))
            else:
                r = P.fit_predict(tr, te, base + cols, seeds, a.workers, "odds_pre"); r.to_pickle(fc); c.append(r)
            print(f"  窓{i} done (train {len(tr)}, test {len(te)})", flush=True)
        diffs, per = [], []
        for rb, rc in zip(b, c):
            x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m_, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m_ >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
        print(f"{bn}: 追加{cols}\n  プール差 {m_:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        json.dump({"cols": cols, "mean": m_, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, f"result_{bn}.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
