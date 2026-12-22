"""NAR T-0土台に、data/cache/extra_<名前>.pkl の列の束を足して、純貢献を4窓WFで判定する(eval_nar_g1の汎用版)。
使い方: python -m analytical_aI.analysis.eval_nar_extra --extra rating --cols rt rt_rel ... --out runs/nar_rt_s100 [--with-b1] [--seed-base 100] [--workers 4]
  基準P=FEATURE_COLS(28個)からP.DROPを除いたもの。--with-b1 なら、基準・候補の両方にB1(10列)を足す。基準は --out/base_w*.pkl に作る。
  判定はeval_nar_screenと同じ(プール差>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS, check_window, winner_logp
B1 = ["days_since_last_race", "days_since_last_race_relative", "prev_speed_index_expanding", "prev_speed_index_expanding_relative",
      "class_uplift", "horse_quality_win_rate", "horse_avg_race_level", "horse_quality_win_rate_relative", "jockey_changed", "jockey_change_upgrade"]

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--extra", required=True); ap.add_argument("--cols", nargs="+", required=True)
    ap.add_argument("--out", required=True); ap.add_argument("--with-b1", action="store_true"); ap.add_argument("--seeds", type=int, default=5)
    ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    ex = pd.read_pickle(os.path.join(root, f"data/cache/extra_{a.extra}.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    m = key.merge(ex[["race_id", "horse_number"] + a.cols], on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
    for c in a.cols: df[c] = m[c].values
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP] + (B1 if a.with_b1 else [])
    base = [f for f in dict.fromkeys(base) if f not in a.cols]   # 20261212: 束Rが基準に入ったため、検定対象の列は基準から除く
    print("被覆(NAR行): " + ", ".join(f"{c}={d[c].notna().mean():.3f}" for c in a.cols), flush=True)
    seeds = [a.seed_base + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)
    b, c, ns = [], [], []
    for i, (s0, e0) in enumerate(WINS):
        tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        fb = os.path.join(out, f"base_w{i}.pkl"); fc = os.path.join(out, f"cand_w{i}.pkl")
        bb = pd.read_pickle(fb) if os.path.exists(fb) else P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre")
        if not os.path.exists(fb): bb.to_pickle(fb)
        cc = pd.read_pickle(fc) if os.path.exists(fc) else P.fit_predict(tr, te, base + a.cols, seeds, a.workers, "odds_pre")
        if not os.path.exists(fc): cc.to_pickle(fc)
        check_window(bb, s0, e0, fb); check_window(cc, s0, e0, fc)
        b.append(bb); c.append(cc); print(f"  窓{i} done (train {len(tr)}, test {len(te)})", flush=True)
    diffs, per = [], []
    for rb, rc in zip(b, c):
        x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
    allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
    m_, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    ok = m_ >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
    print(f"追加{a.cols} (基準{'P+B1' if a.with_b1 else 'P'})\n  プール差 {m_:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
    json.dump({"cols": a.cols, "with_b1": a.with_b1, "mean": m_, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, "result.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
