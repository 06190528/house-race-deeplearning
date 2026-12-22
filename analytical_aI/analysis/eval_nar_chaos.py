"""混戦度(レース単位の3列 ch_H, ch_fav, ch_gap)を、採用基準(35個+B1+束O=41列)に足して、純貢献を4窓WFで判定する。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_chaos [--seed-base 100] [--out runs/nar_chaos_s100] [--workers 6] > logs/nohup_nar_chaos.out 2>&1 &
  事前登録: memos/prereg_chaos_feature.md。判定はeval_nar_extraと同じ(差>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正)。
  基準も同じデータ・同じ列で --out/base_w*.pkl に作る(既存のrunsは、データ更新でレース集合がずれているので使わない)。
  出力: --out/cand_w*.pkl, result.json
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp
from analytical_aI.analysis.eval_nar_extra import B1
O_COLS = ["o_d30", "o_d30_rel", "o_d10", "o_d10_rel", "o_d5", "o_d5_rel"]
CH = ["ch_H", "ch_fav", "ch_gap"]

def add_chaos(d):
    g = d.groupby("race_id")["odds_pre"]
    p = (1 / d["odds_pre"]); p = p / p.groupby(d["race_id"]).transform("sum")
    d["ch_H"] = (-(p * np.log(p.clip(1e-9)))).groupby(d["race_id"]).transform("sum")
    d["ch_fav"] = np.log(g.transform("min"))
    s2 = g.transform(lambda s: np.sort(s.values)[1] if len(s) > 1 else np.nan)
    d["ch_gap"] = np.log(s2) - d["ch_fav"]
    return d

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--seed-base", type=int, default=100)
    ap.add_argument("--workers", type=int, default=6); ap.add_argument("--out", default="runs/nar_chaos_s100")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    m = key.merge(ex[["race_id", "horse_number"] + O_COLS], on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
    for c in O_COLS: df[c] = m[c].values
    d = P.build(df, 0, False, True); d["race_id"] = d["race_id"].astype(str); d = add_chaos(d)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP] + B1 + O_COLS
    base = list(dict.fromkeys(base))
    print(f"基準{len(base)}列 + 混戦度{CH}  被覆: " + ", ".join(f"{c}={d[c].notna().mean():.3f}" for c in CH), flush=True)
    seeds = [a.seed_base + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)
    b, c = [], []
    for i, (s0, e0) in enumerate(WINS):
        tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        fb = os.path.join(out, f"base_w{i}.pkl")
        if os.path.exists(fb): bb = pd.read_pickle(fb)
        else: bb = P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre"); bb.to_pickle(fb)
        fc = os.path.join(out, f"cand_w{i}.pkl")
        if os.path.exists(fc): cc = pd.read_pickle(fc)
        else: cc = P.fit_predict(tr, te, base + CH, seeds, a.workers, "odds_pre"); cc.to_pickle(fc)
        b.append(bb); c.append(cc); print(f"  窓{i} done (train {len(tr)}, test {len(te)}, 基準{len(bb)}行/候補{len(cc)}行)", flush=True)
    diffs, per = [], []
    for rb, rc in zip(b, c):
        x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
    allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
    m_, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    ok = m_ >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
    print(f"追加{CH} (基準=束O入り)\n  プール差 {m_:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
    json.dump({"cols": CH, "mean": m_, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, "result.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
