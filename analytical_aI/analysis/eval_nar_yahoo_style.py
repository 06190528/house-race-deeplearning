"""NAR T-0土台に、Yahoo競馬NARのAI予想の脚質(4マス: 逃げ/先行/差し/追込、強◀=1.0・弱◁=0.5)の束Y6を足して、純貢献を3窓WFで判定する。
使い方:
  .venv/bin/python3 -m analytical_aI.analysis.eval_nar_yahoo_style --check                       # 被覆の関門だけ(学習しない)
  python -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_nar_yahoo_style --seeds 5 --seed-base 100 --workers 4 --out runs/nar_yahoo_s100   # Windows(wx_yahoo1.cmd)
  事前登録: memos/prereg_yahoo_nar_style.md(窓・列・判定・関門は、そこで固定。変えない)。入力: data/yahoo_nar_style.pkl(functions/scrape/parse_yahoo_nar_predict.py の出力)。
列(Y6): ys_n,ys_s,ys_d,ys_o(各マス) / ys_pos(強度重みつき平均位置1..4) / ys_rel(ys_pos-そのレースの印あり馬の平均)。印なしの馬・ページが無いレースは全てNaN。
Q1: 基準P vs 基準P+Y6(判定する) / Q2: 基準P+B1 vs 基準P+B1+Y6(報告)。差は「Yahooの脚質ページがあるテストレース」だけで、勝ち馬log p(候補-基準)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp

WINS = [("2026-05-01", "2026-07-15"), ("2026-07-15", "2026-09-15"), ("2026-09-15", "2100-01-01")]
Y6 = ["ys_n", "ys_s", "ys_d", "ys_o", "ys_pos", "ys_rel"]
B1 = ["days_since_last_race", "days_since_last_race_relative", "prev_speed_index_expanding", "prev_speed_index_expanding_relative",
      "class_uplift", "horse_quality_win_rate", "horse_avg_race_level", "horse_quality_win_rate_relative", "jockey_changed", "jockey_change_upgrade"]

def add_yahoo(df):
    y = pd.read_pickle(os.path.join(root, "data/yahoo_nar_style.pkl")); y = y[y["race_id"].notna() & y["has_mark"]].copy()
    y["horse_number"] = y["horse_number"].astype(int); y = y.drop_duplicates(["race_id", "horse_number"])
    W = y[["sq1", "sq2", "sq3", "sq4"]].values; pos = (W * np.arange(1, 5)).sum(1) / W.sum(1)
    y["ys_pos"] = pos; y["ys_rel"] = y["ys_pos"] - y.groupby("race_id")["ys_pos"].transform("mean")
    y = y.rename(columns={"sq1": "ys_n", "sq2": "ys_s", "sq3": "ys_d", "sq4": "ys_o"})
    df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int)
    m = df[["race_id", "horse_number"]].merge(y[["race_id", "horse_number"] + Y6], on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
    for c in Y6: df[c] = m[c].values
    df["has_y"] = df["race_id"].isin(set(y["race_id"])).values
    return df

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--out", default="runs/nar_yahoo_s100"); ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    df = add_yahoo(df)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    bad = []
    for i, (s0, e0) in enumerate(WINS):
        te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]; tr = d[d["date"] < pd.Timestamp(s0)]
        r = te.groupby("race_id")["has_y"].first(); rt = tr[tr["date"] >= pd.Timestamp("2026-01-01")].groupby("race_id")["has_y"].first()
        hm = te.loc[te["has_y"], Y6[:4]].notna().all(axis=1).mean()
        print(f"窓{i}[{s0},{e0}) テストT-0レース {len(r)} Yahooあり {int(r.sum())} ({r.mean():.3f}) 印あり馬(あるレース内) {hm:.3f} / 学習の2026以降T-0レース {len(rt)} Yahooあり {int(rt.sum())}", flush=True)
        if r.mean() < 0.90: bad.append((i, float(r.mean())))
    if bad: print("関門NG(被覆<90%)。評価しない:", bad, flush=True); sys.exit(3)
    if a.check: return
    seeds = [a.seed_base + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)
    for q, extra in (("Q1", []), ("Q2", B1)):
        diffs, per, ns = [], [], []
        for i, (s0, e0) in enumerate(WINS):
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            res = {}
            for tag, feats in (("base", base + extra), ("cand", base + extra + Y6)):
                f = os.path.join(out, f"{q}_{tag}_w{i}.pkl")
                if os.path.exists(f): res[tag] = pd.read_pickle(f)
                else: res[tag] = P.fit_predict(tr, te, feats, seeds, a.workers, "odds_pre"); res[tag].to_pickle(f)
            ys = set(te.loc[te["has_y"], "race_id"])
            x = (winner_logp(res["cand"]) - winner_logp(res["base"])).dropna(); x = x[x.index.isin(ys)]
            diffs.append(x.values); per.append(float(x.mean())); ns.append(len(x))
            print(f"  [{q}] 窓{i} done: Yahooありレース {len(x)} 差 {per[-1]:+.5f} (train {len(tr)}, test {len(te)})", flush=True)
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 2
        print(f"{q}: 追加{Y6}\n  プール差 {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} (レース数 {ns}) 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        json.dump({"q": q, "cols": Y6, "mean": m, "lo": lo, "hi": hi, "per_window": per, "n_races": ns, "seeds": seeds, "accept": bool(ok)}, open(os.path.join(out, f"result_{q}.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
