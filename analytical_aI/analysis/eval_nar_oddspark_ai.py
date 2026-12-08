"""NAR T-0土台で、オッズパークAI予想の印(OS_AI束6列)を基準Pに足して、純貢献を3窓で1回だけ判定する。
使い方:
  .venv/bin/python3 -m analytical_aI.analysis.eval_nar_oddspark_ai --check          # 被覆の関門だけ確認(学習しない)
  nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_oddspark_ai [--seeds 5] [--seed0 100] [--tag nar_oddspark] > logs/nohup_nar_oddspark_ai.out 2>&1 &
  事前登録: memos/prereg_oddspark_ai.md(窓・列・判定・関門は、そこで固定。変えない)。
  入力: data/oddspark_ai.pkl(functions/scrape/parse_oddspark_ai.py の出力)。
列: osai_hit/ana/rec/last(◎=6,〇=5,▲=4,△=3,×=2,注=1。AIページがあるレースで印なし=0、ページが無いレース=NaN)、osai_mean、osai_nmark。
差は「AIページがあるテストレース」だけで、勝ち馬log p(候補−基準)を取る。判定: プール平均>=+0.0005 かつ99%CI下限>0 かつ3窓中2窓以上で正。
別seedでの再現確認は --seed0 200 --tag nar_oddspark_s200(ACCEPTのときだけ、1回)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp

WINS = [("2025-10-19", "2026-02-01"), ("2026-02-01", "2026-06-01"), ("2026-06-01", "2100-01-01")]
SCORE = {"◎": 6, "〇": 5, "○": 5, "▲": 4, "△": 3, "×": 2, "注": 1}
MODELS = ["hit", "ana", "rec", "last"]
AI_COLS = [f"osai_{m}" for m in MODELS] + ["osai_mean", "osai_nmark"]


def add_ai(df):
    ai = pd.read_pickle(os.path.join(root, "data/oddspark_ai.pkl"))
    ai = ai[ai["race_id"].notna()].copy()
    ai["horse_number"] = ai["umaban_proj"].astype(int)
    for m in MODELS:
        ai[f"osai_{m}"] = ai[f"mk_{m}"].map(SCORE).fillna(0).astype(float)
    ai = ai.drop_duplicates(["race_id", "horse_number"])
    df["race_id"] = df["race_id"].astype(str)
    m = df[["race_id", "horse_number"]].merge(ai[["race_id", "horse_number"] + [f"osai_{k}" for k in MODELS]], on=["race_id", "horse_number"], how="left")
    assert len(m) == len(df)
    has = df["race_id"].isin(set(ai["race_id"])).values        # AIページがあるレース
    for k in MODELS:
        v = m[f"osai_{k}"].values.astype(float)
        v = np.where(has & np.isnan(v), 0.0, v)                 # ページがあるレースで、行が付かない馬=印なし(0)
        df[f"osai_{k}"] = np.where(has, v, np.nan)
    sc = df[[f"osai_{k}" for k in MODELS]]
    df["osai_mean"] = sc.mean(axis=1, skipna=False)
    df["osai_nmark"] = np.where(has, (sc > 0).sum(axis=1), np.nan)
    df["has_ai"] = has
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--seed0", type=int, default=100)
    ap.add_argument("--workers", type=int, default=6); ap.add_argument("--tag", default="nar_oddspark"); ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    df = add_ai(df)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    # 関門(事前登録 追記1): 各テスト窓で、「AIが対応する場」のT-0レースのうち、AIページがあるレースの割合 >= 90%
    #   (AIが対応する場 = oddspark_ai.pkl で race_id が付いた行がある場コード。門別・南関東・ばんえいはAIページが無い=対象外)
    ai_v = set(pd.read_pickle(os.path.join(root, "data/oddspark_ai.pkl")).dropna(subset=["race_id"])["race_id"].str[4:6])
    d["ai_venue"] = d["race_id"].astype(str).str[4:6].isin(ai_v)
    print("AIが対応する場:", sorted(ai_v), flush=True)
    bad = []
    for i, (s0, e0) in enumerate(WINS):
        te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        tr = d[d["date"] < pd.Timestamp(s0)]
        te, tr = te[te["ai_venue"]], tr[tr["ai_venue"]]
        r = te.groupby("race_id")["has_ai"].first()
        rt = tr[tr["date"] >= pd.Timestamp("2024-12-01")].groupby("race_id")["has_ai"].first()
        print(f"窓{i}[{s0},{e0}) テストT-0レース {len(r)} AIあり {int(r.sum())} ({r.mean():.3f}) / 学習のうち2024-12以降のT-0レース {len(rt)} AIあり {int(rt.sum())}", flush=True)
        if r.mean() < 0.90:
            bad.append((i, float(r.mean())))
    if bad:
        print("関門NG(被覆<90%)。評価しない:", bad, flush=True); sys.exit(3)
    if a.check:
        return
    seeds = [a.seed0 + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, "runs", a.tag); os.makedirs(out, exist_ok=True)
    diffs, per, ns = [], [], []
    for i, (s0, e0) in enumerate(WINS):
        tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        res = {}
        for tag, feats in (("base", base), ("OS_AI", base + AI_COLS)):
            f = os.path.join(out, f"{tag}_w{i}.pkl")
            if os.path.exists(f):
                res[tag] = pd.read_pickle(f)
            else:
                res[tag] = P.fit_predict(tr, te, feats, seeds, a.workers, "odds_pre"); res[tag].to_pickle(f)
        ai_races = set(te.loc[te["has_ai"], "race_id"])
        x = (winner_logp(res["OS_AI"]) - winner_logp(res["base"])).dropna()
        x = x[x.index.isin(ai_races)]
        diffs.append(x.values); per.append(float(x.mean())); ns.append(len(x))
        print(f"  窓{i} done: AIありレース {len(x)} 差 {per[-1]:+.5f} (train {len(tr)}, test {len(te)})", flush=True)
    allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
    m, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 2
    print(f"OS_AI: 追加{AI_COLS}\n  プール差 {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} (レース数 {ns}) 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
    json.dump({"cols": AI_COLS, "mean": m, "lo": lo, "hi": hi, "per_window": per, "n_races": ns, "seeds": seeds, "accept": bool(ok)},
              open(os.path.join(out, "result_OS_AI.json"), "w"), ensure_ascii=False)


if __name__ == "__main__":
    main()
