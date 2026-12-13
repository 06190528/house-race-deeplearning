"""固定済みNARモデルを、指定期間のNARレースに当てて、勝ち馬のlog pを比べる(参考の確認。正式な前向きは固定日より後のみ)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.check_nar_v2_period --start 2026-11-27 --end 2026-12-12
  比べるもの: v2 b1r(P+B1+束R) / v2 b1(P+B1) / v1 base(P) / 市場(最後のclockオッズの逆数を正規化)。差はレース単位のブートストラップ(99%CI)。
"""
import argparse, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis import predict_nar_v1 as PR

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--start", required=True); ap.add_argument("--end", required=True); a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False, True)
    te = d[(d["date"] >= pd.Timestamp(a.start)) & (d["date"] <= pd.Timestamp(a.end))].copy()
    te = te.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True); te["odds"] = te["odds_pre"]
    print(f"期間 {a.start}〜{a.end}: {te.race_id.nunique()}レース {len(te)}頭、日別レース数 {te.groupby('date').race_id.nunique().to_dict()}")
    _, st = E._race_index(te)
    te["pm"] = 1.0 / te["odds"]; te["pm"] = te["pm"] / te.groupby("race_id")["pm"].transform("sum")
    res = {}
    for name, md, var in (("v2_b1r", "models/nar_v2", "b1r"), ("v2_b1", "models/nar_v2", "b1"), ("v1_base", "models/nar_v1", "base")):
        te[name] = PR.predict(te, var, os.path.join(root, md))
    win = te[te["rank"] == 1].drop_duplicates("race_id").set_index("race_id")
    lp = {k: np.log(win[k]) for k in ["pm", "v2_b1r", "v2_b1", "v1_base"]}
    rng = np.random.default_rng(7)
    def ci(x):
        x = x.dropna().values; b = np.array([rng.choice(x, len(x)).mean() for _ in range(2000)]); return x.mean(), np.quantile(b, .005), np.quantile(b, .995)
    print(f"勝ち馬のあるレース {len(win)}")
    for k in ["v2_b1r", "v2_b1", "v1_base"]:
        m, lo, hi = ci(lp[k] - lp["pm"]); print(f"  {k} − 市場: {m:+.5f} [{lo:+.5f},{hi:+.5f}]")
    m, lo, hi = ci(lp["v2_b1r"] - lp["v2_b1"]); print(f"  束Rの純増(b1r − b1): {m:+.5f} [{lo:+.5f},{hi:+.5f}]")
    m, lo, hi = ci(lp["v2_b1"] - lp["v1_base"]); print(f"  B1の純増(b1 − base): {m:+.5f} [{lo:+.5f},{hi:+.5f}]")
    top = te.loc[te.groupby("race_id")["v2_b1r"].idxmax()]; print(f"  v2 b1rの最上位が勝った割合 {(top['rank']==1).mean():.3f}(市場の1番人気 {(te.loc[te.groupby('race_id')['pm'].idxmax()]['rank']==1).mean():.3f})")

if __name__ == "__main__":
    main()
