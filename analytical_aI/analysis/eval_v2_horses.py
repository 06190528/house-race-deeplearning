"""基準モデル(resid, ホールドアウト)を eval_v2 と同じ設定で再学習し、馬ごとの予測確率を保存する。
賭けルール緩和の探索分析用(採否の根拠にしない)。使い方:
  python -m analytical_aI.analysis.eval_v2_horses --out runs/final_base_horses.pkl [--seeds 10 --seed-base 100]
"""
import argparse, os, sys
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True)
    ap.add_argument("--seeds", type=int, default=10); ap.add_argument("--seed-base", type=int, default=100)
    ap.add_argument("--objective", default="resid"); ap.add_argument("--split", default=None, help="YYYY-MM-DD。学習<split、テスト>=split(省略時はHOLDOUT_START)"); a = ap.parse_args()
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    feats = [f for f in FEATURE_COLS if f in df.columns]
    seeds = [a.seed_base + i for i in range(a.seeds)]
    split = pd.Timestamp(a.split) if a.split else E.HOLDOUT_START
    train = df[df["date"] < split]; t, v = E._split_train_val(train)
    v = v.reset_index(drop=True); test = df[df["date"] >= split].reset_index(drop=True)
    with ThreadPoolExecutor(max_workers=10) as ex:
        models = [f.result() for f in [ex.submit(E._fit_one, t, v, feats, s, a.objective) for s in seeds]]
    _, vst = E._race_index(v); a_t = E._fit_temperature(E._avg_score(models, v, feats), v, vst)
    sc = E._avg_score(models, test, feats)
    _, st = E._race_index(test); n = len(test)
    pm = E._softmax(a_t * sc, st, n)
    inv = 1.0 / test["odds"].values.astype(float)
    pk = inv / np.repeat(np.add.reduceat(inv, st), np.diff(np.r_[st, n]))
    valid, _ = E._winner_stats(test, st)
    rv = np.repeat(valid, np.diff(np.r_[st, n]))
    out = pd.DataFrame({"race_id": test["race_id"], "date": test["date"], "odds": test["odds"].astype(float),
                        "win": (test["label"].values == 3), "pm": pm, "pk": pk})[rv]
    out.to_pickle(a.out); print("保存", a.out, len(out), "T_scale", a_t)

if __name__ == "__main__":
    main()
