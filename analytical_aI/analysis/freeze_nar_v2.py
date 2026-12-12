"""NAR前向き検証 v2 のモデルを固定して保存する(P+B1 と P+B1+束R の2モデル×5seed)。評価対象は固定日(2026-12-12)より後=2026-12-13以降のNARレースだけ。v1は触らない。
使い方(固定時に1回だけ): .venv/bin/python3 -m analytical_aI.analysis.freeze_nar_v2
  学習: 固定日(2026-12-12)までの全NARレース(最後のclockオッズが全頭にあるもの)、seed100-104、HPはBEST_HP。
  出力: models/nar_v2/{base,b1}/seed{S}.txt(LightGBMのBooster)と meta.json(特徴量・温度a・学習範囲・sha256・コード版)。
  再現・予測は analytical_aI/analysis/predict_nar_v1.py(同じ関数で、固定時の予測と完全一致を検証する)。
  既にmodels/nar_v2/meta.jsonがあれば上書きしない(固定の取り消しは新しい版として作る)。
"""
import hashlib, json, os, subprocess, sys
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis import predict_nar_v1 as PR
from analytical_aI.data.rating_features import R_COLS

OUT = os.path.join(root, "models/nar_v2")


def main():
    if os.path.exists(os.path.join(OUT, "meta.json")):
        sys.exit("models/nar_v2/meta.json が既にある。固定済みなので上書きしない。")
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP and f not in R_COLS]
    feats = {"b1": base + PR.B1_COLS, "b1r": base + PR.B1_COLS + R_COLS}
    seeds = [100 + i for i in range(5)]
    tr = d.copy(); tr["odds"] = tr["odds_pre"]
    t, v = E._split_train_val(tr); v = v.reset_index(drop=True)
    meta = {"frozen_on": "2026-12-12", "train_races": int(tr.race_id.nunique()), "train_date_min": str(tr.date.min().date()),
            "train_date_max": str(tr.date.max().date()), "seeds": seeds, "odds_col": "最後のclock時点の単勝オッズ(odds_pre)",
            "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(), "variants": {}}
    for name, fs in feats.items():
        os.makedirs(os.path.join(OUT, name), exist_ok=True)
        with ThreadPoolExecutor(max_workers=5) as ex:
            models = [f.result() for f in [ex.submit(E._fit_one, t, v, fs, s, "resid") for s in seeds]]
        _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, fs), v, vst)
        files = {}
        for s, m in zip(seeds, models):
            p = os.path.join(OUT, name, f"seed{s}.txt"); m.m.booster_.save_model(p)
            files[os.path.basename(p)] = hashlib.sha256(open(p, "rb").read()).hexdigest()
        meta["variants"][name] = {"features": fs, "temperature": a, "files": files, "best_iters": [int(m.m.booster_.current_iteration()) for m in models]}
        # 固定時のメモリ上モデルの予測と、保存ファイルから読み直した予測が完全一致することを確認する
        te = d.tail(5000).sort_values(["date", "race_id"], kind="stable").reset_index(drop=True); te["odds"] = te["odds_pre"]
        _, st = E._race_index(te)
        p_mem = E._softmax(a * E._avg_score(models, te, fs), st, len(te))
        p_new = PR._predict(te, name, OUT, fs, a)
        err = float(np.abs(p_mem - p_new).max()); print(f"[{name}] 温度a={a:.4f} 保存→読込の予測の最大差 {err:.2e}", flush=True)
        assert err < 1e-9, "保存したモデルの予測が一致しない"
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), ensure_ascii=False, indent=1)
    print("saved", OUT)


if __name__ == "__main__":
    main()
