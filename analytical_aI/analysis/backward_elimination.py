"""
SHAP下位特徴量の backward elimination（逐次削除）

NDCG@3 で高速評価しながら、削除してもスコアが落ちない特徴量を特定する。
track_type は過去に削除で大幅悪化した実績があるため最後に個別検証。

使い方:
  .venv/bin/python3 -u -m analytical_aI.analysis.backward_elimination
"""
import sys
import os
import numpy as np
import pandas as pd
import lightgbm as lgb
from lightgbm.callback import early_stopping, log_evaluation
from concurrent.futures import ThreadPoolExecutor, as_completed

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.config.hyperparams import BEST_HP
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS
from analytical_aI.data.chrono import chrono_races

# SHAP下位9特徴量（rank 18〜26）、track_typeは最後
REMOVAL_CANDIDATES = [
    "sex",                                  # rank 18, SHAP 1.5%
    "weight_change",                        # rank 19, SHAP 1.4%
    "sire_win_rate_expanding",              # rank 20, SHAP 1.3%
    "rank_trend_5",                         # rank 21, SHAP 1.3%
    "horse_fast_pace_rank_ratio",           # rank 22, SHAP 1.1%
    "horse_track_condition_win_rate",       # rank 23, SHAP 1.1%
    "horse_track_condition_win_rate_relative",  # rank 24, SHAP 0.9%
    "horse_crowded_front_rank_ratio",       # rank 25, SHAP 0.3%
    "track_type",                           # rank 26, SHAP 0.2% ← 最後に慎重検証
]

N_SEEDS = 5          # 高速評価用（最終確認は evaluate.py で 20 seeds）
DROP_THRESHOLD = -0.002  # NDCG@3 がこれ以上下がれば「削除不可」


def ndcg_at_k(labels, scores, k=3):
    if len(labels) == 0:
        return 0.0
    idx = np.argsort(scores)[::-1]
    sl = labels[idx]
    dcg  = sum((2.0**float(l)-1)/np.log2(i+2) for i, l in enumerate(sl[:k]))
    ideal = np.sort(labels)[::-1]
    idcg = sum((2.0**float(l)-1)/np.log2(i+2) for i, l in enumerate(ideal[:k]))
    return dcg/idcg if idcg > 0 else 0.0


def eval_features(train_df, unseen_df, features, seed):
    unique_races = chrono_races(train_df)
    split_idx = int(len(unique_races) * 0.8)
    t_df = train_df[train_df["race_id"].isin(set(unique_races[:split_idx]))].copy()
    v_df = train_df[train_df["race_id"].isin(set(unique_races[split_idx:]))].copy()

    cat_f = [f for f in CAT_COLS if f in features]
    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        **BEST_HP,
    )
    model.fit(
        t_df[features], t_df["label"],
        group=t_df.groupby("race_id", sort=False).size().tolist(),
        eval_set=[(v_df[features], v_df["label"])],
        eval_group=[v_df.groupby("race_id", sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=cat_f if cat_f else "auto",
        callbacks=[early_stopping(50), log_evaluation(-1)],
    )
    df = unseen_df.copy()
    df["score"] = model.predict(df[features])
    scores = [ndcg_at_k(g["label"].values, g["score"].values)
              for _, g in df.groupby("race_id")]
    return float(np.mean(scores))


def evaluate(train_df, unseen_df, features, n_seeds, label=""):
    seeds = [42 + i for i in range(n_seeds)]
    with ThreadPoolExecutor(max_workers=n_seeds) as ex:
        futs = {ex.submit(eval_features, train_df, unseen_df, features, s): s for s in seeds}
        results = [f.result() for f in as_completed(futs)]
    mean, std = float(np.mean(results)), float(np.std(results))
    tag = f"  [{label}]" if label else ""
    print(f"  NDCG@3: {mean:.6f} ± {std:.6f}{tag}", flush=True)
    return mean, std


def main():
    print("データ読み込み中...", flush=True)
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"  特徴量: {len(features)}個 / {N_SEEDS} seeds で評価\n", flush=True)

    # ベースライン（全26特徴量）
    print(f"【ベースライン】全{len(features)}特徴量", flush=True)
    base_mean, base_std = evaluate(train_df, unseen_df, features, N_SEEDS, "baseline")

    results = []
    safe_to_remove = []

    print(f"\n{'='*60}", flush=True)
    print("【各候補を1個ずつ削除して NDCG@3 変化を確認】", flush=True)
    print(f"  削除不可の閾値: ΔNDCG < {DROP_THRESHOLD}", flush=True)
    print(f"{'='*60}", flush=True)

    for feat in REMOVAL_CANDIDATES:
        if feat not in features:
            print(f"\n  {feat}: データに存在しないためスキップ", flush=True)
            continue

        reduced = [f for f in features if f != feat]
        print(f"\n  削除候補: {feat}（残り{len(reduced)}個）", flush=True)
        mean, std = evaluate(train_df, unseen_df, reduced, N_SEEDS)
        delta = mean - base_mean
        verdict = "✅ 削除OK" if delta >= DROP_THRESHOLD else "❌ 削除不可"
        print(f"  Δ = {delta:+.6f}  →  {verdict}", flush=True)

        results.append({
            "feature": feat,
            "ndcg_without": mean,
            "delta": delta,
            "verdict": verdict,
        })
        if delta >= DROP_THRESHOLD:
            safe_to_remove.append(feat)

    # 安全に削除できるものをまとめて外した場合の確認
    print(f"\n{'='*60}", flush=True)
    print("【削除OKをまとめて除外した場合】", flush=True)
    if safe_to_remove:
        combined = [f for f in features if f not in safe_to_remove]
        print(f"  削除: {safe_to_remove}", flush=True)
        print(f"  残り: {len(combined)}特徴量", flush=True)
        c_mean, c_std = evaluate(train_df, unseen_df, combined, N_SEEDS, "combined")
        delta_combined = c_mean - base_mean
        print(f"  Δ = {delta_combined:+.6f}", flush=True)
    else:
        print("  削除OKの特徴量なし", flush=True)

    # サマリー
    print(f"\n{'='*60}", flush=True)
    print("【結果サマリー】", flush=True)
    print(f"  ベースライン NDCG@3: {base_mean:.6f}", flush=True)
    print(f"  {'特徴量':<45} {'ΔNDCG':>10}  判定", flush=True)
    print(f"  {'-'*65}", flush=True)
    for r in results:
        print(f"  {r['feature']:<45} {r['delta']:>+10.6f}  {r['verdict']}", flush=True)

    print(f"\n  削除OK: {safe_to_remove}", flush=True)
    print(f"  削除不可: {[r['feature'] for r in results if '❌' in r['verdict']]}", flush=True)
    print(f"\n次のステップ: 削除OKの特徴量を外して evaluate.py（20 seeds）で最終ROI確認", flush=True)


if __name__ == "__main__":
    main()
