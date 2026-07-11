"""
SHAP 特徴量精査

LGBMRanker を1回学習し、unseen データで SHAP 値を計算。
特徴量の重要度ランキングと効き方を出力する。

使い方:
  .venv/bin/python3 -m analytical_aI.analysis.shap_analysis
"""
import sys
import os
import numpy as np
import pandas as pd
import lightgbm as lgb
import shap
from lightgbm.callback import early_stopping, log_evaluation

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS


def main(seed: int = 42):
    print("データ読み込み中...", flush=True)
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"  学習: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース", flush=True)
    print(f"  特徴量: {len(features)} 個", flush=True)

    # 学習/検証分割
    unique_races = sorted(train_df["race_id"].unique())
    split_idx = int(len(unique_races) * 0.8)
    t_df = train_df[train_df["race_id"].isin(set(unique_races[:split_idx]))].copy()
    v_df = train_df[train_df["race_id"].isin(set(unique_races[split_idx:]))].copy()

    print("\nモデル学習中...", flush=True)
    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=-1,
        num_leaves=125, learning_rate=0.013253, min_child_samples=45,
        feature_fraction=0.5523, bagging_fraction=0.6721, bagging_freq=5,
        lambda_l1=0.5521, lambda_l2=0.4723,
    )
    model.fit(
        t_df[features], t_df["label"],
        group=t_df.groupby("race_id", sort=False).size().tolist(),
        eval_set=[(v_df[features], v_df["label"])],
        eval_group=[v_df.groupby("race_id", sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=[f for f in CAT_COLS if f in features] or "auto",
        callbacks=[early_stopping(50), log_evaluation(50)],
    )
    print(f"  best_iteration: {model.best_iteration_}", flush=True)

    # SHAP 計算
    print("\nSHAP 計算中...", flush=True)
    X_unseen = unseen_df[features].copy()
    explainer = shap.TreeExplainer(model)
    shap_values = explainer(X_unseen)

    # 特徴量重要度（mean |SHAP|）
    mean_abs_shap = np.abs(shap_values.values).mean(axis=0)
    importance_df = pd.DataFrame({
        "feature": features,
        "mean_abs_shap": mean_abs_shap,
        "lgbm_gain": model.feature_importances_,
    }).sort_values("mean_abs_shap", ascending=False).reset_index(drop=True)
    importance_df["rank"] = importance_df.index + 1
    importance_df["shap_pct"] = importance_df["mean_abs_shap"] / importance_df["mean_abs_shap"].sum() * 100
    importance_df["shap_cum_pct"] = importance_df["shap_pct"].cumsum()

    print("\n" + "="*70)
    print("【SHAP 特徴量重要度ランキング】")
    print("="*70)
    print(f"{'rank':>4}  {'特徴量':<42}  {'SHAP':>8}  {'寄与%':>6}  {'累積%':>6}")
    print("-"*70)
    for _, row in importance_df.iterrows():
        marker = " ◀ 累積80%" if abs(row["shap_cum_pct"] - 80) < row["shap_pct"] else ""
        print(f"{row['rank']:>4}  {row['feature']:<42}  {row['mean_abs_shap']:>8.4f}  "
              f"{row['shap_pct']:>5.1f}%  {row['shap_cum_pct']:>5.1f}%{marker}", flush=True)

    # 効き方（各特徴量の SHAP 値の符号と特徴量値の相関）
    print("\n" + "="*70)
    print("【各特徴量の効き方（上位10個）】")
    print("  '+高' = 値が高いほどスコア上昇、'-高' = 値が高いほどスコア下降")
    print("="*70)
    for _, row in importance_df.head(10).iterrows():
        feat = row["feature"]
        feat_vals = X_unseen[feat].values
        shap_vals = shap_values.values[:, features.index(feat)]
        corr = np.corrcoef(feat_vals, shap_vals)[0, 1] if np.std(feat_vals) > 0 else 0
        direction = "+高" if corr > 0.1 else ("-高" if corr < -0.1 else "非線形")
        print(f"  {row['rank']:>2}. {feat:<42} → {direction}（相関 r={corr:+.2f}）", flush=True)

    # 累積80%・90%のカットオフ
    top80 = importance_df[importance_df["shap_cum_pct"] <= 80]
    top90 = importance_df[importance_df["shap_cum_pct"] <= 90]
    print(f"\n累積80%: 上位 {len(top80)+1} 特徴量で説明")
    print(f"累積90%: 上位 {len(top90)+1} 特徴量で説明")
    print(f"残り {len(features) - len(top90) - 1} 特徴量が下位10%のSHAPしか持っていない")

    # CSV 保存
    out_path = os.path.join(project_root, "logs", "shap_importance.csv")
    importance_df.to_csv(out_path, index=False)
    print(f"\nCSV保存: {out_path}", flush=True)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    main(args.seed)
