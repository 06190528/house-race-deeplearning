"""
evaluate_swap.py - 特徴量入れ替え検証スクリプト

既存特徴量を改善版に1対1で入れ替えたとき ROI が改善するかを検証する。

アプローチ（ハイパーパラメータノイズを除去）:
  - LGBMRanker のパラメータは evaluate.py と同じ固定値
  - 同じ seed = 同じデータ分割 → データ分散を除去
  - 旧・新それぞれ独立して inner_optuna でしきい値を最適化
  - ΔROI = ROI_新 - ROI_旧 の分布で判断（paired 比較）

使い方:
  python evaluate_swap.py                   # 全4ペアを検証
  python evaluate_swap.py --n-seeds 30
  python evaluate_swap.py --inner-optuna 200
"""

import sys
import os
import argparse
import numpy as np
import lightgbm as lgb
from lightgbm.callback import early_stopping, log_evaluation
from concurrent.futures import ThreadPoolExecutor, as_completed
import optuna

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS

optuna.logging.set_verbosity(optuna.logging.WARNING)

# ---------------------------------------------------------------------------
# 検証ペア定義: (旧特徴量名, 新特徴量名, 説明)
# ---------------------------------------------------------------------------
SWAP_PAIRS = [
    ("prev_prize_median_5", "prev_prize_median_5_log", "A: 賞金中央値 raw → log1p"),
    ("distance_diff",       "distance_diff_ratio",    "B: 距離差 絶対値 → 相対変化率"),
    ("prev_time_diff",      "prev_time_diff_w3",      "C: タイム差 1走 → 3走加重平均"),
    ("prev_rank_ratio",     "prev_rank_ratio_3",      "D: 着順割合 1走 → 3走平均"),
]

LGBM_PARAMS = dict(
    objective="lambdarank", metric="ndcg", boosting_type="gbdt",
    n_estimators=1000, importance_type="gain", n_jobs=1,
    num_leaves=125, learning_rate=0.013253, min_child_samples=45,
    feature_fraction=0.5523, bagging_fraction=0.6721, bagging_freq=5,
    lambda_l1=0.5521, lambda_l2=0.4723,
)


def softmax(x):
    e_x = np.exp(x - np.max(x))
    return e_x / e_x.sum()


def calculate_roi(df, bet_threshold, win_rate_threshold, race_budget=100):
    mask = (df['expected_value'] > bet_threshold) & (df['predicted_win_rate'] > win_rate_threshold)
    value_bets = df[mask].copy()
    if value_bets.empty:
        return 0.0, 0
    prob_sums = value_bets.groupby('race_id')['predicted_win_rate'].transform('sum')
    value_bets['bet_amount'] = race_budget * (value_bets['predicted_win_rate'] / prob_sums)
    value_bets['return'] = np.where(
        value_bets['label'] == 3,
        value_bets['bet_amount'] * value_bets['odds'],
        0.0
    )
    bet_races = value_bets['race_id'].nunique()
    total_investment = bet_races * race_budget
    total_return = value_bets['return'].sum()
    roi = (total_return / total_investment) * 100 if total_investment > 0 else 0.0
    return roi, bet_races


def train_and_eval(train_df, unseen_df, features, seed, inner_optuna_trials):
    """指定した特徴量セットでモデルを学習・評価しROIを返す。"""
    cat_feats = [f for f in CAT_COLS if f in features]

    unique_races = sorted(train_df['race_id'].unique())
    split_idx = int(len(unique_races) * 0.8)
    train_races = set(unique_races[:split_idx])
    val_races   = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)]
    v_df = train_df[train_df['race_id'].isin(val_races)]

    model = lgb.LGBMRanker(**LGBM_PARAMS, random_state=seed)
    model.fit(
        t_df[features], t_df['label'],
        group=t_df.groupby('race_id', sort=False).size().tolist(),
        eval_set=[(v_df[features], v_df['label'])],
        eval_group=[v_df.groupby('race_id', sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=cat_feats or 'auto',
        callbacks=[early_stopping(50), log_evaluation(-1)],
    )

    df = unseen_df.copy()
    df['predicted_score'] = model.predict(df[features])
    df['predicted_win_rate'] = df.groupby('race_id')['predicted_score'].transform(
        lambda x: softmax(x.values)
    )
    df['expected_value'] = df['predicted_win_rate'] * df['odds']

    all_races = sorted(df['race_id'].unique())
    split     = len(all_races) // 2
    df_optuna = df[df['race_id'].isin(all_races[:split])]
    df_test   = df[df['race_id'].isin(all_races[split:])]
    total_races = df['race_id'].nunique()

    sampler = optuna.samplers.TPESampler(seed=seed)
    study   = optuna.create_study(direction="maximize", sampler=sampler)

    def objective(trial):
        bt  = trial.suggest_float("bet_threshold",      1.1, 2.0)
        wrt = trial.suggest_float("win_rate_threshold", 0.07, 0.20)
        roi, bet_races = calculate_roi(df_optuna, bt, wrt)
        if bet_races < total_races * 0.25:
            return 0.0
        return roi

    study.optimize(objective, n_trials=inner_optuna_trials)

    roi, _ = calculate_roi(df_test, **study.best_params)
    return roi


def run_seed(seed, train_df, unseen_df, old_feat, new_feat, inner_optuna_trials):
    """同じ seed で旧・新を評価して ΔROI を返す。"""
    old_features = [f for f in FEATURE_COLS if f in train_df.columns]
    new_features = [new_feat if f == old_feat else f for f in old_features]

    # 新特徴量がデータに存在するか確認
    missing = [f for f in new_features if f not in train_df.columns]
    if missing:
        raise ValueError(f"新特徴量がデータに存在しません: {missing}")

    roi_old = train_and_eval(train_df, unseen_df, old_features, seed, inner_optuna_trials)
    roi_new = train_and_eval(train_df, unseen_df, new_features, seed, inner_optuna_trials)
    return roi_old, roi_new, roi_new - roi_old


def evaluate_pair(pair, train_df, unseen_df, n_seeds, inner_optuna_trials, base_seed):
    old_feat, new_feat, label = pair
    print(f"\n{'='*60}")
    print(f"  {label}")
    print(f"  旧: {old_feat}  →  新: {new_feat}")
    print(f"{'='*60}")

    seeds = [base_seed + i for i in range(n_seeds)]
    results_old, results_new, deltas = [], [], []

    with ThreadPoolExecutor(max_workers=n_seeds) as executor:
        futures = {
            executor.submit(run_seed, s, train_df, unseen_df, old_feat, new_feat, inner_optuna_trials): s
            for s in seeds
        }
        for future in as_completed(futures):
            roi_old, roi_new, delta = future.result()
            results_old.append(roi_old)
            results_new.append(roi_new)
            deltas.append(delta)
            n = len(deltas)
            print(f"  [{n:2d}/{n_seeds}] seed={seeds[n-1]}  "
                  f"旧={roi_old:.2f}%  新={roi_new:.2f}%  Δ={delta:+.2f}%",
                  flush=True)

    mean_old   = np.mean(results_old)
    mean_new   = np.mean(results_new)
    mean_delta = np.mean(deltas)
    std_delta  = np.std(deltas)

    judgment = "✅ 採用候補" if mean_delta > 0.5 else ("⚠️ 微改善" if mean_delta > 0 else "❌ 不採用")

    print(f"\n  旧平均ROI : {mean_old:.2f}%")
    print(f"  新平均ROI : {mean_new:.2f}%")
    print(f"  平均ΔROI  : {mean_delta:+.2f}% ± {std_delta:.2f}%")
    print(f"  判定      : {judgment}")

    return {
        "label": label, "old_feat": old_feat, "new_feat": new_feat,
        "roi_old": mean_old, "roi_new": mean_new,
        "delta": mean_delta, "delta_std": std_delta,
        "judgment": judgment,
    }


def main(n_seeds, inner_optuna_trials, base_seed):
    print("データを読み込み中（1回のみ）...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    print(f"学習: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース")
    print(f"seeds={n_seeds}  inner_optuna={inner_optuna_trials}\n")

    all_results = []
    for pair in SWAP_PAIRS:
        result = evaluate_pair(pair, train_df, unseen_df, n_seeds, inner_optuna_trials, base_seed)
        all_results.append(result)

    print(f"\n\n{'='*60}")
    print("  総合サマリー")
    print(f"{'='*60}")
    print(f"  {'ペア':<8}  {'旧ROI':>8}  {'新ROI':>8}  {'ΔROI':>8}  {'±':>6}  判定")
    print(f"  {'-'*56}")
    for r in all_results:
        lbl = r['label'].split(':')[0]
        print(f"  {lbl:<8}  {r['roi_old']:>7.2f}%  {r['roi_new']:>7.2f}%  "
              f"  {r['delta']:>+6.2f}%  ±{r['delta_std']:.2f}%  {r['judgment']}")
    print(f"{'='*60}")
    print(f"\n  ベースライン ROI: 97.76%（26特徴量 固定パラメータ）")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="特徴量入れ替え paired 検証")
    parser.add_argument("--n-seeds",        type=int, default=20, help="seed数（デフォルト20）")
    parser.add_argument("--inner-optuna",   type=int, default=300, help="inner_optuna試行数（デフォルト300）")
    parser.add_argument("--base-seed",      type=int, default=42,  help="ベースseed（デフォルト42）")
    args = parser.parse_args()
    main(args.n_seeds, args.inner_optuna, args.base_seed)
