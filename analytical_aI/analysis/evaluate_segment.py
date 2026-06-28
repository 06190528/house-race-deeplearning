"""
芝 / ダート セグメント分割モデル評価

単一モデル（baseline: 97.76%）と比較するため、
track_type ごとに独立した LGBMRanker を学習・評価する。

使い方:
  python evaluate_segment.py
  python evaluate_segment.py --n-trials 20 --base-seed 42
"""

import sys
import os
import argparse
import numpy as np
import pandas as pd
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

SEGMENTS = {"芝": "turf", "ダ": "dirt"}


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


def train_and_predict(seg_train_df, seg_unseen_df, available_features, seed):
    """1セグメント分の学習・予測を行い、スコア付き unseen_df を返す。"""
    unique_races = sorted(seg_train_df['race_id'].unique())
    split_idx = int(len(unique_races) * 0.8)
    train_races = set(unique_races[:split_idx])
    val_races   = set(unique_races[split_idx:])

    t_df = seg_train_df[seg_train_df['race_id'].isin(train_races)].copy()
    v_df = seg_train_df[seg_train_df['race_id'].isin(val_races)].copy()

    X_train = t_df[available_features]
    y_train = t_df['label']
    group_train = t_df.groupby('race_id', sort=False).size().tolist()
    X_val   = v_df[available_features]
    y_val   = v_df['label']
    group_val = v_df.groupby('race_id', sort=False).size().tolist()

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        num_leaves=125, learning_rate=0.013253, min_child_samples=45,
        feature_fraction=0.5523, bagging_fraction=0.6721, bagging_freq=5,
        lambda_l1=0.5521, lambda_l2=0.4723,
    )
    model.fit(
        X_train, y_train, group=group_train,
        eval_set=[(X_val, y_val)], eval_group=[group_val], eval_at=[3, 5],
        categorical_feature=[f for f in CAT_COLS if f in available_features] or 'auto',
        callbacks=[early_stopping(stopping_rounds=50), log_evaluation(period=-1)],
    )

    df = seg_unseen_df.copy()
    df['predicted_score'] = model.predict(df[available_features])
    df['predicted_win_rate'] = df.groupby('race_id')['predicted_score'].transform(
        lambda x: softmax(x.values)
    )
    df['expected_value'] = df['predicted_win_rate'] * df['odds']
    return df


def optimize_threshold(df_optuna, total_races, seed):
    """Optuna でbet_threshold / win_rate_threshold を最適化する。"""
    sampler = optuna.samplers.TPESampler(seed=seed)
    study = optuna.create_study(direction="maximize", sampler=sampler)

    def objective(trial):
        bet_threshold      = trial.suggest_float("bet_threshold", 1.1, 2.0)
        win_rate_threshold = trial.suggest_float("win_rate_threshold", 0.07, 0.20)
        roi, bet_races = calculate_roi(df_optuna, bet_threshold, win_rate_threshold)
        if bet_races < total_races * 0.25:
            return 0.0
        return roi

    study.optimize(objective, n_trials=500)
    return study.best_params


def run_trial(trial_idx, train_df, unseen_df, available_features, seed):
    seg_results = {}

    # 芝+ダ のみに絞ったデータ（NaN除外）
    valid_types = set(SEGMENTS.keys())
    train_valid  = train_df[train_df['track_type'].isin(valid_types)]
    unseen_valid = unseen_df[unseen_df['track_type'].isin(valid_types)]

    # unseen 全体の前半/後半分割（レース順）
    all_unseen_races = sorted(unseen_df['race_id'].unique())
    split = len(all_unseen_races) // 2
    optuna_races = set(all_unseen_races[:split])
    test_races   = set(all_unseen_races[split:])

    # 比較用: 同一データ（芝+ダ限定）で単一モデルを学習
    baseline_pred = train_and_predict(train_valid, unseen_valid, available_features, seed)
    baseline_optuna = baseline_pred[baseline_pred['race_id'].isin(optuna_races)]
    baseline_test   = baseline_pred[baseline_pred['race_id'].isin(test_races)]
    baseline_params = optimize_threshold(baseline_optuna, baseline_optuna['race_id'].nunique(), seed)
    baseline_roi, _ = calculate_roi(
        baseline_test,
        baseline_params['bet_threshold'],
        baseline_params['win_rate_threshold'],
    )

    pred_dfs = {}
    for seg_label in SEGMENTS:
        seg_train  = train_df[train_df['track_type'] == seg_label]
        seg_unseen = unseen_df[unseen_df['track_type'] == seg_label]

        if seg_train['race_id'].nunique() < 10 or seg_unseen['race_id'].nunique() < 5:
            continue

        pred_df = train_and_predict(seg_train, seg_unseen, available_features, seed)
        pred_dfs[seg_label] = pred_df

    # セグメント別にOptuna最適化 → ROI計算
    combined_test_bets = []
    combined_test_invest = 0.0
    combined_test_return = 0.0

    for seg_label, pred_df in pred_dfs.items():
        df_opt  = pred_df[pred_df['race_id'].isin(optuna_races)]
        df_test = pred_df[pred_df['race_id'].isin(test_races)]

        total_optuna_races = df_opt['race_id'].nunique()
        best_params = optimize_threshold(df_opt, total_optuna_races, seed)

        roi_seg, bet_races_seg = calculate_roi(
            df_test,
            best_params['bet_threshold'],
            best_params['win_rate_threshold'],
        )
        test_races_seg = df_test['race_id'].nunique()
        participation = bet_races_seg / test_races_seg * 100 if test_races_seg > 0 else 0.0
        seg_results[seg_label] = {
            'roi': roi_seg,
            'bet_races': bet_races_seg,
            'participation': participation,
            'params': best_params,
        }

        # combined 用: 実際のベット額・リターンを集計
        mask = (
            (df_test['expected_value'] > best_params['bet_threshold']) &
            (df_test['predicted_win_rate'] > best_params['win_rate_threshold'])
        )
        vb = df_test[mask].copy()
        if not vb.empty:
            prob_sums = vb.groupby('race_id')['predicted_win_rate'].transform('sum')
            vb['bet_amount'] = 100 * (vb['predicted_win_rate'] / prob_sums)
            vb['ret'] = np.where(vb['label'] == 3, vb['bet_amount'] * vb['odds'], 0.0)
            combined_test_invest += vb['race_id'].nunique() * 100
            combined_test_return += vb['ret'].sum()

    combined_roi = (combined_test_return / combined_test_invest * 100
                    if combined_test_invest > 0 else 0.0)

    return {
        'trial':        trial_idx + 1,
        'seed':         seed,
        'combined_roi': combined_roi,
        'baseline_roi': baseline_roi,
        'segments':     seg_results,
    }


def main(n_trials=20, base_seed=42):
    print("データを読み込み中（1回のみ）...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)

    available_features = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"学習用: {train_df['race_id'].nunique()} レース / 未知データ: {unseen_df['race_id'].nunique()} レース")

    for seg_label in SEGMENTS:
        n_train  = train_df[train_df['track_type'] == seg_label]['race_id'].nunique()
        n_unseen = unseen_df[unseen_df['track_type'] == seg_label]['race_id'].nunique()
        print(f"  {seg_label}: train={n_train} races / unseen={n_unseen} races")

    print(f"試行回数: {n_trials} (並列実行)\n")

    results = [None] * n_trials
    seeds   = [base_seed + i for i in range(n_trials)]

    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(run_trial, i, train_df, unseen_df, available_features, seeds[i]): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r['trial'] - 1] = r
            segs = r['segments']
            turf_roi  = segs.get('芝', {}).get('roi', float('nan'))
            dirt_roi  = segs.get('ダ', {}).get('roi', float('nan'))
            delta = r['combined_roi'] - r['baseline_roi']
            sign = "+" if delta >= 0 else ""
            print(
                f"[Trial {r['trial']:2d}/{n_trials}] seed={r['seed']}  "
                f"segment={r['combined_roi']:.2f}%  "
                f"baseline(芝+ダ)={r['baseline_roi']:.2f}%  "
                f"Δ={sign}{delta:.2f}%  "
                f"| 芝={turf_roi:.2f}%  ダ={dirt_roi:.2f}%"
            )

    combined_rois  = [r['combined_roi'] for r in results]
    baseline_rois  = [r['baseline_roi'] for r in results]
    turf_rois  = [r['segments'].get('芝', {}).get('roi', float('nan')) for r in results]
    dirt_rois  = [r['segments'].get('ダ', {}).get('roi', float('nan')) for r in results]
    deltas = [c - b for c, b in zip(combined_rois, baseline_rois)]

    print(f"\n{'='*65}")
    print(f"セグメント分割モデル（芝+ダ限定）")
    print(f"  combined ROI   : {np.mean(combined_rois):.2f}% ± {np.std(combined_rois):.2f}%")
    print(f"  芝 ROI         : {np.nanmean(turf_rois):.2f}% ± {np.nanstd(turf_rois):.2f}%")
    print(f"  ダート ROI     : {np.nanmean(dirt_rois):.2f}% ± {np.nanstd(dirt_rois):.2f}%")
    print(f"単一モデル（芝+ダ限定、同一データ）")
    print(f"  baseline ROI   : {np.mean(baseline_rois):.2f}% ± {np.std(baseline_rois):.2f}%")
    print(f"セグメント化の効果（Δ = combined - baseline）")
    print(f"  ΔROI           : {np.mean(deltas):+.2f}% ± {np.std(deltas):.2f}%")
    print(f"{'='*65}")
    print(f"参考: 全レース単一モデル（ばんえい除外後ベースライン）: 89.99%")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=20, help="試行回数（デフォルト: 20）")
    parser.add_argument("--base-seed", type=int, default=42, help="ベースシード（デフォルト: 42）")
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
