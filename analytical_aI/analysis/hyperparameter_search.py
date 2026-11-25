"""
LGBMRanker ハイパーパラメータ探索

Optuna TPE で LambdaRank のモデルパラメータを最適化する。
各試行は n_seeds 並列でROIを評価し、平均ROIを最大化する。

探索するパラメータ:
  - num_leaves        : 木の葉数（モデル複雑度）
  - learning_rate     : 学習率
  - min_child_samples : 葉の最小サンプル数（過学習防止）
  - feature_fraction  : 特徴量のサブサンプリング率
  - bagging_fraction  : データのサブサンプリング率
  - bagging_freq      : baggingの頻度
  - lambda_l1         : L1正則化
  - lambda_l2         : L2正則化

速度目安:
  1試行 ≈ n_seeds × 30秒 = 2.5分（n_seeds=5）
  50試行 ≈ 約2時間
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
from analytical_aI.data.chrono import chrono_races

optuna.logging.set_verbosity(optuna.logging.WARNING)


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


def run_single_seed(seed, train_df, unseen_df, features, inner_optuna_trials, lgbm_params):
    unique_races = chrono_races(train_df)
    split_idx = int(len(unique_races) * 0.8)
    train_races = set(unique_races[:split_idx])
    val_races   = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)].copy()
    v_df = train_df[train_df['race_id'].isin(val_races)].copy()

    cat_features = [f for f in CAT_COLS if f in features]

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain",
        random_state=seed, n_jobs=1,
        **lgbm_params,
    )
    model.fit(
        t_df[features], t_df['label'],
        group=t_df.groupby('race_id', sort=False).size().tolist(),
        eval_set=[(v_df[features], v_df['label'])],
        eval_group=[v_df.groupby('race_id', sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=cat_features if cat_features else 'auto',
        callbacks=[early_stopping(stopping_rounds=50), log_evaluation(period=-1)],
    )

    df = unseen_df.copy()
    df['predicted_score'] = model.predict(df[features])
    df['predicted_win_rate'] = df.groupby('race_id')['predicted_score'].transform(
        lambda x: softmax(x.values)
    )
    df['expected_value'] = df['predicted_win_rate'] * df['odds']

    all_races  = chrono_races(df)
    split      = len(all_races) // 2
    df_optuna  = df[df['race_id'].isin(all_races[:split])]
    df_test    = df[df['race_id'].isin(all_races[split:])]
    total_races = df['race_id'].nunique()

    sampler = optuna.samplers.TPESampler(seed=seed)
    study   = optuna.create_study(direction="maximize", sampler=sampler)

    def objective(trial):
        bt = trial.suggest_float("bet_threshold", 1.1, 2.0)
        wt = trial.suggest_float("win_rate_threshold", 0.07, 0.20)
        roi, bet_races = calculate_roi(df_optuna, bt, wt)
        if bet_races < total_races * 0.25:
            return 0.0
        return roi

    study.optimize(objective, n_trials=inner_optuna_trials)

    roi, _ = calculate_roi(
        df_test,
        study.best_params['bet_threshold'],
        study.best_params['win_rate_threshold'],
    )
    return roi


def evaluate_params(train_df, unseen_df, features, lgbm_params, n_seeds, inner_optuna):
    seeds = [42 + i for i in range(n_seeds)]
    with ThreadPoolExecutor(max_workers=n_seeds) as executor:
        futures = {
            executor.submit(run_single_seed, s, train_df, unseen_df, features, inner_optuna, lgbm_params): s
            for s in seeds
        }
        rois = [f.result() for f in as_completed(futures)]
    return float(np.mean(rois)), float(np.std(rois))


def main(outer_trials=50, n_seeds=5, inner_optuna=100):
    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)

    features = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"学習用: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース")
    print(f"特徴量: {len(features)}個")
    print(f"outer_trials={outer_trials}, n_seeds={n_seeds}, inner_optuna={inner_optuna}")

    # デフォルトパラメータ（ベースライン）
    default_params = dict(
        num_leaves=63,
        learning_rate=0.05,
        min_child_samples=20,
        feature_fraction=1.0,
        bagging_fraction=1.0,
        bagging_freq=0,
        lambda_l1=0.0,
        lambda_l2=0.0,
    )

    trial_results = []

    print(f"\nベースライン評価中...")
    base_roi, base_std = evaluate_params(train_df, unseen_df, features, default_params, n_seeds, inner_optuna)
    print(f"ベースライン ROI={base_roi:.2f}% ± {base_std:.2f}%  params={default_params}")

    def objective(trial):
        params = dict(
            num_leaves        = trial.suggest_int("num_leaves", 31, 255),
            learning_rate     = trial.suggest_float("learning_rate", 0.01, 0.15, log=True),
            min_child_samples = trial.suggest_int("min_child_samples", 5, 100),
            feature_fraction  = trial.suggest_float("feature_fraction", 0.5, 1.0),
            bagging_fraction  = trial.suggest_float("bagging_fraction", 0.5, 1.0),
            bagging_freq      = trial.suggest_int("bagging_freq", 1, 7),
            lambda_l1         = trial.suggest_float("lambda_l1", 0.0, 1.0),
            lambda_l2         = trial.suggest_float("lambda_l2", 0.0, 1.0),
        )

        mean_roi, std_roi = evaluate_params(train_df, unseen_df, features, params, n_seeds, inner_optuna)

        is_best = not trial_results or mean_roi > max(r['roi'] for r in trial_results)
        marker = " ★ 新ベスト" if is_best else ""
        print(
            f"  [Trial {trial.number+1:>3}/{outer_trials}] "
            f"ROI={mean_roi:.2f}% ± {std_roi:.2f}%{marker}"
        )
        trial_results.append({'trial': trial.number + 1, 'params': params, 'roi': mean_roi, 'std': std_roi})
        return mean_roi

    study = optuna.create_study(
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=42),
    )
    # ベースラインを warm start
    study.enqueue_trial(default_params)

    print(f"\n{'='*60}")
    print("Optuna TPE ハイパーパラメータ探索開始")
    print("=" * 60)
    study.optimize(objective, n_trials=outer_trials)

    top = sorted(trial_results, key=lambda x: x['roi'], reverse=True)[:5]

    print(f"\n{'='*60}")
    print("TOP 5 パラメータセット")
    print("=" * 60)
    for i, r in enumerate(top, 1):
        print(f"\n[{i}位] ROI={r['roi']:.2f}% ± {r['std']:.2f}%")
        print(f"  {r['params']}")

    best = top[0]
    print(f"\n{'='*60}")
    print(f"ベスト ROI: {best['roi']:.2f}% ± {best['std']:.2f}%")
    print(f"ベースライン ROI: {base_roi:.2f}% ± {base_std:.2f}%")
    print(f"改善: {best['roi'] - base_roi:+.2f}%")
    print(f"\n>>> evaluate.py / train.py にコピーしてください <<<")
    print(best['params'])
    print("=" * 60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="LGBMRanker ハイパーパラメータ探索")
    parser.add_argument("--outer-trials", type=int, default=50,  help="Optuna外側試行数（デフォルト: 50）")
    parser.add_argument("--n-seeds",      type=int, default=5,   help="各試行のシード数（デフォルト: 5）")
    parser.add_argument("--inner-optuna", type=int, default=100, help="閾値最適化Optuna試行数（デフォルト: 100）")
    args = parser.parse_args()
    main(args.outer_trials, args.n_seeds, args.inner_optuna)
