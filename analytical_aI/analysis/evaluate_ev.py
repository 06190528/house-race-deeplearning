"""
EVベッティング戦略評価スクリプト

【現行戦略との差異】
  現行 (evaluate.py):
    - EV閾値 + 勝率閾値の2パラメータ
    - 閾値を超えた馬が複数いれば勝率比率で按分賭け
    - 市場確率 = 1/odds（オーバーラウンド除去なし）

  本スクリプト:
    - 1レース1頭（オッズ補正後のEV比が最大の馬のみ）
    - 市場確率を正規化してオーバーラウンド（控除率）を除去してから比較
    - EV閾値1パラメータのみ
    - ev_threshold 未満なら不賭け（参加率が自然に変動）

【EV比の定義】
  market_prob_raw = 1 / odds          （各馬）
  overround        = sum(market_prob_raw) per race  （>1.0 = 控除率分）
  market_prob_norm = market_prob_raw / overround     （正規化、sum=1）
  ev_ratio         = predicted_win_rate / market_prob_norm
                   = model が市場より何倍高く評価しているか

  ev_ratio > 1.0 → 市場の過小評価 → 買い候補
"""

import sys
import os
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
from analytical_aI.config.hyperparams import BEST_HP
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS
from analytical_aI.data.chrono import chrono_races

optuna.logging.set_verbosity(optuna.logging.WARNING)


def softmax(x):
    e = np.exp(x - np.max(x))
    return e / e.sum()


def add_ev_ratio(df: pd.DataFrame) -> pd.DataFrame:
    """市場確率を正規化してEV比を計算"""
    df = df.copy()
    # 市場確率（正規化前）
    df['market_prob_raw'] = 1.0 / df['odds'].clip(lower=1.01)
    # レース内のオーバーラウンドで除算（控除率を除去）
    overround = df.groupby('race_id')['market_prob_raw'].transform('sum')
    df['market_prob_norm'] = df['market_prob_raw'] / overround
    # EV比 = モデル確率 / 正規化市場確率
    df['ev_ratio'] = df['predicted_win_rate'] / df['market_prob_norm']
    return df


def calculate_roi_ev(df: pd.DataFrame, ev_threshold: float, race_budget: float = 100) -> tuple[float, int]:
    """
    1レース1頭戦略:
      各レースで ev_ratio が最大の馬を選び、ev_threshold 以上なら賭ける。
    """
    # 各レースで ev_ratio 最大の馬を選ぶ
    best = df.loc[df.groupby('race_id')['ev_ratio'].idxmax()].copy()
    bet = best[best['ev_ratio'] >= ev_threshold].copy()

    if bet.empty:
        return 0.0, 0

    bet['return'] = np.where(
        bet['label'] == 3,
        race_budget * bet['odds'],
        0.0,
    )
    bet_races      = len(bet)
    total_invest   = bet_races * race_budget
    total_return   = bet['return'].sum()
    roi            = total_return / total_invest * 100
    return roi, bet_races


def run_trial(trial_idx, train_df, unseen_df, available_features, seed):
    # --- 学習/検証分割 ---
    unique_races = chrono_races(train_df)
    split_idx    = int(len(unique_races) * 0.8)
    train_races  = set(unique_races[:split_idx])
    val_races    = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)].copy()
    v_df = train_df[train_df['race_id'].isin(val_races)].copy()

    X_train    = t_df[available_features]
    y_train    = t_df['label']
    group_train = t_df.groupby('race_id', sort=False).size().tolist()
    X_val      = v_df[available_features]
    y_val      = v_df['label']
    group_val  = v_df.groupby('race_id', sort=False).size().tolist()

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        **BEST_HP,
    )
    model.fit(
        X_train, y_train, group=group_train,
        eval_set=[(X_val, y_val)], eval_group=[group_val], eval_at=[3, 5],
        categorical_feature=[f for f in CAT_COLS if f in available_features] or 'auto',
        callbacks=[early_stopping(stopping_rounds=50), log_evaluation(period=-1)],
    )

    # --- 未知データで予測 ---
    df = unseen_df.copy()
    df['predicted_score']    = model.predict(df[available_features])
    df['predicted_win_rate'] = df.groupby('race_id')['predicted_score'].transform(
        lambda x: softmax(x.values)
    )
    df = add_ev_ratio(df)

    # 前半でOptuna最適化、後半で真のROI測定
    all_races  = chrono_races(df)
    split      = len(all_races) // 2
    df_optuna  = df[df['race_id'].isin(all_races[:split])]
    df_test    = df[df['race_id'].isin(all_races[split:])]
    total_races = df['race_id'].nunique()

    sampler = optuna.samplers.TPESampler(seed=seed)
    study   = optuna.create_study(direction="maximize", sampler=sampler)

    def objective(trial):
        ev_threshold = trial.suggest_float("ev_threshold", 1.05, 3.0)
        roi, bet_races = calculate_roi_ev(df_optuna, ev_threshold)
        # 参加率が極端に低い場合はペナルティ（過剰フィルタ防止）
        if bet_races < df_optuna['race_id'].nunique() * 0.15:
            return 0.0
        return roi

    study.optimize(objective, n_trials=500)

    best_ev_threshold = study.best_params['ev_threshold']
    roi, bet_races    = calculate_roi_ev(df_test, best_ev_threshold)
    test_races        = df_test['race_id'].nunique()
    participation     = bet_races / test_races * 100 if test_races > 0 else 0.0

    return {
        'trial':         trial_idx + 1,
        'seed':          seed,
        'roi':           roi,
        'participation': participation,
        'ev_threshold':  best_ev_threshold,
    }


def main(n_trials=20, base_seed=42):
    print("データを読み込み中...", flush=True)
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)

    available_features = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"使用特徴量: {len(available_features)}個", flush=True)
    print(f"学習用: {train_df['race_id'].nunique()} レース / 未知データ: {unseen_df['race_id'].nunique()} レース", flush=True)
    print(f"戦略: 1レース1頭 × EV比閾値（正規化市場確率）", flush=True)
    print(f"試行回数: {n_trials}\n", flush=True)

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
            print(
                f"[Trial {r['trial']:2d}/{n_trials}] seed={r['seed']}  "
                f"ROI={r['roi']:.2f}%  参加率={r['participation']:.1f}%  "
                f"ev_threshold={r['ev_threshold']:.3f}"
            )

    rois = [r['roi'] for r in results]
    print(f"\n{'='*55}")
    print(f"平均ROI : {np.mean(rois):.2f}% ± {np.std(rois):.2f}%")
    print(f"最小/最大: {np.min(rois):.2f}% / {np.max(rois):.2f}%")
    print(f"ベースライン（現行）: 91.10% ± 2.29%")
    print(f"{'='*55}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials", type=int, default=20)
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
