"""
Paired Evaluation: combo_results.jsonl 上位候補の信頼性評価

同一 seed セットで候補とベースラインを並走させ、
  delta_k = ROI(候補, seed_k) - ROI(ベースライン, seed_k)
の差分平均を「特徴量の純粋な効果」として推定する。

seed 運を排除できるため、combo_search 内部ROIより
evaluate.py の結果と一致しやすい。

使い方:
  python -m analytical_aI.analysis.evaluate_paired
  python -m analytical_aI.analysis.evaluate_paired --threshold 96 --n-seeds 20
"""
import sys
import os
import json
import datetime
import argparse
import numpy as np
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

import optuna
import lightgbm as lgb
from lightgbm.callback import early_stopping, log_evaluation

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS

optuna.logging.set_verbosity(optuna.logging.WARNING)

RESULTS_LOG   = Path(__file__).parent.parent.parent / "logs" / "combo_results.jsonl"
PAIRED_OUTPUT = Path(__file__).parent.parent.parent / "logs" / "paired_eval_results.jsonl"


# ---------------------------------------------------------------------------
# 単一 seed での ROI 計算（evaluate.py と同一ロジック）
# ---------------------------------------------------------------------------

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
    total_investment = value_bets['race_id'].nunique() * race_budget
    return (value_bets['return'].sum() / total_investment * 100
            if total_investment > 0 else 0.0), value_bets['race_id'].nunique()


def run_single_seed(seed, train_df, unseen_df, features, inner_optuna_trials=200):
    """1 seed でモデル学習 → ROI を返す（evaluate.py と同一構造）"""
    unique_races = sorted(train_df['race_id'].unique())
    split_idx    = int(len(unique_races) * 0.8)
    train_races  = set(unique_races[:split_idx])
    val_races    = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)].copy()
    v_df = train_df[train_df['race_id'].isin(val_races)].copy()

    cat_feats = [f for f in CAT_COLS if f in features]
    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        # 現行 HP（evaluate.py と同一）
        num_leaves=77, learning_rate=0.01947, min_child_samples=25,
        feature_fraction=0.5828, bagging_fraction=0.6519, bagging_freq=2,
        lambda_l1=0.6557, lambda_l2=0.4292,
    )
    model.fit(
        t_df[features], t_df['label'],
        group=t_df.groupby('race_id', sort=False).size().tolist(),
        eval_set=[(v_df[features], v_df['label'])],
        eval_group=[v_df.groupby('race_id', sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=cat_feats if cat_feats else 'auto',
        callbacks=[early_stopping(stopping_rounds=50), log_evaluation(period=-1)],
    )

    df = unseen_df.copy()
    df['predicted_score']    = model.predict(df[features])
    df['predicted_win_rate'] = df.groupby('race_id')['predicted_score'].transform(
        lambda x: softmax(x.values))
    df['expected_value'] = df['predicted_win_rate'] * df['odds']

    all_races  = sorted(df['race_id'].unique())
    split      = len(all_races) // 2
    df_optuna  = df[df['race_id'].isin(all_races[:split])]
    df_test    = df[df['race_id'].isin(all_races[split:])]
    total_races = df['race_id'].nunique()

    study = optuna.create_study(direction="maximize",
                                sampler=optuna.samplers.TPESampler(seed=seed))

    def objective(trial):
        bt = trial.suggest_float("bet_threshold", 1.1, 2.0)
        wt = trial.suggest_float("win_rate_threshold", 0.07, 0.20)
        roi, bet_races = calculate_roi(df_optuna, bt, wt)
        return roi if bet_races >= total_races * 0.25 else 0.0

    study.optimize(objective, n_trials=inner_optuna_trials)

    roi, _ = calculate_roi(df_test,
                           study.best_params['bet_threshold'],
                           study.best_params['win_rate_threshold'])
    return roi


def evaluate_features_per_seed(train_df, unseen_df, features, seeds, inner_optuna):
    """固定 seed リストで各 seed の ROI を並列取得して返す。"""
    roi_per_seed = {}
    with ThreadPoolExecutor(max_workers=len(seeds)) as executor:
        futures = {
            executor.submit(run_single_seed, s, train_df, unseen_df, features, inner_optuna): s
            for s in seeds
        }
        for future in as_completed(futures):
            s   = futures[future]
            roi_per_seed[s] = future.result()
    return roi_per_seed  # {seed: roi}


# ---------------------------------------------------------------------------
# JSONL の読み込み
# ---------------------------------------------------------------------------

def load_candidates(threshold: float) -> list[dict]:
    seen, unique = set(), []
    with open(RESULTS_LOG) as f:
        for line in f:
            e = json.loads(line.strip())
            key = frozenset(e["features"])
            if key not in seen:
                seen.add(key)
                unique.append(e)
    unique.sort(key=lambda x: x["mean_roi"], reverse=True)
    return [u for u in unique if u["mean_roi"] >= threshold]


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(threshold=97.0, n_seeds=20, base_seed=42, inner_optuna=200):
    seeds    = list(range(base_seed, base_seed + n_seeds))
    baseline = sorted(FEATURE_COLS)

    candidates = load_candidates(threshold)
    # ベースラインと同一の組み合わせは除外
    candidates = [c for c in candidates if sorted(c["features"]) != baseline]

    print(f"閾値 >= {threshold}%  候補: {len(candidates)}件  seeds: {seeds[0]}〜{seeds[-1]}  inner_optuna: {inner_optuna}")
    print(f"ベースライン特徴量: {len(baseline)}個\n")

    # ベースラインを先に評価（全候補と共有）
    print("▶ ベースライン評価中...")
    base_rois = evaluate_features_per_seed(
        *_get_data(), baseline, seeds, inner_optuna)
    base_mean = float(np.mean(list(base_rois.values())))
    base_std  = float(np.std(list(base_rois.values())))
    print(f"  ベースライン ROI={base_mean:.2f}% ± {base_std:.2f}%\n")

    all_results = []
    train_df, unseen_df = _get_data()

    for rank, cand in enumerate(candidates, 1):
        feats     = sorted(cand["features"])
        available = [f for f in feats if f in train_df.columns]
        added     = sorted(set(available) - set(baseline))

        print(f"[{rank:>2}/{len(candidates)}] combo_ROI={cand['mean_roi']:.2f}%  +{added}  評価中...")
        cand_rois = evaluate_features_per_seed(train_df, unseen_df, available, seeds, inner_optuna)

        # paired delta per seed
        deltas    = [cand_rois[s] - base_rois[s] for s in seeds]
        mean_delta = float(np.mean(deltas))
        std_delta  = float(np.std(deltas))
        cand_mean  = float(np.mean(list(cand_rois.values())))

        marker = " ★" if mean_delta > 0 and (not all_results or mean_delta > max(r["mean_delta"] for r in all_results)) else ""
        print(f"       → eval ROI={cand_mean:.2f}%  Δ={mean_delta:+.2f}% ± {std_delta:.2f}%{marker}")

        entry = {
            "rank_combo": rank,
            "features": available,
            "added": added,
            "combo_roi": cand["mean_roi"],
            "eval_roi": cand_mean,
            "mean_delta": mean_delta,
            "std_delta": std_delta,
            "n_seeds": n_seeds,
            "saved_at": datetime.datetime.now().isoformat(),
        }
        all_results.append(entry)
        PAIRED_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        with open(PAIRED_OUTPUT, "a") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

    # 結果出力
    all_results.sort(key=lambda x: x["mean_delta"], reverse=True)
    print("\n" + "=" * 65)
    print(f"Paired Evaluation 結果（Δ = 候補 - ベースライン、同一seed）")
    print(f"ベースライン: ROI={base_mean:.2f}% ± {base_std:.2f}%")
    print("=" * 65)
    for i, r in enumerate(all_results, 1):
        sig = "✅ 有意" if r["mean_delta"] > r["std_delta"] / (n_seeds ** 0.5) else "  ±   "
        print(f"[{i:>2}] Δ={r['mean_delta']:+.2f}% ± {r['std_delta']:.2f}%  eval={r['eval_roi']:.2f}%  {sig}  +{r['added']}")

    best = all_results[0]
    if best["mean_delta"] > 0:
        print(f"\n>>> ベスト特徴量セット (Δ={best['mean_delta']:+.2f}%) <<<")
        print(best["features"])
    else:
        print("\n>>> どの候補もベースラインを上回りませんでした <<<")


_cached_data = None

def _get_data():
    global _cached_data
    if _cached_data is None:
        _cached_data = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    return _cached_data


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--threshold",    type=float, default=97.0, help="combo_search ROI の最低閾値")
    parser.add_argument("--n-seeds",      type=int,   default=20,   help="評価に使う seed 数")
    parser.add_argument("--base-seed",    type=int,   default=42)
    parser.add_argument("--inner-optuna", type=int,   default=200,  help="閾値最適化の Optuna 試行数")
    args = parser.parse_args()
    main(args.threshold, args.n_seeds, args.base_seed, args.inner_optuna)
