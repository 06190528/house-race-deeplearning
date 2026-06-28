"""
複勝ベッティング戦略バックテスト v2（モデル予測ベース Harville）

v1 との違い:
  v1: 市場オッズ → Harville → 複勝確率 → 閾値フィルター
       問題: モデル予測を使っていない（シード違いでROIがほぼ同一=std≈0）

  v2: モデルsoftmax勝率 → Harville → 複勝確率 → EVフィルター
       改善: ML予測を複勝確率推定に活用。
       フィルター: predicted_place_prob > prob_threshold
                 かつ predicted_place_prob * avg_fukusho_odds > ev_threshold

使い方:
  python -m analytical_aI.analysis.evaluate_fukusho_v2
"""
import sys
import os
import json
import glob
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


# ---------------------------------------------------------------------------
# fukusho payoff ロード
# ---------------------------------------------------------------------------

def load_fukusho_payoffs(data_path: str) -> dict[str, dict[int, float]]:
    """race_id → {horse_number: 払い戻し倍率} のマップを返す。"""
    payoffs: dict[str, dict[int, float]] = {}
    for path in glob.glob(os.path.join(data_path, "*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            race_id = d.get("race_id")
            fukusho = d.get("payoff", {}).get("fukusho", [])
            if race_id and fukusho:
                payoffs[race_id] = {
                    int(entry["combination"]): entry["return"] / 100
                    for entry in fukusho
                }
        except Exception:
            pass
    return payoffs


# ---------------------------------------------------------------------------
# Harville モデル（モデル予測勝率 → 複勝確率）
# ---------------------------------------------------------------------------

def harville_place_probs_from_win_rates(win_rates: np.ndarray) -> np.ndarray:
    """モデルのsoftmax勝率配列（合計≈1）から Harville 複勝確率を計算する。

    v1 の harville_place_probs（市場オッズ使用）との違い:
      入力がオッズの逆数ではなく、モデルの予測勝率。
    """
    n = len(win_rates)
    # 数値安定化のため再正規化
    pi = np.maximum(win_rates, 1e-8)
    pi = pi / pi.sum()

    if n <= 3:
        return np.ones(n)

    place_probs = np.zeros(n)
    for i in range(n):
        p = 0.0
        pi_i = pi[i]
        remain1 = 1.0 - pi_i
        if remain1 <= 0:
            place_probs[i] = 1.0
            continue
        for j in range(n):
            if j == i:
                continue
            pi_j = pi[j] / remain1
            remain2 = 1.0 - pi_i - pi[j]
            if remain2 <= 0:
                continue
            for k in range(n):
                if k == i or k == j:
                    continue
                pi_k = pi[k] / remain2
                p += pi_j * pi_k
        place_probs[i] = pi_i * p
    return place_probs


def softmax(x: np.ndarray) -> np.ndarray:
    e_x = np.exp(x - np.max(x))
    return e_x / e_x.sum()


def add_model_harville_place_prob(df: pd.DataFrame) -> pd.DataFrame:
    """predicted_score（モデル出力）→ softmax → Harville で複勝確率を追加する。"""
    results = []
    for race_id, group in df.groupby("race_id"):
        scores = group["predicted_score"].values.astype(float)
        win_rates = softmax(scores)
        place_probs = harville_place_probs_from_win_rates(win_rates)
        tmp = group.copy()
        tmp["predicted_win_rate"] = win_rates
        tmp["predicted_place_prob"] = place_probs
        results.append(tmp)
    return pd.concat(results).sort_index()


# ---------------------------------------------------------------------------
# ROI 計算（複勝）
# ---------------------------------------------------------------------------

def calculate_roi_fukusho(df: pd.DataFrame, prob_threshold: float,
                          ev_threshold: float, race_budget: float = 100) -> tuple[float, int]:
    """複勝 ROI を計算する。df には avg_fukusho_payoff カラムが事前計算済みであること。

    フィルター条件:
      1. predicted_place_prob > prob_threshold
      2. predicted_place_prob * avg_fukusho_payoff > ev_threshold
    """
    mask = (
        (df["predicted_place_prob"] > prob_threshold) &
        (df["predicted_place_prob"] * df["avg_fukusho_payoff"] > ev_threshold)
    )
    bets = df[mask].copy()
    if bets.empty:
        return 0.0, 0

    counts = bets.groupby("race_id")["race_id"].transform("count")
    bets["bet_amount"] = race_budget / counts

    bets["return"] = np.where(
        (bets["rank"] <= 3) & bets["fukusho_payoff"].notna(),
        bets["bet_amount"] * bets["fukusho_payoff"],
        0.0,
    )

    bet_races = bets["race_id"].nunique()
    total_investment = bet_races * race_budget
    total_return = bets["return"].sum()
    roi = (total_return / total_investment) * 100 if total_investment > 0 else 0.0
    return roi, bet_races


# ---------------------------------------------------------------------------
# 1試行
# ---------------------------------------------------------------------------

def run_trial(trial_idx: int, train_df: pd.DataFrame, unseen_df: pd.DataFrame,
              features: list[str], seed: int,
              fukusho_payoffs: dict[str, dict[int, float]]) -> dict:

    unique_races = sorted(train_df["race_id"].unique())
    split_idx = int(len(unique_races) * 0.8)
    t_df = train_df[train_df["race_id"].isin(set(unique_races[:split_idx]))].copy()
    v_df = train_df[train_df["race_id"].isin(set(unique_races[split_idx:]))].copy()

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        # evaluate.py と同一ハイパーパラメータ（20260521ベスト）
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
        callbacks=[early_stopping(50), log_evaluation(-1)],
    )

    df = unseen_df.copy()
    df["predicted_score"] = model.predict(df[features])

    # モデル予測 → Harville 複勝確率
    df = add_model_harville_place_prob(df)

    # fukusho_payoff を結合（vectorized）
    payoff_lookup = {
        (race_id, hn): val
        for race_id, horses in fukusho_payoffs.items()
        for hn, val in horses.items()
    }
    df["fukusho_payoff"] = [
        payoff_lookup.get((r, int(h)))
        for r, h in zip(df["race_id"], df["horse_number"])
    ]

    # avg_fukusho_payoff を1回だけ計算（Optuna内で毎回計算しないよう前出し）
    avg_map = (
        df.groupby("race_id")["fukusho_payoff"]
        .apply(lambda x: x.dropna().mean() if x.notna().any() else 2.0)
    )
    df["avg_fukusho_payoff"] = df["race_id"].map(avg_map).fillna(2.0)

    all_races = sorted(df["race_id"].unique())
    split = len(all_races) // 2
    df_optuna = df[df["race_id"].isin(all_races[:split])]
    df_test   = df[df["race_id"].isin(all_races[split:])]
    total_races = df["race_id"].nunique()

    study = optuna.create_study(
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=seed),
    )

    def objective(trial):
        prob_t = trial.suggest_float("prob_threshold", 0.10, 0.50)
        ev_t   = trial.suggest_float("ev_threshold",   1.0,  2.5)
        roi, bet_races = calculate_roi_fukusho(df_optuna, prob_t, ev_t)
        if bet_races < total_races * 0.25:
            return 0.0
        return roi

    study.optimize(objective, n_trials=60)

    roi, bet_races = calculate_roi_fukusho(
        df_test,
        study.best_params["prob_threshold"],
        study.best_params["ev_threshold"],
    )
    test_races = df_test["race_id"].nunique()
    participation = bet_races / test_races * 100 if test_races > 0 else 0.0

    return {
        "trial": trial_idx + 1,
        "seed": seed,
        "roi": roi,
        "participation": participation,
        "best_params": study.best_params,
    }


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(n_trials: int = 20, base_seed: int = 42):
    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]

    print("fukusho payoff 読み込み中...")
    fukusho_payoffs = load_fukusho_payoffs(DATA_PATH)
    print(f"  {len(fukusho_payoffs)} レース分の複勝払い戻しデータを取得")

    print(f"\n学習: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース")
    print(f"特徴量数: {len(features)}  試行回数: {n_trials}")
    print("フィルター: predicted_place_prob > prob_t  AND  prob × avg_payoff > ev_t\n")

    seeds = [base_seed + i for i in range(n_trials)]
    results = [None] * n_trials

    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(run_trial, i, train_df, unseen_df, features, seeds[i], fukusho_payoffs): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r["trial"] - 1] = r
            print(f"[Trial {r['trial']:>2}/{n_trials}] seed={r['seed']}  "
                  f"ROI={r['roi']:.2f}%  参加率={r['participation']:.1f}%  "
                  f"params={r['best_params']}")

    rois = [r["roi"] for r in results]
    print(f"\n{'='*60}")
    print(f"【複勝 v2（モデルHarville）】平均ROI: {np.mean(rois):.2f}% ± {np.std(rois):.2f}%")
    print(f"最小/最大: {np.min(rois):.2f}% / {np.max(rois):.2f}%")
    print(f"100%超: {sum(1 for r in rois if r >= 100)}/{n_trials}試行")
    print(f"{'='*60}")
    print(f"\n比較: 単勝ベースライン 89.99%  /  複勝v1（市場Harville） 92.50%")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=20)
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
