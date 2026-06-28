"""
複勝ベッティング戦略のバックテスト（Harville モデル）

Harville モデル:
  単勝オッズの逆数を正規化して勝率 π_i を推定し、
  P(i が3着以内) = Σ_{j≠i} Σ_{k≠i,k≠j} π_i × π_j/(1-π_i) × π_k/(1-π_i-π_j)
  で複勝確率を計算する。

戦略:
  P(3着以内) が閾値以上の馬に複勝ベット。
  payoff.fukusho の実績払い戻しで ROI を計算（バックテスト）。

使い方:
  python -m analytical_aI.analysis.evaluate_fukusho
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
    """race_id → {horse_number: 払い戻し倍率} のマップを返す。
    払い戻し倍率 = return / 100（例: 180 → 1.80倍）
    """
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
# Harville モデル: 単勝オッズ → P(3着以内)
# ---------------------------------------------------------------------------

def harville_place_probs(odds: np.ndarray) -> np.ndarray:
    """各馬の複勝確率（3着以内）を Harville モデルで計算する。

    Args:
        odds: 各馬の単勝オッズ配列（1頭分のレース）
    Returns:
        各馬の P(3着以内) 配列
    """
    n = len(odds)
    # 勝率 = 1/odds を正規化
    inv = 1.0 / np.maximum(odds, 0.01)
    pi = inv / inv.sum()

    if n <= 3:
        return np.ones(n)

    place_probs = np.zeros(n)
    for i in range(n):
        p = 0.0
        pi_i = pi[i]
        remain1 = 1.0 - pi_i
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


def add_harville_place_prob(df: pd.DataFrame) -> pd.DataFrame:
    """df に harville_place_prob カラムを追加する。"""
    results = []
    for race_id, group in df.groupby("race_id"):
        odds = group["odds"].values.astype(float)
        probs = harville_place_probs(odds)
        tmp = group.copy()
        tmp["harville_place_prob"] = probs
        results.append(tmp)
    return pd.concat(results).sort_index()


# ---------------------------------------------------------------------------
# ROI 計算（複勝）
# ---------------------------------------------------------------------------

def softmax(x: np.ndarray) -> np.ndarray:
    e_x = np.exp(x - np.max(x))
    return e_x / e_x.sum()


def calculate_roi_fukusho(df: pd.DataFrame, place_threshold: float,
                          race_budget: float = 100) -> tuple[float, int]:
    """複勝 ROI を計算する。

    Args:
        df: race_id / horse_number / harville_place_prob / fukusho_payoff / rank
        place_threshold: この確率以上の馬にベット
        race_budget: 1レースあたりの予算（円）
    """
    mask = df["harville_place_prob"] > place_threshold
    bets = df[mask].copy()
    if bets.empty:
        return 0.0, 0

    # レース内でベット額を均等分配
    counts = bets.groupby("race_id")["race_id"].transform("count")
    bets["bet_amount"] = race_budget / counts

    # 的中 = rank <= 3 かつ fukusho_payoff がある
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

    # 学習/検証分割
    unique_races = sorted(train_df["race_id"].unique())
    split_idx = int(len(unique_races) * 0.8)
    t_df = train_df[train_df["race_id"].isin(set(unique_races[:split_idx]))].copy()
    v_df = train_df[train_df["race_id"].isin(set(unique_races[split_idx:]))].copy()

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        num_leaves=77, learning_rate=0.01947, min_child_samples=25,
        feature_fraction=0.5828, bagging_fraction=0.6519, bagging_freq=2,
        lambda_l1=0.6557, lambda_l2=0.4292,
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

    # 未知データで予測
    df = unseen_df.copy()
    df["predicted_score"] = model.predict(df[features])

    # Harville 複勝確率（単勝オッズベース）
    df = add_harville_place_prob(df)

    # fukusho_payoff を結合
    df["fukusho_payoff"] = df.apply(
        lambda r: fukusho_payoffs.get(r["race_id"], {}).get(int(r["horse_number"])),
        axis=1,
    )

    # 前半で Optuna 最適化、後半で True ROI 測定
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
        threshold = trial.suggest_float("place_threshold", 0.05, 0.50)
        roi, bet_races = calculate_roi_fukusho(df_optuna, threshold)
        if bet_races < total_races * 0.25:
            return 0.0
        return roi

    study.optimize(objective, n_trials=300)

    roi, bet_races = calculate_roi_fukusho(
        df_test, study.best_params["place_threshold"]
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
    print("データ読み込み中...", flush=True)
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]

    print("fukusho payoff 読み込み中...", flush=True)
    fukusho_payoffs = load_fukusho_payoffs(DATA_PATH)
    print(f"  {len(fukusho_payoffs)} レース分の複勝払い戻しデータを取得", flush=True)

    print(f"\n学習: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース", flush=True)
    print(f"試行回数: {n_trials}\n", flush=True)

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
                  f"params={r['best_params']}", flush=True)

    rois = [r["roi"] for r in results]
    print(f"\n{'='*55}")
    print(f"【複勝】平均ROI : {np.mean(rois):.2f}% ± {np.std(rois):.2f}%")
    print(f"最小/最大: {np.min(rois):.2f}% / {np.max(rois):.2f}%")
    print(f"{'='*55}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=20)
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
