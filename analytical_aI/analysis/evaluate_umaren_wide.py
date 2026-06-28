"""
馬連・ワイドバックテスト（Harville モデル）

戦略:
  モデルのsoftmax勝率 → Harville で馬連/ワイド確率を推定
  → 閾値以上のペアに均等ベット

Harville公式:
  馬連(i,j) = p_i*p_j/(1-p_i) + p_j*p_i/(1-p_j)
  ワイド(i,j) = P(i,j両方3着以内) = 三連単全順列の総和（numpy vectorized）

使い方:
  .venv/bin/python3 -m analytical_aI.analysis.evaluate_umaren_wide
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
# payoff ロード
# ---------------------------------------------------------------------------

def load_pair_payoffs(data_path: str) -> tuple[dict, dict]:
    """race_id → {(hi, hj): 払い戻し倍率} を馬連・ワイドそれぞれ返す。"""
    umaren: dict[str, dict] = {}
    wide:   dict[str, dict] = {}

    for path in glob.glob(os.path.join(data_path, "*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            race_id = d.get("race_id")
            payoff  = d.get("payoff", {})

            def _parse(entries):
                result = {}
                for e in (entries or []):
                    parts = str(e["combination"]).split("-")
                    if len(parts) == 2:
                        a, b = int(parts[0]), int(parts[1])
                        result[(min(a, b), max(a, b))] = e["return"] / 100
                return result

            if race_id:
                umaren[race_id] = _parse(payoff.get("umaren", []))
                wide[race_id]   = _parse(payoff.get("wide",   []))
        except Exception:
            pass
    return umaren, wide


# ---------------------------------------------------------------------------
# Harville ペア確率（numpy vectorized）
# ---------------------------------------------------------------------------

def softmax(x: np.ndarray) -> np.ndarray:
    e = np.exp(x - x.max())
    return e / e.sum()


def compute_pair_probs(win_rates: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """
    勝率ベクトルから馬連・ワイドの確率行列を計算する。

    Returns:
        umaren: (n,n)  umaren[i,j] = P(i,j が1・2着 ※順不同)
        wide:   (n,n)  wide[i,j]   = P(i,j が共に3着以内)
    """
    n = len(win_rates)
    pi = np.maximum(win_rates, 1e-10)
    pi = pi / pi.sum()
    eps = 1e-10

    # exacta[a,b] = P(a 1着, b 2着) = pi[a] * pi[b] / (1 - pi[a])
    remain1 = np.maximum(1.0 - pi, eps)
    exacta = pi[:, None] * pi[None, :] / remain1[:, None]
    np.fill_diagonal(exacta, 0.0)

    # 馬連 = exacta[i,j] + exacta[j,i]
    umaren = exacta + exacta.T

    # ワイド: trifecta テンソル (n,n,n)
    # trifecta[a,b,c] = P(a 1着, b 2着, c 3着)
    #                 = exacta[a,b] * pi[c] / (1 - pi[a] - pi[b])
    remain2 = np.maximum(1.0 - pi[:, None] - pi[None, :], eps)
    trifecta = exacta[:, :, None] * pi[None, None, :] / remain2[:, :, None]

    # a==b, b==c, a==c のエントリをゼロに
    idx = np.arange(n)
    trifecta[idx, idx, :] = 0.0
    trifecta[:, idx, idx] = 0.0
    trifecta[idx, :, idx] = 0.0

    # ワイド(i,j) = Σ_k の6通り順列の合計
    # s1[i,j] = Σ_k trifecta[i,j,k]  (i→j→kの順)
    # s2[i,j] = Σ_k trifecta[i,k,j]
    # s3[i,j] = s1[j,i]               (j→i→kの順)
    # s4[i,j] = s2[j,i]               (j→k→iの順)
    # s5[i,j] = Σ_k trifecta[k,i,j]
    # s6[i,j] = Σ_k trifecta[k,j,i]
    s1 = trifecta.sum(axis=2)
    s2 = trifecta.sum(axis=1)
    s5 = trifecta.sum(axis=0)
    s6 = trifecta.transpose(0, 2, 1).sum(axis=0)
    wide = s1 + s2 + s1.T + s2.T + s5 + s6
    np.fill_diagonal(wide, 0.0)

    return umaren, wide


# ---------------------------------------------------------------------------
# ペア DataFrame 構築
# ---------------------------------------------------------------------------

def build_pair_df(df: pd.DataFrame,
                  umaren_payoffs: dict,
                  wide_payoffs: dict) -> pd.DataFrame:
    """予測結果 df からペアごとの確率・払い戻しを持つ DataFrame を生成する。"""
    rows = []
    for race_id, group in df.groupby("race_id"):
        n = len(group)
        if n < 3:
            continue

        scores    = group["predicted_score"].values.astype(float)
        win_rates = softmax(scores)
        u_probs, w_probs = compute_pair_probs(win_rates)

        horse_nums = group["horse_number"].values
        ranks      = group["rank"].values
        race_u = umaren_payoffs.get(race_id, {})
        race_w = wide_payoffs.get(race_id, {})

        for ii in range(n):
            for jj in range(ii + 1, n):
                hi = int(horse_nums[ii])
                hj = int(horse_nums[jj])
                ri = int(ranks[ii])
                rj = int(ranks[jj])
                key = (min(hi, hj), max(hi, hj))

                is_umaren = {ri, rj} == {1, 2}
                is_wide   = ri <= 3 and rj <= 3

                rows.append({
                    "race_id":      race_id,
                    "umaren_prob":  float(u_probs[ii, jj]),
                    "wide_prob":    float(w_probs[ii, jj]),
                    "is_umaren":    is_umaren,
                    "is_wide":      is_wide,
                    "umaren_pay":   race_u.get(key),
                    "wide_pay":     race_w.get(key),
                })

    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# ROI 計算
# ---------------------------------------------------------------------------

def calc_roi(pair_df: pd.DataFrame, bet_col: str, hit_col: str,
             pay_col: str, threshold: float,
             race_budget: float = 100.0) -> tuple[float, int]:
    """
    threshold 超のペアに race_budget を均等配分し ROI を返す。
    """
    bets = pair_df[pair_df[bet_col] > threshold].copy()
    if bets.empty:
        return 0.0, 0

    counts = bets.groupby("race_id")[bet_col].transform("count")
    bets["bet_amount"] = race_budget / counts
    bets["ret"] = np.where(
        bets[hit_col] & bets[pay_col].notna(),
        bets["bet_amount"] * bets[pay_col],
        0.0,
    )

    bet_races       = bets["race_id"].nunique()
    total_invest    = bet_races * race_budget
    total_return    = bets["ret"].sum()
    roi = (total_return / total_invest) * 100 if total_invest > 0 else 0.0
    return roi, bet_races


# ---------------------------------------------------------------------------
# 1試行
# ---------------------------------------------------------------------------

def run_trial(trial_idx: int, train_df: pd.DataFrame, unseen_df: pd.DataFrame,
              features: list, seed: int,
              umaren_payoffs: dict, wide_payoffs: dict) -> dict:

    unique_races = sorted(train_df["race_id"].unique())
    split_idx    = int(len(unique_races) * 0.8)
    t_df = train_df[train_df["race_id"].isin(set(unique_races[:split_idx]))].copy()
    v_df = train_df[train_df["race_id"].isin(set(unique_races[split_idx:]))].copy()

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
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

    # ペア確率・払い戻しを持つ DataFrame を1回だけ構築（Optuna外）
    pair_df = build_pair_df(df, umaren_payoffs, wide_payoffs)

    all_races  = sorted(df["race_id"].unique())
    split      = len(all_races) // 2
    opt_races  = set(all_races[:split])
    test_races = set(all_races[split:])
    total_races = len(all_races)

    opt_pair  = pair_df[pair_df["race_id"].isin(opt_races)]
    test_pair = pair_df[pair_df["race_id"].isin(test_races)]

    study = optuna.create_study(
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=seed),
    )

    def objective(trial):
        u_t = trial.suggest_float("umaren_threshold", 0.01, 0.30)
        w_t = trial.suggest_float("wide_threshold",   0.05, 0.50)

        u_roi, u_races = calc_roi(opt_pair, "umaren_prob", "is_umaren", "umaren_pay", u_t)
        w_roi, w_races = calc_roi(opt_pair, "wide_prob",   "is_wide",   "wide_pay",   w_t)

        # 参加率制約（どちらも25%以上）
        if u_races < total_races * 0.25 or w_races < total_races * 0.25:
            return 0.0
        return (u_roi + w_roi) / 2  # 馬連・ワイドの平均ROIを最大化

    study.optimize(objective, n_trials=60)

    bp = study.best_params
    u_roi, u_races = calc_roi(test_pair, "umaren_prob", "is_umaren", "umaren_pay", bp["umaren_threshold"])
    w_roi, w_races = calc_roi(test_pair, "wide_prob",   "is_wide",   "wide_pay",   bp["wide_threshold"])
    test_n = len(test_races)

    return {
        "trial":         trial_idx + 1,
        "seed":          seed,
        "umaren_roi":    u_roi,
        "wide_roi":      w_roi,
        "avg_roi":       (u_roi + w_roi) / 2,
        "umaren_part":   u_races / test_n * 100,
        "wide_part":     w_races / test_n * 100,
        "best_params":   bp,
    }


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(n_trials: int = 20, base_seed: int = 42):
    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]

    print("payoff 読み込み中...")
    umaren_payoffs, wide_payoffs = load_pair_payoffs(DATA_PATH)
    print(f"  馬連: {len(umaren_payoffs)}件  ワイド: {len(wide_payoffs)}件")

    print(f"\n学習: {train_df['race_id'].nunique()} レース / "
          f"未知: {unseen_df['race_id'].nunique()} レース")
    print(f"特徴量数: {len(features)}  試行回数: {n_trials}\n")

    seeds = [base_seed + i for i in range(n_trials)]
    results = [None] * n_trials

    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(
                run_trial, i, train_df, unseen_df, features, seeds[i],
                umaren_payoffs, wide_payoffs
            ): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r["trial"] - 1] = r
            print(f"[Trial {r['trial']:>2}/{n_trials}] seed={r['seed']}  "
                  f"馬連={r['umaren_roi']:.2f}%({r['umaren_part']:.1f}%)  "
                  f"ワイド={r['wide_roi']:.2f}%({r['wide_part']:.1f}%)  "
                  f"平均={r['avg_roi']:.2f}%")

    u_rois = [r["umaren_roi"] for r in results]
    w_rois = [r["wide_roi"]   for r in results]
    a_rois = [r["avg_roi"]    for r in results]

    print(f"\n{'='*60}")
    print(f"【馬連】平均ROI: {np.mean(u_rois):.2f}% ± {np.std(u_rois):.2f}%  "
          f"min/max: {np.min(u_rois):.2f}% / {np.max(u_rois):.2f}%")
    print(f"【ワイド】平均ROI: {np.mean(w_rois):.2f}% ± {np.std(w_rois):.2f}%  "
          f"min/max: {np.min(w_rois):.2f}% / {np.max(w_rois):.2f}%")
    print(f"【平均】ROI: {np.mean(a_rois):.2f}% ± {np.std(a_rois):.2f}%")
    print(f"{'='*60}")
    print(f"\n比較: 単勝ベースライン 89.99%  /  複勝v1 92.50%")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=20)
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
