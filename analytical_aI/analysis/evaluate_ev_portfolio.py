"""
Phase 3: 戦略別ベッティングバックテスト

モデルの上位予測馬に対して各券種・各戦略を適用し、実績払い戻しで ROI を計算する。
EV フィルターは使わず「モデルスコア上位N頭に決め打ち」でどの券種にエッジがあるか検証。

戦略一覧（1レース1単位=100円として計算）:
  tansho_1   : 単勝 上位1頭
  tansho_2   : 単勝 上位2頭 (2点)
  fukusho_1  : 複勝 上位1頭
  fukusho_3  : 複勝 上位3頭 (3点)
  umaren_12  : 馬連 上位2頭ボックス (1点)
  umaren_123 : 馬連 上位3頭ボックス (3点)
  umatan_12  : 馬単 上位1→2頭 (1点)
  umatan_21  : 馬単 上位2→1頭 (1点)
  wide_123   : ワイド 上位3頭ボックス (3点)
  sanrenpuku3: 三連複 上位3頭 (1点)
  sanrenpuku4: 三連複 上位4頭ボックス (4点)
  sanrentan  : 三連単 上位1→2→3頭 (1点)

使い方:
  python -m analytical_aI.analysis.evaluate_ev_portfolio
  python -m analytical_aI.analysis.evaluate_ev_portfolio --n-trials 20
"""
import sys
import os
import json
import glob
import itertools
import numpy as np
import pandas as pd
import lightgbm as lgb
from lightgbm.callback import early_stopping, log_evaluation
from concurrent.futures import ThreadPoolExecutor, as_completed

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS


# ---------------------------------------------------------------------------
# 全券種ペイオフ読み込み
# ---------------------------------------------------------------------------

def _parse_combo(s: str) -> tuple[int, ...]:
    return tuple(int(x) for x in s.split("-"))


def load_all_payoffs(data_path: str) -> dict[str, dict]:
    """race_id → {bet_type → {combination_key → 払い戻し倍率(return/100)}} を返す。"""
    all_payoffs: dict[str, dict] = {}
    for path in glob.glob(os.path.join(data_path, "*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            race_id = d.get("race_id")
            payoff = d.get("payoff", {})
            if not race_id or not payoff:
                continue

            rp: dict = {}
            # 単勝: {horse_num: payout}
            rp["tansho"] = {int(e["combination"]): e["return"] / 100
                            for e in payoff.get("tansho", [])}
            # 複勝: {horse_num: payout}
            rp["fukusho"] = {int(e["combination"]): e["return"] / 100
                             for e in payoff.get("fukusho", [])}
            # 馬連: {tuple(sorted pair): payout}
            rp["umaren"] = {tuple(sorted(_parse_combo(e["combination"]))): e["return"] / 100
                            for e in payoff.get("umaren", [])}
            # 馬単: {(1着,2着): payout}
            rp["umatan"] = {_parse_combo(e["combination"]): e["return"] / 100
                            for e in payoff.get("umatan", [])}
            # ワイド: {tuple(sorted pair): payout}
            rp["wide"] = {tuple(sorted(_parse_combo(e["combination"]))): e["return"] / 100
                          for e in payoff.get("wide", [])}
            # 三連複: {tuple(sorted triple): payout}  ※JSONキーは"sanrenfuku"
            rp["sanrenpuku"] = {tuple(sorted(_parse_combo(e["combination"]))): e["return"] / 100
                                for e in payoff.get("sanrenfuku", [])}
            # 三連単: {(1着,2着,3着): payout}
            rp["sanrentan"] = {_parse_combo(e["combination"]): e["return"] / 100
                               for e in payoff.get("sanrentan", [])}
            all_payoffs[race_id] = rp
        except Exception:
            pass
    return all_payoffs


# ---------------------------------------------------------------------------
# 戦略別バックテスト（1レース分）
# ---------------------------------------------------------------------------

def _bet(race_payoffs: dict, bet_type: str, combo_key) -> float:
    """実績払い戻し倍率を返す。外れた場合は 0.0。"""
    return race_payoffs.get(bet_type, {}).get(combo_key, 0.0)


def compute_race_strategy_returns(horse_nums: np.ndarray,
                                  scores: np.ndarray, race_payoffs: dict) -> dict[str, float]:
    """レース内の各戦略の払い戻し合計を返す（投資額は戦略ごとに別途管理）。"""
    # モデルスコア降順でソート
    order = np.argsort(scores)[::-1]
    top = [int(horse_nums[i]) for i in order]  # 上位から順の馬番リスト

    r: dict[str, float] = {}

    # ---------- 単勝 ----------
    r["tansho_1"] = _bet(race_payoffs, "tansho", top[0])
    r["tansho_2"] = sum(_bet(race_payoffs, "tansho", h) for h in top[:2])

    # ---------- 複勝 ----------
    r["fukusho_1"] = _bet(race_payoffs, "fukusho", top[0])
    r["fukusho_3"] = sum(_bet(race_payoffs, "fukusho", h) for h in top[:3])

    # ---------- 馬連 ----------
    r["umaren_12"] = _bet(race_payoffs, "umaren", tuple(sorted(top[:2])))
    r["umaren_123"] = sum(
        _bet(race_payoffs, "umaren", tuple(sorted(pair)))
        for pair in itertools.combinations(top[:3], 2)
    )

    # ---------- 馬単 ----------
    r["umatan_12"] = _bet(race_payoffs, "umatan", (top[0], top[1]))
    r["umatan_21"] = _bet(race_payoffs, "umatan", (top[1], top[0]))

    # ---------- ワイド ----------
    r["wide_123"] = sum(
        _bet(race_payoffs, "wide", tuple(sorted(pair)))
        for pair in itertools.combinations(top[:3], 2)
    )

    # ---------- 三連複 ----------
    r["sanrenpuku3"] = _bet(race_payoffs, "sanrenpuku", tuple(sorted(top[:3])))
    r["sanrenpuku4"] = sum(
        _bet(race_payoffs, "sanrenpuku", tuple(sorted(triple)))
        for triple in itertools.combinations(top[:4], 3)
    )

    # ---------- 三連単 ----------
    r["sanrentan"] = _bet(race_payoffs, "sanrentan", (top[0], top[1], top[2]))

    return r


# 戦略ごとの投資点数（1レースあたり）
STRATEGY_UNITS = {
    "tansho_1":    1, "tansho_2":    2,
    "fukusho_1":   1, "fukusho_3":   3,
    "umaren_12":   1, "umaren_123":  3,
    "umatan_12":   1, "umatan_21":   1,
    "wide_123":    3,
    "sanrenpuku3": 1, "sanrenpuku4": 4,
    "sanrentan":   1,
}


# ---------------------------------------------------------------------------
# 1試行
# ---------------------------------------------------------------------------

def run_trial(trial_idx: int, train_df: pd.DataFrame, unseen_df: pd.DataFrame,
              features: list[str], seed: int, payoffs: dict) -> dict:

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

    df = unseen_df.copy()
    df["predicted_score"] = model.predict(df[features])

    # 戦略別払い戻し集計
    strategy_returns: dict[str, float] = {s: 0.0 for s in STRATEGY_UNITS}
    bet_races = 0

    for race_id, group in df.groupby("race_id"):
        if race_id not in payoffs:
            continue
        horse_nums = group["horse_number"].values.astype(int)
        scores = group["predicted_score"].values
        if len(horse_nums) < 3:
            continue

        ret = compute_race_strategy_returns(horse_nums, scores, payoffs[race_id])
        for s, v in ret.items():
            strategy_returns[s] += v
        bet_races += 1

    # ROI 計算
    rois = {}
    for s, total_ret in strategy_returns.items():
        invest = bet_races * STRATEGY_UNITS[s]
        rois[s] = total_ret / invest * 100 if invest > 0 else 0.0

    print(f"[Trial {trial_idx+1:>2}] seed={seed}  参加レース={bet_races}")
    return {"trial": trial_idx + 1, "seed": seed, "rois": rois, "bet_races": bet_races}


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(n_trials: int = 10, base_seed: int = 42):
    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    features = [f for f in FEATURE_COLS if f in train_df.columns]

    print("全券種 payoff 読み込み中...")
    payoffs = load_all_payoffs(DATA_PATH)
    print(f"  {len(payoffs)} レース分のペイオフデータ取得")
    print(f"\n学習: {train_df['race_id'].nunique()} レース / "
          f"未知: {unseen_df['race_id'].nunique()} レース  試行数={n_trials}\n")

    seeds = [base_seed + i for i in range(n_trials)]
    results = [None] * n_trials

    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(run_trial, i, train_df, unseen_df, features,
                            seeds[i], payoffs): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r["trial"] - 1] = r

    # 戦略別 ROI 集計（全試行平均）
    all_rois: dict[str, list[float]] = {s: [] for s in STRATEGY_UNITS}
    for r in results:
        for s, roi in r["rois"].items():
            all_rois[s].append(roi)

    print(f"\n{'='*62}")
    print(f"{'戦略':<15} {'平均ROI':>10} {'±std':>8} {'点数/R':>7}")
    print(f"{'-'*62}")
    rows = []
    for s, rois in all_rois.items():
        mean_roi = np.mean(rois)
        std_roi  = np.std(rois)
        units    = STRATEGY_UNITS[s]
        rows.append((mean_roi, s, std_roi, units))
    for mean_roi, s, std_roi, units in sorted(rows, reverse=True):
        print(f"{s:<15} {mean_roi:>9.2f}%  {std_roi:>6.2f}%  {units:>6}点")
    print(f"{'='*62}")
    print(f"\n参考: 控除率80%均一なら完全ランダムで ROI≈80%")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=10)
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.n_trials, args.base_seed)
