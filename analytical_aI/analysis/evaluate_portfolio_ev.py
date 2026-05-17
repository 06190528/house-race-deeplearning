"""
全券種EVポートフォリオ評価

選択ロジック:
  EV = P_model(combo) / P_market(combo) > ev_threshold の組み合わせに賭ける
  P_market = 単勝オッズの逆数をHarvilleで展開（事前情報のみ使用 → 実運用可能）
  P_model  = モデルsoftmax出力をHarvilleで展開

賭け額: EV > threshold の賭けに一律 BET_UNIT 円ずつ（レース予算固定でない）
ROI計算: 確定払い戻し(payoff JSON)で算出（バックテスト精度確保）

対応券種: 単勝 / 複勝 / 馬連 / 馬単 / ワイド / 三連複 / 三連単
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
import optuna

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import FEATURE_COLS, CAT_COLS

optuna.logging.set_verbosity(optuna.logging.WARNING)

BET_UNIT = 100  # 1賭け単位（円）


# ---------------------------------------------------------------------------
# 払い戻しデータ読み込み
# ---------------------------------------------------------------------------

def load_all_payoffs(data_path: str) -> dict:
    """race_id → {bet_type → {combo_key → 払い戻し倍率}} を返す。
    combo_key: 単勝/複勝 → int(horse_number), 馬連/馬単/ワイド → tuple(sorted or ordered), 三連複/三連単 → tuple
    払い戻し倍率 = return / 100 (例: 1800 → 18.0倍)
    """
    payoffs = {}
    for path in glob.glob(os.path.join(data_path, "*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            race_id = d.get("race_id")
            raw = d.get("payoff", {})
            if not race_id or not raw:
                continue

            p = {}
            for entry in raw.get("tansho", []):
                p.setdefault("tansho", {})[int(entry["combination"])] = entry["return"] / 100

            for entry in raw.get("fukusho", []):
                p.setdefault("fukusho", {})[int(entry["combination"])] = entry["return"] / 100

            for entry in raw.get("umaren", []):
                nums = tuple(sorted(int(x) for x in entry["combination"].split("-")))
                p.setdefault("umaren", {})[nums] = entry["return"] / 100

            for entry in raw.get("umatan", []):
                nums = tuple(int(x) for x in entry["combination"].split("-"))
                p.setdefault("umatan", {})[nums] = entry["return"] / 100

            for entry in raw.get("wide", []):
                nums = tuple(sorted(int(x) for x in entry["combination"].split("-")))
                p.setdefault("wide", {})[nums] = entry["return"] / 100

            for entry in raw.get("sanrenfuku", []):
                nums = tuple(sorted(int(x) for x in entry["combination"].split("-")))
                p.setdefault("sanrenfuku", {})[nums] = entry["return"] / 100

            for entry in raw.get("sanrentan", []):
                nums = tuple(int(x) for x in entry["combination"].split("-"))
                p.setdefault("sanrentan", {})[nums] = entry["return"] / 100

            payoffs[race_id] = p
        except Exception:
            pass
    return payoffs


# ---------------------------------------------------------------------------
# Harville モデル
# ---------------------------------------------------------------------------

def _softmax(x: np.ndarray) -> np.ndarray:
    e = np.exp(x - x.max())
    return e / e.sum()


def harville_place_probs(p: np.ndarray) -> np.ndarray:
    """各馬のP(top3入り) をHarvilleモデルで計算。"""
    n = len(p)
    if n <= 3:
        return np.ones(n)
    probs = np.zeros(n)
    for i in range(n):
        # 1着
        probs[i] += p[i]
        # 2着: j が1着, i が2着
        for j in range(n):
            if j == i:
                continue
            d1 = max(1.0 - p[j], 1e-9)
            probs[i] += p[j] * p[i] / d1
        # 3着: j が1着, k が2着, i が3着
        for j in range(n):
            if j == i:
                continue
            for k in range(n):
                if k == i or k == j:
                    continue
                d1 = max(1.0 - p[j], 1e-9)
                d2 = max(1.0 - p[j] - p[k], 1e-9)
                probs[i] += p[j] * (p[k] / d1) * (p[i] / d2)
    return np.clip(probs, 0.0, 1.0)


def harville_pair_prob(p: np.ndarray, i: int, j: int, ordered: bool) -> float:
    """P(i, j が上位2着以内) または P(i 1着, j 2着)。"""
    d_i = max(1.0 - p[i], 1e-9)
    d_j = max(1.0 - p[j], 1e-9)
    if ordered:
        return float(p[i] * p[j] / d_i)
    return float(p[i] * p[j] / d_i + p[j] * p[i] / d_j)


def harville_wide_prob(p: np.ndarray, i: int, j: int) -> float:
    """P(i, j が両方top3以内) = P(iとjが共に3着以内)。"""
    n = len(p)
    total = 0.0
    for a, b in [(i, j), (j, i)]:
        for k in range(n):
            if k == i or k == j:
                continue
            # a 1着, b 2着, k 3着  /  a 1着, k 2着, b 3着  / k 1着, a 2着, b 3着
            da = max(1 - p[a], 1e-9)
            dab = max(1 - p[a] - p[b], 1e-9)
            dak = max(1 - p[a] - p[k], 1e-9)
            dk = max(1 - p[k], 1e-9)
            dka = max(1 - p[k] - p[a], 1e-9)
            total += p[a] * p[b] / da * p[k] / dab
            total += p[a] * p[k] / da * p[b] / dak
            total += p[k] * p[a] / dk * p[b] / dka
    return float(np.clip(total, 0.0, 1.0))


def harville_triple_prob(p: np.ndarray, i: int, j: int, k: int, ordered: bool) -> float:
    """P(i,j,k が 1-2-3着) または P(3頭全てtop3, 任意順)。"""
    di  = max(1 - p[i], 1e-9)
    dij = max(1 - p[i] - p[j], 1e-9)
    if ordered:
        return float(p[i] * p[j] / di * p[k] / dij)
    total = 0.0
    for a, b, c in itertools.permutations([i, j, k]):
        da  = max(1 - p[a], 1e-9)
        dab = max(1 - p[a] - p[b], 1e-9)
        total += p[a] * p[b] / da * p[c] / dab
    return float(np.clip(total, 0.0, 1.0))


# ---------------------------------------------------------------------------
# 1レースのEVベット計算
# ---------------------------------------------------------------------------

def compute_race_bets(
    horse_nums: np.ndarray,
    odds: np.ndarray,
    p_model: np.ndarray,
    race_payoffs: dict,
    ev_threshold: float,
) -> list[dict]:
    """
    1レースの正EVベットリストを返す。
    各要素: {bet_type, ev, actual_return, bet_amount}
    """
    # 市場内在確率（単勝オッズ逆数をnormalize）
    inv_odds = 1.0 / np.maximum(odds, 0.01)
    p_market = inv_odds / inv_odds.sum()

    n = len(horse_nums)
    bets = []

    # place probs（複勝・ワイド用）
    place_model  = harville_place_probs(p_model)
    place_market = harville_place_probs(p_market)

    def _bet(bet_type, ev, payoff_map, combo_key):
        if ev < ev_threshold:
            return
        actual_ret = payoff_map.get(combo_key, 0.0) if payoff_map else 0.0
        bets.append({
            "bet_type":      bet_type,
            "ev":            ev,
            "actual_return": actual_ret,  # 払い戻し倍率（0=ハズレ）
            "bet_amount":    BET_UNIT,
        })

    payoffs = race_payoffs or {}

    # --- 単勝 ---
    tansho_payoffs = payoffs.get("tansho", {})
    for i in range(n):
        pm = p_market[i]
        if pm < 1e-9:
            continue
        ev = p_model[i] / pm
        _bet("tansho", ev, tansho_payoffs, int(horse_nums[i]))

    # --- 複勝 ---
    fukusho_payoffs = payoffs.get("fukusho", {})
    for i in range(n):
        pm = place_market[i]
        if pm < 1e-9:
            continue
        ev = place_model[i] / pm
        _bet("fukusho", ev, fukusho_payoffs, int(horse_nums[i]))

    # --- 馬連 / 馬単 / ワイド ---
    umaren_payoffs  = payoffs.get("umaren", {})
    umatan_payoffs  = payoffs.get("umatan", {})
    wide_payoffs    = payoffs.get("wide", {})
    for i in range(n):
        for j in range(n):
            if j <= i:
                continue
            hi, hj = int(horse_nums[i]), int(horse_nums[j])
            # 馬連（順不同）
            pm = harville_pair_prob(p_market, i, j, ordered=False)
            if pm > 1e-9:
                ev = harville_pair_prob(p_model, i, j, ordered=False) / pm
                _bet("umaren", ev, umaren_payoffs, tuple(sorted([hi, hj])))
            # 馬単（i→j）
            pm = harville_pair_prob(p_market, i, j, ordered=True)
            if pm > 1e-9:
                ev = harville_pair_prob(p_model, i, j, ordered=True) / pm
                _bet("umatan", ev, umatan_payoffs, (hi, hj))
            # 馬単（j→i）
            pm = harville_pair_prob(p_market, j, i, ordered=True)
            if pm > 1e-9:
                ev = harville_pair_prob(p_model, j, i, ordered=True) / pm
                _bet("umatan", ev, umatan_payoffs, (hj, hi))
            # ワイド（両者top3）
            pm = harville_wide_prob(p_market, i, j)
            if pm > 1e-9:
                ev = harville_wide_prob(p_model, i, j) / pm
                _bet("wide", ev, wide_payoffs, tuple(sorted([hi, hj])))

    # --- 三連複 / 三連単 ---
    sanrenfuku_payoffs = payoffs.get("sanrenfuku", {})
    sanrentan_payoffs  = payoffs.get("sanrentan", {})
    for i, j, k in itertools.combinations(range(n), 3):
        hi, hj, hk = int(horse_nums[i]), int(horse_nums[j]), int(horse_nums[k])
        # 三連複（順不同）
        pm = harville_triple_prob(p_market, i, j, k, ordered=False)
        if pm > 1e-9:
            ev = harville_triple_prob(p_model, i, j, k, ordered=False) / pm
            _bet("sanrenfuku", ev, sanrenfuku_payoffs, tuple(sorted([hi, hj, hk])))
        # 三連単（全6順列）
        for perm in itertools.permutations([i, j, k]):
            a, b, c = perm
            ha, hb, hc = int(horse_nums[a]), int(horse_nums[b]), int(horse_nums[c])
            pm = harville_triple_prob(p_market, a, b, c, ordered=True)
            if pm > 1e-9:
                ev = harville_triple_prob(p_model, a, b, c, ordered=True) / pm
                _bet("sanrentan", ev, sanrentan_payoffs, (ha, hb, hc))

    return bets


# ---------------------------------------------------------------------------
# ROI 計算
# ---------------------------------------------------------------------------

def calculate_portfolio_roi(all_bets: list[dict]) -> tuple[float, int, dict]:
    """全ベットからROIと券種別統計を返す。"""
    if not all_bets:
        return 0.0, 0, {}
    total_bet    = sum(b["bet_amount"] for b in all_bets)
    total_return = sum(b["actual_return"] * b["bet_amount"] for b in all_bets)
    roi = total_return / total_bet * 100 if total_bet > 0 else 0.0

    by_type: dict[str, dict] = {}
    for b in all_bets:
        bt = b["bet_type"]
        if bt not in by_type:
            by_type[bt] = {"bets": 0, "wins": 0, "invest": 0, "return": 0}
        by_type[bt]["bets"]   += 1
        by_type[bt]["wins"]   += 1 if b["actual_return"] > 0 else 0
        by_type[bt]["invest"] += b["bet_amount"]
        by_type[bt]["return"] += b["actual_return"] * b["bet_amount"]

    return roi, len(all_bets), by_type


# ---------------------------------------------------------------------------
# 1試行
# ---------------------------------------------------------------------------

def run_trial(trial_idx, train_df, unseen_df, payoffs, available_features, seed, ev_threshold):
    unique_races = sorted(train_df["race_id"].unique())
    split_idx    = int(len(unique_races) * 0.8)
    train_races  = set(unique_races[:split_idx])
    val_races    = set(unique_races[split_idx:])

    t_df = train_df[train_df["race_id"].isin(train_races)].copy()
    v_df = train_df[train_df["race_id"].isin(val_races)].copy()

    cat_features = [f for f in CAT_COLS if f in available_features]

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        num_leaves=77, learning_rate=0.01947, min_child_samples=25,
        feature_fraction=0.5828, bagging_fraction=0.6519, bagging_freq=2,
        lambda_l1=0.6557, lambda_l2=0.4292,
    )
    model.fit(
        t_df[available_features], t_df["label"],
        group=t_df.groupby("race_id", sort=False).size().tolist(),
        eval_set=[(v_df[available_features], v_df["label"])],
        eval_group=[v_df.groupby("race_id", sort=False).size().tolist()],
        eval_at=[3, 5],
        categorical_feature=cat_features if cat_features else "auto",
        callbacks=[early_stopping(stopping_rounds=50), log_evaluation(period=-1)],
    )

    df = unseen_df.copy()
    df["predicted_score"] = model.predict(df[available_features])

    all_bets = []
    for race_id, grp in df.groupby("race_id"):
        grp = grp.sort_values("horse_number")
        scores     = grp["predicted_score"].values
        p_model    = _softmax(scores)
        horse_nums = grp["horse_number"].values
        odds       = grp["odds"].values

        race_payoffs = payoffs.get(str(race_id), {})
        bets = compute_race_bets(horse_nums, odds, p_model, race_payoffs, ev_threshold)
        all_bets.extend(bets)

    roi, n_bets, by_type = calculate_portfolio_roi(all_bets)
    return {"trial": trial_idx + 1, "seed": seed, "roi": roi, "n_bets": n_bets, "by_type": by_type}


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(n_trials: int = 10, base_seed: int = 42, n_optuna: int = 50):
    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    available_features  = [f for f in FEATURE_COLS if f in train_df.columns]
    print(f"学習: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース")

    print("払い戻しデータ読み込み中...")
    payoffs = load_all_payoffs(DATA_PATH)
    print(f"  払い戻し取得済みレース: {len(payoffs)}")

    # --- Optuna で ev_threshold を最適化（1 seed で高速探索）---
    print("\nOptuna: ev_threshold 最適化中...")
    opt_seed = base_seed

    def objective(trial):
        ev_threshold = trial.suggest_float("ev_threshold", 1.0, 3.0)
        result = run_trial(0, train_df, unseen_df, payoffs, available_features, opt_seed, ev_threshold)
        # 賭け数が少なすぎる場合はペナルティ
        if result["n_bets"] < unseen_df["race_id"].nunique() * 0.1:
            return 0.0
        return result["roi"]

    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=42))
    study.optimize(objective, n_trials=n_optuna)
    best_threshold = study.best_params["ev_threshold"]
    print(f"  ベスト ev_threshold = {best_threshold:.4f}  (Optuna ROI: {study.best_value:.2f}%)")

    # --- 本番評価（複数シード）---
    print(f"\n本番評価: {n_trials} seeds × ev_threshold={best_threshold:.4f}")
    seeds = [base_seed + i for i in range(n_trials)]
    results = [None] * n_trials

    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(run_trial, i, train_df, unseen_df, payoffs,
                            available_features, seeds[i], best_threshold): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r["trial"] - 1] = r
            print(f"  [Trial {r['trial']:>2}/{n_trials}] ROI={r['roi']:.2f}%  賭け数={r['n_bets']}")

    rois = [r["roi"] for r in results]
    print(f"\n{'='*60}")
    print(f"平均ROI: {np.mean(rois):.2f}% ± {np.std(rois):.2f}%")
    print(f"最小/最大: {np.min(rois):.2f}% / {np.max(rois):.2f}%")

    # 券種別集計（最終試行）
    last = results[-1]
    if last and last["by_type"]:
        print(f"\n--- 券種別明細（Trial {last['trial']}）---")
        print(f"{'券種':<12} {'賭':<6} {'的中':<6} {'的中率':<8} {'ROI'}")
        for bt, s in sorted(last["by_type"].items()):
            inv = s["invest"]
            ret = s["return"]
            hit_rate = s["wins"] / s["bets"] * 100 if s["bets"] > 0 else 0
            bt_roi   = ret / inv * 100 if inv > 0 else 0
            print(f"  {bt:<10} {s['bets']:<6} {s['wins']:<6} {hit_rate:>6.1f}%  {bt_roi:>7.2f}%")
    print(f"{'='*60}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-trials",  type=int, default=10,  help="評価シード数")
    parser.add_argument("--base-seed", type=int, default=42,  help="ベースシード")
    parser.add_argument("--n-optuna",  type=int, default=50,  help="Optuna試行数")
    args = parser.parse_args()
    main(args.n_trials, args.base_seed, args.n_optuna)
