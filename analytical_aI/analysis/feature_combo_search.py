"""
全候補特徴量の組み合わせ最適化（2段階ハイブリッド探索）

Phase 1: Sequential Forward Selection（逐次前向き選択）
  - 評価指標: NDCG@3（ROIより安定・高速）
  - 空集合から、追加するとNDCG@3が最大になる特徴量を1つずつ貪欲に追加。
  - inner Optuna なし → モデル予測→NDCG計算のみで ~50倍高速。
  - NDCG stdはROI stdより小さく、真の改善を判別しやすい。
  - NDCG@3が改善しなくなった時点で停止し、良い初期解を高速特定する。

Phase 2: Optuna TPE（Bayesian最適化）
  - 評価指標: ROI（直接最適化）
  - Phase 1 の結果を warm start としてキューに投入。
  - n_seeds=10, inner_optuna=80 で精密評価。
  - outer_trials=60 試行、TPESampler で有望領域を集中探索。

最終評価: evaluate.py（別スクリプト）
  - 20 seeds × 60 inner Optuna で精密なROI測定。

速度目安:
  Phase1: 約2〜5分（候補数×追加ラウンド数に依存、旧比 ~50倍高速）
  Phase2: 約45〜60分（60試行 × ~15秒/試行 × n_jobs=2）

kill安全機能:
  Phase2 新ベスト発見時に logs/combo_best_so_far.json へ即時保存。
  途中kill後も cat logs/combo_best_so_far.json で最良結果を確認可能。
"""
import sys
import os
import json
import datetime
import threading
from pathlib import Path
import numpy as np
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
from analytical_aI.data.preprocessor import CAT_COLS, ALL_CANDIDATE_COLS, FEATURE_COLS
from analytical_aI.data.chrono import chrono_races

optuna.logging.set_verbosity(optuna.logging.WARNING)

# combo search で最適と判明済みの固定特徴量（常に含める）
FIXED_FEATURES = FEATURE_COLS

# 今回探索する新候補特徴量
# 20260714 出走間隔・母父産駒勝率は combo v4 で全不採用（91.12% < 91.10%改善なし、logs/20260714_1200_combo_v4_days_maternal.md）
# 20260920 乗り替わりの質（jockey_change_upgrade）は不採用（ROI 89.07% < 91.10%、logs/20260920_1200_jockey_change_upgrade.md）
# 20260920 Phase1で4つ選出されたが Phase2 ROI では全て悪化・不採用（ベースライン95.57% > 各候補追加版）
#   logs/nohup_combo_domain_batch1_phase1only_20260920.out, logs/nohup_combo_domain_batch1_phase2_20260920.out
# 20260921 horse_weight_trend_3m/weighted は共に不採用（89.35%/89.47% < 91.10%）
#   logs/nohup_combo_weight_trend_3m_20260921.out, logs/nohup_combo_weight_trend_weighted_20260921.out
# 20260921 季節×性別・季節×馬齢は不採用（90.00%/89.93% < 91.10%）
#   logs/20260921_1216_seasonal_interaction_rejected_and_leak_bug.md
# ドメイン知識レポート由来の候補（計11個）は全て評価済み・不採用。次のテーマ着手までは空にしておく
NEW_CANDIDATES: list[str] = []

CANDIDATE_FEATURES = ALL_CANDIDATE_COLS

# ---------------------------------------------------------------------------
# 評価結果の永続キャッシュ（JSONL）
# ---------------------------------------------------------------------------
RESULTS_LOG_PATH = Path(__file__).parent.parent.parent / "logs" / "combo_results.jsonl"

_eval_cache: dict = {}   # frozenset(features) → (mean_roi, std_roi)
_cache_lock = threading.Lock()


def _load_eval_cache() -> int:
    """起動時に JSONL から評価済み結果を読み込む。読み込んだ件数を返す。"""
    if not RESULTS_LOG_PATH.exists():
        return 0
    count = 0
    with open(RESULTS_LOG_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                key = frozenset(entry["features"])
                _eval_cache[key] = (entry["mean_roi"], entry["std_roi"])
                count += 1
            except (json.JSONDecodeError, KeyError):
                pass
    return count


def _append_eval_result(features: list, mean_roi: float, std_roi: float):
    """評価結果を JSONL に追記する（スレッドセーフ）。"""
    entry = {
        "features": sorted(features),
        "mean_roi": round(mean_roi, 4),
        "std_roi": round(std_roi, 4),
        "n_features": len(features),
        "saved_at": datetime.datetime.now().isoformat(),
    }
    RESULTS_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with _cache_lock:
        with open(RESULTS_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def softmax(x):
    e_x = np.exp(x - np.max(x))
    return e_x / e_x.sum()


def ndcg_at_k(labels: np.ndarray, scores: np.ndarray, k: int = 3) -> float:
    """1レース分のNDCG@kを計算"""
    if len(labels) == 0:
        return 0.0
    sorted_idx = np.argsort(scores)[::-1]
    sorted_labels = labels[sorted_idx]
    dcg = sum((2.0 ** float(l) - 1) / np.log2(i + 2) for i, l in enumerate(sorted_labels[:k]))
    ideal = np.sort(labels)[::-1]
    idcg = sum((2.0 ** float(l) - 1) / np.log2(i + 2) for i, l in enumerate(ideal[:k]))
    return dcg / idcg if idcg > 0 else 0.0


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


def run_single_seed(seed, train_df, unseen_df, features, inner_optuna_trials):
    unique_races = chrono_races(train_df)
    split_idx = int(len(unique_races) * 0.8)
    train_races = set(unique_races[:split_idx])
    val_races   = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)].copy()
    v_df = train_df[train_df['race_id'].isin(val_races)].copy()

    cat_features = [f for f in CAT_COLS if f in features]

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        **BEST_HP,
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


def run_single_seed_fast(seed, train_df, unseen_df, features):
    """NDCG@3 + Precision@1 で高速評価（inner Optuna なし）"""
    unique_races = chrono_races(train_df)
    split_idx = int(len(unique_races) * 0.8)
    train_races = set(unique_races[:split_idx])
    val_races   = set(unique_races[split_idx:])

    t_df = train_df[train_df['race_id'].isin(train_races)].copy()
    v_df = train_df[train_df['race_id'].isin(val_races)].copy()

    cat_features = [f for f in CAT_COLS if f in features]

    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", boosting_type="gbdt",
        n_estimators=1000, importance_type="gain", random_state=seed, n_jobs=1,
        **BEST_HP,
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

    ndcg_scores = []
    p1_scores = []
    for _, group in df.groupby('race_id'):
        labels = group['label'].values
        scores = group['predicted_score'].values
        ndcg_scores.append(ndcg_at_k(labels, scores, k=3))
        p1_scores.append(1.0 if labels[np.argmax(scores)] == 3 else 0.0)

    return float(np.mean(ndcg_scores)), float(np.mean(p1_scores))


NDCG_RESULTS_LOG_PATH = Path(__file__).parent.parent.parent / "logs" / "combo_results_ndcg.jsonl"
_eval_cache_fast: dict = {}


def _load_ndcg_cache() -> int:
    if not NDCG_RESULTS_LOG_PATH.exists():
        return 0
    count = 0
    with open(NDCG_RESULTS_LOG_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                key = frozenset(entry["features"])
                _eval_cache_fast[key] = (entry["mean_ndcg"], entry["std_ndcg"])
                count += 1
            except (json.JSONDecodeError, KeyError):
                pass
    return count


def _append_ndcg_result(features: list, mean_ndcg: float, std_ndcg: float, mean_p1: float):
    entry = {
        "features": sorted(features),
        "mean_ndcg": round(mean_ndcg, 6),
        "std_ndcg": round(std_ndcg, 6),
        "mean_p1": round(mean_p1, 4),
        "n_features": len(features),
        "saved_at": datetime.datetime.now().isoformat(),
    }
    NDCG_RESULTS_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with _cache_lock:
        with open(NDCG_RESULTS_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")


def evaluate_combo_fast(train_df, unseen_df, features, n_seeds):
    """高速評価：NDCG@3 + Precision@1（inner Optuna なし）。評価済みはキャッシュから即返却。"""
    cache_key = frozenset(features)
    with _cache_lock:
        if cache_key in _eval_cache_fast:
            return _eval_cache_fast[cache_key]

    seeds = [42 + i for i in range(n_seeds)]
    with ThreadPoolExecutor(max_workers=n_seeds) as executor:
        futures = {
            executor.submit(run_single_seed_fast, s, train_df, unseen_df, features): s
            for s in seeds
        }
        results = [f.result() for f in as_completed(futures)]

    ndcg_vals = [r[0] for r in results]
    p1_vals   = [r[1] for r in results]
    mean_ndcg = float(np.mean(ndcg_vals))
    std_ndcg  = float(np.std(ndcg_vals))
    mean_p1   = float(np.mean(p1_vals))

    with _cache_lock:
        _eval_cache_fast[cache_key] = (mean_ndcg, std_ndcg)
    _append_ndcg_result(features, mean_ndcg, std_ndcg, mean_p1)

    return mean_ndcg, std_ndcg


def evaluate_combo(train_df, unseen_df, features, n_seeds, inner_optuna):
    """n_seeds を並列実行して平均ROIと標準偏差を返す。評価済みはキャッシュから即返却。"""
    cache_key = frozenset(features)
    with _cache_lock:
        if cache_key in _eval_cache:
            return _eval_cache[cache_key]

    seeds = [42 + i for i in range(n_seeds)]
    with ThreadPoolExecutor(max_workers=n_seeds) as executor:
        futures = {
            executor.submit(run_single_seed, s, train_df, unseen_df, features, inner_optuna): s
            for s in seeds
        }
        rois = [f.result() for f in as_completed(futures)]
    mean_roi, std_roi = float(np.mean(rois)), float(np.std(rois))

    with _cache_lock:
        _eval_cache[cache_key] = (mean_roi, std_roi)
    _append_eval_result(features, mean_roi, std_roi)

    return mean_roi, std_roi


# ---------------------------------------------------------------------------
# Phase 1: Sequential Forward Selection（逐次前向き選択）
# ---------------------------------------------------------------------------

def sequential_forward_selection(train_df, unseen_df, available, n_seeds=5, fixed=None, reject_k=1.0):
    """
    fixed を起点に、available から追加するとNDCG@3が最も高くなる特徴量を1つずつ追加する。
    評価指標はNDCG@3（inner Optuna なし・高速）。最終ROI検証は evaluate.py で行う。

    打ち切り条件（std ベース）:
        ラウンドベストが best_score - reject_k × best_std を下回った場合のみ終了。
        stdが小さいNDCGでは閾値が締まるため、ROIより確実な打ち切り判定が可能。
    """
    selected = list(fixed) if fixed else []
    remaining = list(available)
    best_score = -np.inf
    best_std = 0.0
    round_num = 0

    print("\n" + "=" * 60)
    print("Phase 1: Sequential Forward Selection  [評価指標: NDCG@3]")
    print(f"  固定特徴量: {len(selected)}個  新候補: {len(remaining)}個  n_seeds={n_seeds}")
    print(f"  打ち切り条件: best_ndcg - {reject_k} × std を下回った時のみ終了（動的閾値）")
    print("=" * 60)

    if selected:
        best_score, best_std = evaluate_combo_fast(train_df, unseen_df, selected, n_seeds)
        print(f"  固定特徴量のベースライン NDCG@3={best_score:.6f} ± {best_std:.6f}")

    while remaining:
        round_num += 1

        def _eval_candidate(feat):
            candidate = selected + [feat]
            if len(candidate) < 3:
                return feat, -np.inf, 0.0
            mean_ndcg, std_ndcg = evaluate_combo_fast(train_df, unseen_df, candidate, n_seeds)
            return feat, mean_ndcg, std_ndcg

        with ThreadPoolExecutor(max_workers=min(len(remaining), 4)) as executor:
            futures = [executor.submit(_eval_candidate, feat) for feat in remaining]
            round_results = [f.result() for f in as_completed(futures)]

        round_best_feat, round_best_score, round_best_std = max(round_results, key=lambda x: x[1])

        reject_threshold = best_score - reject_k * best_std
        if round_best_score < reject_threshold:
            print(f"  Round {round_num}: 明確な劣化（{round_best_score:.6f} < {best_score:.6f} - {reject_k}×{best_std:.6f} = {reject_threshold:.6f}）→ 終了")
            break

        selected.append(round_best_feat)
        remaining.remove(round_best_feat)
        if round_best_score > best_score:
            best_score, best_std = round_best_score, round_best_std
        print(f"  Round {round_num:>2}: +{round_best_feat:<40} NDCG@3={round_best_score:.6f} ± {round_best_std:.6f}  計{len(selected)}特徴量")

    print(f"\nPhase 1 完了: NDCG@3={best_score:.6f}  特徴量数={len(selected)}")
    print(f"  選択特徴量: {selected}")
    return selected, best_score


# ---------------------------------------------------------------------------
# Phase 2: Optuna TPE（Bayesian最適化）
# ---------------------------------------------------------------------------

BEST_RESULT_PATH = Path(__file__).parent.parent.parent / "logs" / "combo_best_so_far.json"


def _save_best(result: dict):
    """新ベスト発見時にJSONへ即時保存（kill後も参照可能）"""
    result["saved_at"] = datetime.datetime.now().isoformat()
    BEST_RESULT_PATH.parent.mkdir(parents=True, exist_ok=True)
    BEST_RESULT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2))


def run_optuna_search(train_df, unseen_df, available, warm_start_features,
                      outer_trials=60, n_seeds=10, inner_optuna=30, fixed=None,
                      phase2_jobs=2):
    """
    Optuna TPE で特徴量の包含/除外を最適化。
    fixed は常に含め、available（新候補）のみ探索する。
    warm_start_features を最初の試行としてキューに投入する。

    試行数は候補数に応じて自動調整: min(outer_trials, 5 * 2^N)
    候補4個 → 80試行、候補6個 → 60試行（上限）
    phase2_jobs: Optuna の並列試行数（TPEは逐次が理想だが少数なら効果あり）
    新ベスト発見時は logs/combo_best_so_far.json に即時保存 → kill後も確認可能
    """
    fixed = list(fixed) if fixed else []
    # 唯一の組み合わせ数を上限にする（重複試行を避ける）
    max_unique = 2 ** len(available)
    effective_trials = min(outer_trials, max(30, 5 * max_unique), max_unique)
    trial_results = []
    p2_lock = threading.Lock()

    def objective(trial):
        new = [f for f in available if trial.suggest_categorical(f'use_{f}', [True, False])]
        features = fixed + new
        if len(features) < 5:
            return 0.0

        # evaluate_combo 内でグローバルキャッシュ確認・JSONL追記まで行う
        cached_before = frozenset(features) in _eval_cache
        mean_roi, std_roi = evaluate_combo(train_df, unseen_df, features, n_seeds, inner_optuna)
        cached = cached_before

        with p2_lock:
            is_best = not trial_results or mean_roi > max(r['roi'] for r in trial_results)
            marker = " ★ 新ベスト" if is_best else ""
            cached_marker = " (cached)" if cached else ""
            print(
                f"  [Trial {trial.number+1:>3}/{effective_trials}] "
                f"ROI={mean_roi:.2f}% ± {std_roi:.2f}%  "
                f"特徴量={len(features)}{marker}{cached_marker}"
            )
            if is_best:
                entry = {'trial': trial.number + 1, 'features': features[:], 'roi': mean_roi, 'std': std_roi}
                _save_best(entry)
                print(f"    → {features}")
            trial_results.append({'trial': trial.number + 1, 'features': features[:], 'roi': mean_roi, 'std': std_roi})

        return mean_roi

    study = optuna.create_study(
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=42),
    )

    if warm_start_features:
        warm_params = {f'use_{f}': (f in warm_start_features) for f in available}
        study.enqueue_trial(warm_params)
        print(f"  Warm start: Phase1特徴量セット（固定{len(fixed)}個 + 新候補{len(warm_start_features) - len(fixed)}個）を先頭試行として投入")
        print(f"  Phase2 試行数: {effective_trials}（候補{len(available)}個から自動調整）  並列: {phase2_jobs}workers")

    study.optimize(objective, n_trials=effective_trials, n_jobs=phase2_jobs)

    return trial_results


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------

def main(
    phase1_seeds=5,
    phase2_trials=60,
    phase2_seeds=10,
    phase2_inner=80,
    phase2_jobs=2,
    reject_k=1.0,
):
    cached_count = _load_eval_cache()
    if cached_count:
        print(f"✅ ROIキャッシュ読み込み: {cached_count}件（logs/combo_results.jsonl）")
    ndcg_cached = _load_ndcg_cache()
    if ndcg_cached:
        print(f"✅ NDCGキャッシュ読み込み: {ndcg_cached}件（logs/combo_results_ndcg.jsonl）→ 評価済みはスキップ")

    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)

    fixed     = [f for f in FIXED_FEATURES   if f in train_df.columns]
    new_cands = [f for f in NEW_CANDIDATES   if f in train_df.columns]
    print(f"\n固定特徴量: {len(fixed)}個")
    print(f"  {fixed}")
    print(f"\n新候補特徴量: {len(new_cands)}個")
    print(f"  {new_cands}")
    effective_phase2 = min(phase2_trials, max(30, 5 * (2 ** len(new_cands))))
    print(f"\nPhase1設定: n_seeds={phase1_seeds}（評価指標: NDCG@3）")
    print(f"Phase2設定: outer_trials={effective_phase2}（候補{len(new_cands)}個から自動調整）, n_seeds={phase2_seeds}, inner_optuna={phase2_inner}")

    # --- Phase 1 ---
    phase1_features, phase1_score = sequential_forward_selection(
        train_df, unseen_df, new_cands,
        n_seeds=phase1_seeds,
        fixed=fixed,
        reject_k=reject_k,
    )

    # --- Phase 2 ---
    print("\n" + "=" * 60)
    print("Phase 2: Optuna TPE（Bayesian最適化）")
    print("=" * 60)
    trial_results = run_optuna_search(
        train_df, unseen_df, new_cands,
        warm_start_features=phase1_features,
        outer_trials=phase2_trials,
        n_seeds=phase2_seeds,
        inner_optuna=phase2_inner,
        fixed=fixed,
        phase2_jobs=phase2_jobs,
    )

    # --- 結果出力 ---
    top = sorted(trial_results, key=lambda x: x['roi'], reverse=True)[:10]

    print("\n" + "=" * 60)
    print("TOP 10 特徴量セット（Phase 2）")
    print("=" * 60)
    for i, r in enumerate(top, 1):
        print(f"\n[{i}位] ROI={r['roi']:.2f}% ± {r['std']:.2f}%  特徴量数={len(r['features'])}")
        print(f"  {r['features']}")

    # Phase1 と Phase2 の両方のベストを比較
    all_results = [{'features': phase1_features, 'roi': phase1_score, 'std': 0.0, 'phase': 'Phase1(NDCG)'}]
    for r in trial_results:
        all_results.append({**r, 'phase': 'Phase2'})
    overall_best = max(all_results, key=lambda x: x['roi'])

    print(f"\n{'='*60}")
    print(f"総合ベスト ({overall_best.get('phase', '')})")
    print(f"  ROI      : {overall_best['roi']:.2f}%")
    print(f"  特徴量数 : {len(overall_best['features'])}")
    print(f"{'='*60}")
    print("\n>>> FEATURE_COLS にコピーしてください <<<")
    print(overall_best['features'])


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="全候補特徴量の組み合わせ最適化（2段階ハイブリッド探索）")
    parser.add_argument("--phase1-seeds",  type=int,   default=5,   help="Phase1のシード数（評価指標: NDCG@3）")
    parser.add_argument("--phase2-trials", type=int,   default=60,  help="Phase2のOuter試行数")
    parser.add_argument("--phase2-seeds",  type=int,   default=10,  help="Phase2のシード数")
    parser.add_argument("--phase2-inner",  type=int,   default=80,  help="Phase2の内部Optuna試行数（評価指標: ROI）")
    parser.add_argument("--phase2-jobs",   type=int,   default=2,   help="Phase2のOptuna並列試行数")
    parser.add_argument("--reject-k",      type=float, default=1.0, help="Phase1打ち切り閾値（best_ndcg - k×std 未満で打ち切り）")
    args = parser.parse_args()
    main(
        phase1_seeds=args.phase1_seeds,
        phase2_trials=args.phase2_trials,
        phase2_seeds=args.phase2_seeds,
        phase2_inner=args.phase2_inner,
        phase2_jobs=args.phase2_jobs,
        reject_k=args.reject_k,
    )
