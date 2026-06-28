"""
combo_results.jsonl のTOP N組み合わせを evaluate.py 品質で再評価する。
combo search (10seeds/100inner) より精度の高い (20seeds/500inner) で検証。
"""
import sys
import os
import json
import argparse
import numpy as np
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import CAT_COLS
from analytical_aI.analysis.evaluate import run_trial

RESULTS_LOG = Path(__file__).parent.parent.parent / "logs" / "combo_results.jsonl"


def load_top_combos(top_n: int) -> list[dict]:
    seen = set()
    unique = []
    with open(RESULTS_LOG) as f:
        for line in f:
            e = json.loads(line.strip())
            key = frozenset(e["features"])
            if key not in seen:
                seen.add(key)
                unique.append(e)
    unique.sort(key=lambda x: x["mean_roi"], reverse=True)
    return unique[:top_n]


def evaluate_features(features: list, train_df, unseen_df, n_trials: int, base_seed: int) -> dict:
    seeds = [base_seed + i for i in range(n_trials)]
    results = [None] * n_trials
    with ThreadPoolExecutor(max_workers=n_trials) as executor:
        futures = {
            executor.submit(run_trial, i, train_df, unseen_df, features, seeds[i]): i
            for i in range(n_trials)
        }
        for future in as_completed(futures):
            r = future.result()
            results[r["trial"] - 1] = r
    rois = [r["roi"] for r in results]
    return {"mean_roi": float(np.mean(rois)), "std_roi": float(np.std(rois)), "rois": rois}


def main(top_n=10, n_trials=20, base_seed=42):
    print(f"combo_results.jsonl から TOP {top_n} 組み合わせを読み込み中...")
    combos = load_top_combos(top_n)
    print(f"  {len(combos)}件取得\n")

    print("データ読み込み中...")
    train_df, unseen_df = load_and_split_data(DATA_PATH, TRAIN_RATIO)
    print(f"  学習用: {train_df['race_id'].nunique()} レース / 未知: {unseen_df['race_id'].nunique()} レース\n")

    all_results = []
    for rank, combo in enumerate(combos, 1):
        features = combo["features"]
        available = [f for f in features if f in train_df.columns]
        missing = set(features) - set(available)
        if missing:
            print(f"[{rank:>2}] スキップ（列なし: {missing}）")
            continue

        print(f"[{rank:>2}] combo_search ROI={combo['mean_roi']:.2f}%  特徴量数={len(available)}  評価中...")
        res = evaluate_features(available, train_df, unseen_df, n_trials, base_seed)
        marker = " ★" if not all_results or res["mean_roi"] > max(r["eval_roi"] for r in all_results) else ""
        print(f"      → evaluate ROI={res['mean_roi']:.2f}% ± {res['std_roi']:.2f}%{marker}")
        all_results.append({
            "rank": rank,
            "features": available,
            "combo_roi": combo["mean_roi"],
            "eval_roi": res["mean_roi"],
            "eval_std": res["std_roi"],
        })

    all_results.sort(key=lambda x: x["eval_roi"], reverse=True)

    print("\n" + "=" * 60)
    print("evaluate.py 品質での再評価結果（上位順）")
    print("=" * 60)
    for i, r in enumerate(all_results, 1):
        print(f"[{i}位] eval={r['eval_roi']:.2f}% ± {r['eval_std']:.2f}%  combo={r['combo_roi']:.2f}%  特徴量数={len(r['features'])}")

    best = all_results[0]
    print(f"\n>>> ベスト特徴量セット (eval ROI={best['eval_roi']:.2f}%) <<<")
    print(best["features"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--top-n",     type=int, default=10, help="上位何件を再評価するか")
    parser.add_argument("--n-trials",  type=int, default=20, help="evaluate シード数")
    parser.add_argument("--base-seed", type=int, default=42)
    args = parser.parse_args()
    main(args.top_n, args.n_trials, args.base_seed)
