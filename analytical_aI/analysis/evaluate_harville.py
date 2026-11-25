"""
Harville式 馬単評価スクリプト

Harville 公式: P(A→B) = P(A) × P(B) / (1 - P(A))

評価方法:
  - keibaodds_tanpuku.json の最終単勝オッズから正規化勝率を計算
  - 全ペアに Harville 公式を適用し、最高確率ペアに賭ける
  - 実際の馬単確定払い戻し (prize_info['馬単']) で ROI を計算

カバレッジ: keibaodds 有り + race_dates.json に存在する 540 レース（2021-05〜2026-04）
"""

import json
import os
import sys
import numpy as np

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH

KEIBAODDS_PATH = os.path.join(project_root, "data", "keibaodds_tanpuku.json")
RACE_DATES_PATH = os.path.join(project_root, "data", "race_dates.json")
BET_AMOUNT = 100  # 1レースあたり賭け金（円）


def harville_probs(norm_probs: dict) -> dict:
    """P(A→B) = P(A) × P(B) / (1-P(A)) を全ペアで計算。
    Returns: dict { "A-B": probability }
    """
    result = {}
    nums = list(norm_probs.keys())
    for a in nums:
        pa = norm_probs[a]
        if pa >= 0.9999:
            continue
        for b in nums:
            if a == b:
                continue
            pb = norm_probs[b]
            p_ab = pa * pb / (1.0 - pa)
            result[f"{a}-{b}"] = p_ab
    return result


def evaluate(strategy: str = "top1") -> None:
    """
    strategy:
      "top1"   : 各レースで最高 Harville 確率のペアに賭ける（常に参加）
      "top1_th": 各レースで最高確率 > 1/24 のときのみ賭ける
    """
    with open(KEIBAODDS_PATH, encoding="utf-8") as f:
        keibaodds = json.load(f)

    with open(RACE_DATES_PATH, encoding="utf-8") as f:
        race_dates = json.load(f)

    total_bet = 0
    total_return = 0.0
    bet_count = 0
    win_count = 0
    skip_count = 0

    for race_id, race_data in keibaodds.items():
        if race_id not in race_dates:
            continue
        umatan_win = race_data.get("umatan_win")
        if not umatan_win:
            continue

        horses = race_data.get("horses", {})
        if len(horses) < 2:
            continue

        # 正規化勝率を計算
        raw_probs = {}
        for num, h in horses.items():
            odds = h.get("final_odds")
            if odds and odds > 1.0:
                raw_probs[num] = 1.0 / odds

        if len(raw_probs) < 2:
            continue

        overround = sum(raw_probs.values())
        norm_probs = {num: p / overround for num, p in raw_probs.items()}

        # Harville 確率を計算
        pair_probs = harville_probs(norm_probs)
        if not pair_probs:
            continue

        # 最高確率ペアを選択
        best_pair = max(pair_probs, key=pair_probs.__getitem__)
        best_prob = pair_probs[best_pair]

        # 参加条件チェック
        if strategy == "top1_th" and best_prob < (1.0 / 24.0):
            skip_count += 1
            continue

        # 結果判定
        won = (best_pair == umatan_win["pair"])
        pay = umatan_win["prize"] if won else 0

        total_bet += BET_AMOUNT
        total_return += pay
        bet_count += 1
        if won:
            win_count += 1

    roi = (total_return / total_bet * 100) if total_bet > 0 else 0.0
    hit_rate = (win_count / bet_count * 100) if bet_count > 0 else 0.0
    avg_prize = (total_return / win_count) if win_count > 0 else 0.0

    print(f"=== Harville 馬単評価 [{strategy}] ===")
    print(f"対象レース : {bet_count} レース（スキップ: {skip_count}）")
    print(f"総賭け金   : {total_bet:,} 円")
    print(f"総払戻     : {total_return:,.0f} 円")
    print(f"ROI        : {roi:.2f}%")
    print(f"的中数     : {win_count}件 / {bet_count}レース（的中率 {hit_rate:.1f}%）")
    print(f"平均払戻   : {avg_prize:.0f} 円")
    print()


if __name__ == "__main__":
    evaluate("top1")
    evaluate("top1_th")
