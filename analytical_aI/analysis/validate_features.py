"""
新特徴量の事前スクリーニング（combo search前の高速検証）

combo search（15〜90分）を回す前に、以下を5分以内で確認する:
  1. カバレッジ    : NaN率が高すぎないか
  2. リーク検証    : 各馬/各父馬の初回出走がNaNか（expanding特徴量の必須確認）
  3. ターゲット相関 : labelとのSpearman相関（高いほど有望）
  4. レース内分散  : レース内で全馬同じ値になっていないか（ノイズ検出）

使い方:
  python -m analytical_aI.analysis.validate_features
  python -m analytical_aI.analysis.validate_features --features sire_win_rate_expanding sire_bloodline
"""
import sys
import os
import argparse
import numpy as np
import pandas as pd
from scipy.stats import spearmanr

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH, TRAIN_RATIO
from analytical_aI.data.loader import load_and_split_data
from analytical_aI.data.preprocessor import ALL_CANDIDATE_COLS, CAT_COLS

# デフォルトで検証する特徴量（combo search次回候補）
DEFAULT_FEATURES = [
    "sire_bloodline",
    "maternal_sire_bloodline",
    "sire_win_rate_expanding",
    "sire_win_rate_expanding_relative",
]


def check_leakage(df: pd.DataFrame, col: str, group_col: str = "horse_id") -> float:
    """expanding特徴量のリークチェック: 各グループの初回行がNaNであるべき"""
    if col not in df.columns or df[col].dtype == "category":
        return float("nan")
    first_rows = df.groupby(group_col).head(1)
    nan_rate = first_rows[col].isna().mean()
    return nan_rate


def validate(df: pd.DataFrame, features: list[str]) -> pd.DataFrame:
    rows = []
    for col in features:
        if col not in df.columns:
            rows.append({"特徴量": col, "状態": "❌ 列なし"})
            continue

        is_cat = df[col].dtype.name == "category"
        n_total = len(df)
        n_null  = df[col].isna().sum()
        coverage = (1 - n_null / n_total) * 100

        # ターゲット相関（カテゴリは除外）
        if is_cat or df[col].nunique() <= 2:
            corr_label = float("nan")
        else:
            valid = df[[col, "label"]].dropna()
            corr_label = spearmanr(valid[col], valid["label"]).statistic if len(valid) > 100 else float("nan")

        # リーク検証（expanding特徴量のみ意味あり）
        leakage_nan = check_leakage(df, col, "horse_id")

        # レース内分散（カテゴリ以外）
        if not is_cat:
            within_var = df.groupby("race_id")[col].std().mean()
        else:
            within_var = float("nan")

        # ユニーク値数
        n_unique = df[col].nunique()

        # 判定
        warnings = []
        if coverage < 30:
            warnings.append(f"⚠️ カバレッジ低({coverage:.0f}%)")
        if not is_cat and not np.isnan(leakage_nan) and leakage_nan < 0.8:
            warnings.append(f"⚠️ リーク疑い(初回NaN率={leakage_nan:.0%})")
        if not is_cat and not np.isnan(within_var) and within_var < 1e-6:
            warnings.append("⚠️ レース内分散ゼロ")

        verdict = "✅ OK" if not warnings else " / ".join(warnings)

        rows.append({
            "特徴量":        col,
            "型":            "cat" if is_cat else df[col].dtype,
            "カバレッジ":    f"{coverage:.1f}%",
            "label相関":     f"{corr_label:+.3f}" if not np.isnan(corr_label) else "-",
            "初回NaN率":     f"{leakage_nan:.0%}" if not np.isnan(leakage_nan) else "-",
            "レース内std":   f"{within_var:.4f}" if not np.isnan(within_var) else "-",
            "ユニーク数":    n_unique,
            "判定":          verdict,
        })

    return pd.DataFrame(rows)


def main(features: list[str]):
    print("データ読み込み中（前処理込み）...")
    train_df, _ = load_and_split_data(DATA_PATH, TRAIN_RATIO)

    target_features = [f for f in features if f in train_df.columns]
    missing = [f for f in features if f not in train_df.columns]

    if missing:
        print(f"\n⚠️  以下は列が存在しません（preprocessor.pyに追加済みか確認）:")
        for f in missing:
            print(f"   - {f}")

    if not target_features:
        print("検証対象の列がありません。")
        return

    print(f"\n検証対象: {len(target_features)} 特徴量\n")
    result = validate(train_df, target_features)

    pd.set_option("display.max_colwidth", 60)
    pd.set_option("display.width", 120)
    print(result.to_string(index=False))

    print("\n--- label相関の目安 ---")
    print("  |0.05| 未満 : 効果なし可能性大")
    print("  |0.05〜0.10|: 弱い相関（combo searchで要確認）")
    print("  |0.10|  以上: 有望")
    print("\n--- 初回NaN率の目安 ---")
    print("  100%: expanding特徴量として正常（リークなし）")
    print("  <80%: リーク疑い → feature_engineering.py を確認")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--features", nargs="+", default=DEFAULT_FEATURES,
                        help="検証する特徴量名（スペース区切り）")
    args = parser.parse_args()
    main(args.features)
