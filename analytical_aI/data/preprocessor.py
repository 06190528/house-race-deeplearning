import pandas as pd

from analytical_aI.data.feature_engineering import (
    calculate_jockey_win_rate,
    calculate_last3f_zscore,
    calculate_historical_pci,
    calculate_jockey_track_win_rate,
    calculate_prev_time_diff,
    calculate_prev_time_diff_w3,
    add_advanced_features,
    calculate_trainer_win_rate,
    calculate_running_style,
    calculate_jockey_trainer_win_rate,
    calculate_popularity_features,
    calculate_prev_rank,
    calculate_horse_win_rate,
    calculate_jockey_venue_win_rate,
    calculate_rank_trend,
    calculate_pace_features,
    calculate_avg_time_gap,
    calculate_last3f_pace_features,
    calculate_horse_venue_win_rate,
    calculate_owner_win_rate,
    calculate_lap_features,
    calculate_front_runner_features,
    calculate_margin_features,
    calculate_sire_features,
    calculate_speed_index,
    calculate_track_condition_features,
    calculate_distance_win_rate,
    calculate_jockey_recent_win_rate,
    calculate_sire_track_type_win_rate,
    calculate_jockey_changed,
    calculate_horse_place_rate,
    calculate_corner_chase,
    calculate_prev_odds_expanding,
    calculate_frame_track_win_rate,
    calculate_horse_prize_expanding,
    calculate_season_features,
    calculate_horse_career_count,
    calculate_jockey_distance_win_rate,
    calculate_trainer_distance_win_rate,
    calculate_prev_track_type_match,
    calculate_race_class_features,
    calculate_omega_features,
    calculate_horse_weight_trend,
    extract_race_number,
    load_race_grade,
    # calculate_popularity_rank_diff,  # combo search 非採用（20260516）
)


# ---------------------------------------------------------------------------
# カテゴリ変数カラム定義（LightGBMが category 型を直接扱うため One-Hot 不要）
# ---------------------------------------------------------------------------
CAT_COLS = ["sex", "track_type", "track_condition", "weather", "direction", "venue_code",
            "sire_bloodline", "maternal_sire_bloodline"]

# ---------------------------------------------------------------------------
# 学習に使う特徴量（winOdds / popularity は除外 ― バックテスト時のみ使用）
# ※ train.py / evaluate.py はこのリストを使う
# ---------------------------------------------------------------------------
FEATURE_COLS = [
    # combo search（20260515〜20260516）で最適と判明した19特徴量
    "age",
    "sex",                               # カテゴリ
    "horse_weight",
    "weight_change",
    "track_type",                        # カテゴリ
    "last_3f_zscore",
    "avg_odds",
    "prev_time_diff",
    "prev_rank_ratio",
    "jockey_win_rate_relative",
    "distance_diff",
    "horse_track_win_rate",
    "prev_prize_median_5",
    "weight_carried_ratio_relative",
    "jockey_win_rate_expanding_relative",
    "popularity_change",
    "venue_code",
    "rank_trend_5",                      # 追加（20260516）: 成績トレンド
    "horse_fast_pace_rank_ratio",        # 追加（20260516）: 速いペース時の着順
    "owner_win_rate_expanding",          # 追加（20260516）: 馬主勝率 ROI 88.58%→90.19%
    "horse_crowded_front_rank_ratio",    # 追加（20260516）: 先行馬多い時の着順
    "sire_win_rate_expanding_relative",  # 追加（20260517）: 父馬産駒勝率（相対） ROI 94.06%→96.21%
    "sire_win_rate_expanding",           # 追加（20260517）: 父馬産駒勝率
    "horse_track_condition_win_rate",          # 追加（20260517）: 馬×馬場状態別勝率 ROI 96.21%→97.76%
    "horse_track_condition_win_rate_relative", # 追加（20260517）: 同上（相対）
    "horse_distance_win_rate_relative",        # 追加（20260517）: 馬×距離帯別勝率（相対）
]

# ---------------------------------------------------------------------------
# feature_combo_search が使う全候補特徴量（29個）
# preprocess_data() はこれら全てを生成する
# ---------------------------------------------------------------------------
ALL_CANDIDATE_COLS = [
    # ベース (19)
    "age", "sex", "weight_carried", "horse_weight", "weight_change",
    "jockey_win_rate", "track_type", "distance", "track_condition",
    "weather", "direction", "last_3f_zscore", "load_ratio", "field_size",
    "avg_odds", "jockey_track_win_rate", "prev_time_diff", "prev_rank_ratio",
    "jockey_win_rate_relative",
    # Tier 1 (2)
    "days_since_last_race", "distance_diff",
    # 既存特徴量の改善版候補（20260523）
    "distance_diff_ratio", "prev_time_diff_w3", "prev_rank_ratio_3",
    "prev_prize_median_5_log",
    # Tier 2 (3)
    "jockey_win_rate_expanding", "horse_track_win_rate", "prev_prize_median_5",
    # Tier 3 (3)
    "weight_carried_ratio_relative", "days_since_last_race_relative",
    "jockey_win_rate_expanding_relative",
    # PCI (2)
    "past_pci", "past_rpci",
    # combo search 20260515 不採用（venue_code/popularity_change は採用済み）
    # "trainer_win_rate_expanding",
    # "trainer_win_rate_expanding_relative",
    # "running_style_score",
    # "prev_popularity",
    # "jockey_trainer_win_rate",
    "venue_code",
    "popularity_change",
    # combo search 20260516 不採用（Phase1 Round1 改善なし: 85.70% <= 88.58%）
    # "prev_rank",
    # "horse_win_rate_expanding",
    # "horse_win_rate_expanding_relative",
    # "jockey_venue_win_rate",
    # "jockey_venue_win_rate_relative",
    # combo search 20260516夜 対象 → rank_trend_5/horse_fast_pace_rank_ratio 採用、残り不採用
    "rank_trend_5",                     # 採用
    "horse_fast_pace_rank_ratio",       # 採用
    # "race_pace_zscore",               # 不採用
    # "horse_slow_pace_rank_ratio",     # 不採用
    # "horse_pace_sensitivity",         # 不採用
    # combo search 次次回 不採用（avg_time_gap〜frame_number 全7件）
    # "avg_time_gap_normalized",
    # "race_last3f_zscore",
    # "horse_fast_close_rank_ratio",
    # "horse_slow_close_rank_ratio",
    # "horse_venue_win_rate",
    # "horse_venue_win_rate_relative",
    # "frame_number",
    # 以下は combo search（20260516）で非採用（Phase1 Round1 改善なし: 85.70% <= 88.58%）
    # "popularity_rank_diff",
    # "horse_number_ratio",
    # "horse_weight_relative",
    # combo search 次次次回対象（owner/lap/front 由来） → 結果待ち
    "owner_win_rate_expanding",
    "owner_win_rate_expanding_relative",
    # "horse_uneven_pace_rank_ratio",   # データ未収録のため除外
    "horse_crowded_front_rank_ratio",
    # combo search 次次次次回対象（margin 由来）
    "prev_winning_margin_expanding",
    "prev_margin_ahead_expanding",
    "prev_margin_from_winner_expanding",
    # combo search 次次次次次回対象（keibalab 血統由来）← scraping中
    "sire_bloodline",
    "maternal_sire_bloodline",
    "sire_win_rate_expanding",
    "sire_win_rate_expanding_relative",
    # combo search 次回対象（スピード指数）← speed_index は当レース走破タイム使用のためリーク・除外
    # "speed_index",
    "prev_speed_index_expanding",
    "prev_speed_index_expanding_relative",
    # combo search 20260517 対象（馬場状態・距離帯・騎手直近・血統×コース種別）
    "horse_track_condition_win_rate",
    "horse_track_condition_win_rate_relative",
    "trainer_track_condition_win_rate",
    "trainer_track_condition_win_rate_relative",
    "horse_distance_win_rate",
    "horse_distance_win_rate_relative",
    "jockey_recent_win_rate",
    "jockey_recent_win_rate_relative",
    "sire_track_type_win_rate",
    "sire_track_type_win_rate_relative",
    # combo search 新規候補（20260517夜）
    "jockey_changed",
    "horse_place_rate_expanding",
    "corner_chase_expanding",
    "prev_odds_expanding",
    "frame_track_win_rate",
    "frame_track_win_rate_relative",
    "horse_prize_expanding",
    # combo search 新規候補（20260522）
    "season_sin",
    "season_cos",
    "horse_career_count",
    "jockey_distance_win_rate",
    "jockey_distance_win_rate_relative",
    "trainer_distance_win_rate",
    "trainer_distance_win_rate_relative",
    "pci_diff",
    "pci_diff_relative",
    "prev_track_type_match",
    # combo search 新規候補（20260523）: クラス調整済み成績
    "horse_quality_win_rate",
    "horse_quality_win_rate_relative",
    "horse_avg_race_level",
    "class_uplift",
    # combo search 新規候補（20260711）: 体重トレンド・レース番号・前走オッズ履歴・レース格
    "horse_weight_trend",
    "race_number",
    "race_grade",
    # omega_score は keibalab スクレイプ未完（15k/87k = 18%）のため除外
    # "omega_score", "omega_score_relative", "omega_score_rank", "omega_mark",
]


def _get_relevance_score(rank) -> int:
    """着順を LambdaRank 用の relevance score に変換する。"""
    try:
        r = int(rank)
        if r == 1:
            return 3
        elif r == 2:
            return 2
        elif r == 3:
            return 1
        else:
            return 0
    except (TypeError, ValueError):
        return 0


def preprocess_data(raw_data: list[dict]) -> tuple[pd.DataFrame, list[int]]:
    """生のレースデータを LambdaRank 学習用 DataFrame に変換する。"""
    if not raw_data:
        return pd.DataFrame(), []

    df = pd.DataFrame(raw_data)

    numeric_cols = [
        "rank", "horse_number", "frame_number",
        "age", "weight_carried", "horse_weight", "weight_change",
        "odds", "popularity", "distance",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["jockey_win_rate"] = calculate_jockey_win_rate(df)

    df["label"] = df["rank"].apply(_get_relevance_score)

    df = df[df["odds"].notna() & (df["odds"] > 0)].copy()
    df.dropna(subset=["rank", "horse_number"], inplace=True)
    df["rank"] = df["rank"].astype(int)

    df["last_3f_zscore"] = calculate_last3f_zscore(df)
    df["load_ratio"] = df["weight_carried"] / df["horse_weight"]
    df["field_size"] = df.groupby("race_id")["race_id"].transform("count")
    df["avg_odds"] = df.groupby("race_id")["odds"].transform("mean")
    df["jockey_track_win_rate"] = calculate_jockey_track_win_rate(df)
    df["prev_time_diff"] = calculate_prev_time_diff(df)
    df["prev_time_diff_w3"] = calculate_prev_time_diff_w3(df)

    # PCI特徴量（past_pci, past_rpci）
    df = calculate_historical_pci(df)

    # Tier1/2/3 高度特徴量 + prev_rank_ratio(NaN版)
    df = add_advanced_features(df)

    # 調教師勝率（ベイズ平滑化・expanding）
    df["trainer_win_rate_expanding"] = calculate_trainer_win_rate(df)
    df["trainer_win_rate_expanding_relative"] = (
        df["trainer_win_rate_expanding"]
        - df.groupby("race_id")["trainer_win_rate_expanding"].transform("mean")
    )

    # 脚質スコア（過去3走の平均コーナー通過順位 / 頭数）
    df["running_style_score"] = calculate_running_style(df)

    # 騎手×調教師コンビ勝率（ベイズ平滑化・expanding）
    df["jockey_trainer_win_rate"] = calculate_jockey_trainer_win_rate(df)

    # 人気関連特徴量（前走人気・人気変化）
    df = calculate_popularity_features(df)

    # 前走着順（絶対値）
    df["prev_rank"] = calculate_prev_rank(df)

    # 馬の通算勝率（ベイズ平滑化・expanding）
    df["horse_win_rate_expanding"] = calculate_horse_win_rate(df)
    df["horse_win_rate_expanding_relative"] = (
        df["horse_win_rate_expanding"]
        - df.groupby("race_id")["horse_win_rate_expanding"].transform("mean")
    )

    # 騎手×競馬場別勝率（ベイズ平滑化・expanding）
    df["jockey_venue_win_rate"] = calculate_jockey_venue_win_rate(df)
    df["jockey_venue_win_rate_relative"] = (
        df["jockey_venue_win_rate"]
        - df.groupby("race_id")["jockey_venue_win_rate"].transform("mean")
    )

    # 成績トレンド（過去5走の着順割合の線形回帰傾き）
    df["rank_trend_5"] = calculate_rank_trend(df, window=5)

    # ペース特徴量（race_first_3f ベース）
    df = calculate_pace_features(df)

    # 勝ち馬とのタイム差の展開平均（距離正規化・品質指標）
    df["avg_time_gap_normalized"] = calculate_avg_time_gap(df)

    # 後半ペース特徴量（race_last_3f ベース）
    df = calculate_last3f_pace_features(df)

    # 馬×競馬場別勝率（ベイズ平滑化・expanding）
    df["horse_venue_win_rate"] = calculate_horse_venue_win_rate(df)
    df["horse_venue_win_rate_relative"] = (
        df["horse_venue_win_rate"]
        - df.groupby("race_id")["horse_venue_win_rate"].transform("mean")
    )

    # 馬主勝率（ベイズ平滑化・expanding）
    df["owner_win_rate_expanding"] = calculate_owner_win_rate(df)
    df["owner_win_rate_expanding_relative"] = (
        df["owner_win_rate_expanding"]
        - df.groupby("race_id")["owner_win_rate_expanding"].transform("mean")
    )

    # ラップタイム由来特徴量
    df = calculate_lap_features(df)

    # コーナー展開特徴量（逃げ・先行馬数）
    df = calculate_front_runner_features(df)

    # margin（着差）由来特徴量
    df = calculate_margin_features(df)

    # 血統特徴量（keibalab pedigree.json 由来）
    df = calculate_sire_features(df)

    # 馬場状態×馬・調教師別勝率（ベイズ平滑化・expanding）
    df = calculate_track_condition_features(df)

    # 距離帯別（200m刻み）馬勝率（ベイズ平滑化・expanding）
    df = calculate_distance_win_rate(df)

    # 騎手の直近30走勝率（ローリング）
    df["jockey_recent_win_rate"] = calculate_jockey_recent_win_rate(df, window=30)
    df["jockey_recent_win_rate_relative"] = (
        df["jockey_recent_win_rate"]
        - df.groupby("race_id")["jockey_recent_win_rate"].transform("mean")
    )

    # 父馬産駒の芝/ダ別勝率（ベイズ平滑化・expanding）
    df = calculate_sire_track_type_win_rate(df)

    # 新規特徴量（combo search 20260517夜）
    df["jockey_changed"]          = calculate_jockey_changed(df)
    df["horse_place_rate_expanding"] = calculate_horse_place_rate(df)
    df["corner_chase_expanding"]  = calculate_corner_chase(df)
    df["prev_odds_expanding"]     = calculate_prev_odds_expanding(df)
    df = calculate_frame_track_win_rate(df)
    df["horse_prize_expanding"]   = calculate_horse_prize_expanding(df)

    # 新規特徴量（combo search 20260522）
    df = calculate_season_features(df)
    df["horse_career_count"]      = calculate_horse_career_count(df)
    df = calculate_jockey_distance_win_rate(df)
    df = calculate_trainer_distance_win_rate(df)
    df["pci_diff"]                = df["past_pci"] - df["past_rpci"]
    df["pci_diff_relative"]       = (
        df["pci_diff"] - df.groupby("race_id")["pci_diff"].transform("mean")
    )
    df["prev_track_type_match"]   = calculate_prev_track_type_match(df)
    df = calculate_race_class_features(df)

    # keibalab Ω指数特徴量
    df = calculate_omega_features(df)

    # 20260711 新候補
    df["horse_weight_trend"] = calculate_horse_weight_trend(df)
    df["race_number"]        = extract_race_number(df)
    df["race_grade"]         = load_race_grade(df)

    # 以下は combo search（20260516）で非採用のため無効化
    # df["popularity_rank_diff"] = calculate_popularity_rank_diff(df)
    # df["horse_number_ratio"] = df["horse_number"] / df["field_size"]
    # df["horse_weight_relative"] = (
    #     df["horse_weight"] - df.groupby("race_id")["horse_weight"].transform("mean")
    # )

    # 会場コード（race_idの4-5文字目）← speed_index が venue_code を使うためこの後に置く
    df["venue_code"] = df["race_id"].astype(str).str[4:6].astype("category")

    # ばんえい競馬（venue=65: 帯広）を除外 — サラブレッドと別競技のため混入させない
    df = df[df["venue_code"].astype(str) != "65"].copy()

    # 障害競走を除外 — 飛越あり・タイム単位が全く異なりprev_time_diff等が崩壊する
    # 識別方法: レース内の最短タイムが160秒超（平場最長3200mでも約200s以内）
    min_time = df.groupby("race_id")["time"].transform("min")
    df = df[min_time <= 160].copy()

    # スピード指数（venue_code が必要なためここで計算）
    df = calculate_speed_index(df)

    df["jockey_win_rate_relative"] = (
        df["jockey_win_rate"] - df.groupby("race_id")["jockey_win_rate"].transform("mean")
    )

    for col in CAT_COLS:
        if col in df.columns:
            df[col] = df[col].astype("category")

    # 全候補特徴量の数値カラムを平均補完
    num_candidate_cols = [c for c in ALL_CANDIDATE_COLS if c in df.columns and c not in CAT_COLS]
    df[num_candidate_cols] = df[num_candidate_cols].fillna(df[num_candidate_cols].mean())

    df = df.sort_values(by=["race_id", "horse_number"]).reset_index(drop=True)

    group_data: list[int] = df.groupby("race_id", sort=False).size().tolist()

    print(f"前処理完了: {len(df)} 件 / {df['race_id'].nunique()} レース")
    return df, group_data
