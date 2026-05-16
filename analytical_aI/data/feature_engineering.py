import json
import pandas as pd
import numpy as np
from pathlib import Path

PEDIGREE_PATH = Path(__file__).parent.parent.parent / "functions/scrape/keibalab/pedigree.json"


def calculate_avg_time_gap(df: pd.DataFrame) -> pd.Series:
    """
    過去レースでの勝ち馬とのタイム差の展開平均（距離正規化）を返す。
    time_gap_pct = (horse_time - winner_time) / winner_time * 100
    これを expanding mean で集計（shift(1)でリーク防止）。
    prev_time_diff（直前1走のみ）より安定した品質指標。
    """
    if "time" not in df.columns or "horse_id" not in df.columns:
        return pd.Series(np.nan, index=df.index)

    work = df[["horse_id", "race_id", "time", "label"]].copy()
    work["time"] = pd.to_numeric(work["time"], errors="coerce")

    winner_time = work[work["label"] == 3].groupby("race_id")["time"].first()
    work["winner_time"] = work["race_id"].map(winner_time)
    work["time_gap_pct"] = ((work["time"] - work["winner_time"]) / work["winner_time"] * 100).clip(lower=0, upper=10)

    work_sorted = work.sort_values(["horse_id", "race_id"])
    result = work_sorted.groupby("horse_id")["time_gap_pct"].transform(
        lambda x: x.shift(1).expanding().mean()
    )
    return result.reindex(work.index)


def calculate_last3f_pace_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    レース後半ペース（race_last_3f）に基づく特徴量を追加する。

    race_last3f_zscore:
        レース後半3F（race_last_3f / distance）を同距離帯でz-score化。
        低いほど後半が速い（差し馬・追い込み馬に有利な展開）。

    horse_fast_close_rank_ratio:
        過去走のうち後半が速い（z<0）レースでの expanding 平均着順割合。
        差し馬・追い込み馬を検出。

    horse_slow_close_rank_ratio:
        過去走のうち後半が遅い（z>=0）レースでの expanding 平均着順割合。
        逃げ馬・先行馬を検出。
    """
    if "race_last_3f" not in df.columns or "distance" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "rank", "field_size", "race_last_3f", "distance"]].copy()
    for col in ["rank", "field_size", "race_last_3f", "distance"]:
        work[col] = pd.to_numeric(work[col], errors="coerce")

    work["rank_ratio"] = work["rank"] / work["field_size"]
    work["close_raw"] = work["race_last_3f"] / work["distance"]

    work["dist_bucket"] = (work["distance"] // 200 * 200).astype("Int64")
    bucket_stats = work.groupby("dist_bucket")["close_raw"].agg(["mean", "std"])
    work = work.join(bucket_stats, on="dist_bucket")
    work["race_last3f_zscore"] = np.where(
        work["std"] > 0,
        (work["close_raw"] - work["mean"]) / work["std"],
        0.0,
    )
    df["race_last3f_zscore"] = work["race_last3f_zscore"].reindex(df.index)

    work_sorted = work[["horse_id", "race_id", "rank_ratio", "race_last3f_zscore"]].sort_values(
        ["horse_id", "race_id"]
    )

    def _close_stats(group):
        pz_prev = group["race_last3f_zscore"].shift(1)
        rr_prev = group["rank_ratio"].shift(1)
        fast_rr = rr_prev.where(pz_prev < 0)   # 後半速い（差し有利）
        slow_rr = rr_prev.where(pz_prev >= 0)  # 後半遅い（先行有利）
        fast_cnt = fast_rr.expanding().count()
        slow_cnt = slow_rr.expanding().count()
        fast_mean = fast_rr.expanding().mean().where(fast_cnt >= 3)
        slow_mean = slow_rr.expanding().mean().where(slow_cnt >= 3)
        return pd.DataFrame({"fast_close": fast_mean, "slow_close": slow_mean}, index=group.index)

    close_stats = work_sorted.groupby("horse_id", group_keys=False).apply(_close_stats)
    df["horse_fast_close_rank_ratio"] = close_stats["fast_close"].reindex(df.index)
    df["horse_slow_close_rank_ratio"] = close_stats["slow_close"].reindex(df.index)

    return df


def calculate_rank_trend(df: pd.DataFrame, window: int = 5) -> pd.Series:
    """
    過去N走の着順割合（rank_ratio）の線形回帰傾きを返す。
    マイナス = 改善中、プラス = 悪化中。
    3走未満は NaN（後段で平均補完）。
    """
    if "horse_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(np.nan, index=df.index)

    work = df[["horse_id", "race_id", "rank", "field_size"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["rank_ratio"] = work["rank"] / work["field_size"]
    work_sorted = work.sort_values(["horse_id", "race_id"])

    def slope_apply(v):
        n = len(v)
        if n < 3:
            return np.nan
        x = np.arange(n, dtype=float)
        x -= x.mean()
        y = v - v.mean()
        denom = (x * x).sum()
        return (x * y).sum() / denom if denom > 0 else np.nan

    result = work_sorted.groupby("horse_id")["rank_ratio"].transform(
        lambda x: x.shift(1).rolling(window=window, min_periods=3).apply(slope_apply, raw=True)
    )
    return result.reindex(work.index)


def calculate_pace_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    ペース関連特徴量を追加する。

    race_pace_zscore:
        レース前半3F（race_first_3f / distance）を同距離帯で z-score 化。
        高いほど前半が速い（差し馬に有利）。

    horse_fast_pace_rank_ratio:
        過去走のうち速いペース（z>0）レースでの expanding 平均着順割合。

    horse_slow_pace_rank_ratio:
        過去走のうち遅いペース（z≤0）レースでの expanding 平均着順割合。

    horse_pace_sensitivity:
        fast - slow（マイナス = 速いペースが得意）。
    """
    if "race_first_3f" not in df.columns or "distance" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "rank", "field_size", "race_first_3f", "distance"]].copy()
    for col in ["rank", "field_size", "race_first_3f", "distance"]:
        work[col] = pd.to_numeric(work[col], errors="coerce")

    work["rank_ratio"] = work["rank"] / work["field_size"]
    work["pace_raw"] = work["race_first_3f"] / work["distance"]

    # 距離帯（200m刻み）でz-score
    work["dist_bucket"] = (work["distance"] // 200 * 200).astype("Int64")
    bucket_stats = work.groupby("dist_bucket")["pace_raw"].agg(["mean", "std"])
    work = work.join(bucket_stats, on="dist_bucket")
    work["race_pace_zscore"] = np.where(
        work["std"] > 0,
        (work["pace_raw"] - work["mean"]) / work["std"],
        0.0,
    )
    df["race_pace_zscore"] = work["race_pace_zscore"].reindex(df.index)

    # 馬ごと・ペース区分ごとの expanding 平均着順（ベクトル化）
    work_sorted = work[["horse_id", "race_id", "rank_ratio", "race_pace_zscore"]].sort_values(
        ["horse_id", "race_id"]
    )

    def _pace_stats(group):
        pz_prev = group["race_pace_zscore"].shift(1)
        rr_prev = group["rank_ratio"].shift(1)
        fast_rr = rr_prev.where(pz_prev > 0)
        slow_rr = rr_prev.where(pz_prev <= 0)
        fast_cnt = fast_rr.expanding().count()
        slow_cnt = slow_rr.expanding().count()
        fast_mean = fast_rr.expanding().mean().where(fast_cnt >= 3)
        slow_mean = slow_rr.expanding().mean().where(slow_cnt >= 3)
        return pd.DataFrame({"fast": fast_mean, "slow": slow_mean}, index=group.index)

    pace_stats = work_sorted.groupby("horse_id", group_keys=False).apply(_pace_stats)
    df["horse_fast_pace_rank_ratio"] = pace_stats["fast"].reindex(df.index)
    df["horse_slow_pace_rank_ratio"] = pace_stats["slow"].reindex(df.index)
    df["horse_pace_sensitivity"] = (
        df["horse_fast_pace_rank_ratio"] - df["horse_slow_pace_rank_ratio"]
    )

    return df


def calculate_jockey_win_rate(df: pd.DataFrame, window: int | None = None) -> pd.Series:
    """
    騎手の過去勝率を返す（当該レースは含まない）。

    shift(1) により自然にリーク防止。
    window: 直近N走で集計（None なら全期間累計 ← デフォルト）
    20走未満のジョッキーは 0.0 で補完。
    """
    jockey_col = "jockey_id" if "jockey_id" in df.columns else "jockey"
    work = df[[jockey_col, "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = (work["rank"] == 1).astype(int)
    work_sorted = work.sort_values([jockey_col, "race_id"])

    if window is None:
        rides = work_sorted.groupby(jockey_col).cumcount()
        wins  = work_sorted.groupby(jockey_col)["is_win"].transform(
            lambda x: x.shift(1).cumsum().fillna(0)
        )
    else:
        wins  = work_sorted.groupby(jockey_col)["is_win"].transform(
            lambda x: x.shift(1).rolling(window=window, min_periods=1).sum().fillna(0)
        )
        rides = work_sorted.groupby(jockey_col)["is_win"].transform(
            lambda x: x.shift(1).rolling(window=window, min_periods=1).count().fillna(0)
        )

    result = np.where(rides >= 20, wins / rides, 0.0)
    return pd.Series(result, index=work_sorted.index).reindex(work.index)

def calculate_last3f_zscore(df: pd.DataFrame) -> pd.Series:
    """馬の過去レースにおける上がり3F Z-scoreの平均を返す（当該レースは含まない）。"""
    work = df[["horse_id", "race_id", "last_3f"]].copy()
    work["last_3f"] = pd.to_numeric(work["last_3f"], errors="coerce")

    def zscore(x):
        std = x.std()
        if std == 0 or pd.isna(std):
            return pd.Series(0.0, index=x.index)
        return (x - x.mean()) / std

    work["_z_tmp"] = work.groupby("race_id")["last_3f"].transform(zscore)

    work_sorted = work.sort_values(["horse_id", "race_id"])
    historical = work_sorted.groupby("horse_id")["_z_tmp"].transform(
        lambda x: x.shift(1).rolling(window=3, min_periods=1).mean()
    )

    return historical.reindex(work.index)

def calculate_prev_time_diff(df: pd.DataFrame) -> pd.Series:
    """前走の1着馬とのタイム差（秒）を返す（当該レースは含まない）。"""
    work = df[["horse_id", "race_id", "time", "label"]].copy()
    work["time"] = pd.to_numeric(work["time"], errors="coerce")

    # レースごとの1着タイム（label==3 が1着）
    winner_time = work[work["label"] == 3].groupby("race_id")["time"].first()
    work["winner_time"] = work["race_id"].map(winner_time)
    work["time_diff"] = work["time"] - work["winner_time"]

    work_sorted = work.sort_values(["horse_id", "race_id"])
    prev_diff = work_sorted.groupby("horse_id")["time_diff"].transform(
        lambda x: x.shift(1)
    )

    return prev_diff.reindex(work.index).fillna(10.0)


def calculate_prev_rank_ratio(df: pd.DataFrame) -> pd.Series:
    """前走の着順割合（rank / field_size）を返す。初出走は 0.5 で補完。"""
    work = df[["horse_id", "race_id", "rank", "field_size"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["rank_ratio"] = work["rank"] / work["field_size"]

    work_sorted = work.sort_values(["horse_id", "race_id"])
    prev_ratio = work_sorted.groupby("horse_id")["rank_ratio"].transform(
        lambda x: x.shift(1)
    )

    return prev_ratio.reindex(work.index).fillna(0.5)


def calculate_jockey_track_win_rate(df: pd.DataFrame) -> pd.Series:
    """騎手×コース種別（芝/ダ）の過去勝率を返す（当該レースは含まない）。"""
    jockey_col = "jockey_id" if "jockey_id" in df.columns else "jockey"

    work = df[[jockey_col, "track_type", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = (work["rank"] == 1).astype(int)

    work_sorted = work.sort_values([jockey_col, "track_type", "race_id"])

    rides = work_sorted.groupby([jockey_col, "track_type"]).cumcount()
    wins = work_sorted.groupby([jockey_col, "track_type"])["is_win"].transform(
        lambda x: x.shift(1).cumsum().fillna(0)
    )

    result = np.where(rides > 0, wins / rides, 0.0)
    return pd.Series(result, index=work_sorted.index).reindex(work.index)


def add_advanced_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Tier1/2/3 高度特徴量を追加する。
    - shift(1) によりデータリーク防止。
    - Tier2 はベイズ平滑化（C=3.0）でノイズ除去。
    - Tier3 はレース内相対化（自身の値 - レース内平均）。
    - prev_rank_ratio は NaN版（初出走は欠損、後段で平均補完）。
    """
    df = df.copy()
    C = 3.0

    for col in ["rank", "field_size", "weight_carried", "horse_weight", "prize"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    dist_col = next((c for c in ["course_len", "distance"] if c in df.columns), None)
    if dist_col:
        df[dist_col] = pd.to_numeric(df[dist_col], errors="coerce")

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")

    if "rank" in df.columns:
        df["__is_win"] = np.where(df["rank"].notna(), (df["rank"] == 1).astype(float), np.nan)
        global_mean = df["__is_win"].mean()
    else:
        global_mean = 0.05

    # --- Tier 1 ---
    if "date" in df.columns and "horse_id" in df.columns:
        work = df[["horse_id", "race_id", "date"]].sort_values(["horse_id", "race_id"])
        prev_date = work.groupby("horse_id")["date"].transform(lambda x: x.shift(1))
        df["days_since_last_race"] = (work["date"] - prev_date).dt.days.astype(float).reindex(df.index)

    if dist_col and "horse_id" in df.columns:
        work = df[["horse_id", "race_id", dist_col]].sort_values(["horse_id", "race_id"])
        prev_dist = work.groupby("horse_id")[dist_col].transform(lambda x: x.shift(1))
        df["distance_diff"] = (work[dist_col] - prev_dist).reindex(df.index)

    if "weight_carried" in df.columns and "horse_weight" in df.columns:
        df["weight_carried_ratio"] = df["weight_carried"] / df["horse_weight"]

    if all(c in df.columns for c in ["rank", "field_size", "horse_id"]):
        work = df[["horse_id", "race_id", "rank", "field_size"]].sort_values(["horse_id", "race_id"]).copy()
        work["__rank_ratio"] = work["rank"] / work["field_size"]
        df["prev_rank_ratio"] = (
            work.groupby("horse_id")["__rank_ratio"]
            .transform(lambda x: x.shift(1))
            .reindex(df.index)
        )

    # --- Tier 2 ---
    jockey_col = next((c for c in ["jockey_id", "jockey"] if c in df.columns), None)

    if jockey_col and "__is_win" in df.columns:
        work = df[[jockey_col, "race_id", "__is_win"]].sort_values([jockey_col, "race_id"])
        rides = work.groupby(jockey_col).cumcount()
        wins = work.groupby(jockey_col)["__is_win"].transform(
            lambda x: x.shift(1).fillna(0).cumsum()
        )
        df["jockey_win_rate_expanding"] = (
            ((wins + C * global_mean) / (rides + C)).reindex(df.index)
        )

    if all(c in df.columns for c in ["horse_id", "track_type"]) and "__is_win" in df.columns:
        work = df[["horse_id", "track_type", "race_id", "__is_win"]].sort_values(
            ["horse_id", "track_type", "race_id"]
        )
        rides = work.groupby(["horse_id", "track_type"]).cumcount()
        wins = work.groupby(["horse_id", "track_type"])["__is_win"].transform(
            lambda x: x.shift(1).fillna(0).cumsum()
        )
        df["horse_track_win_rate"] = (
            ((wins + C * global_mean) / (rides + C)).reindex(df.index)
        )

    if "prize" in df.columns and "horse_id" in df.columns:
        work = df[["horse_id", "race_id", "prize"]].sort_values(["horse_id", "race_id"])
        df["prev_prize_median_5"] = (
            work.groupby("horse_id")["prize"]
            .transform(lambda x: x.shift(1).rolling(window=5, min_periods=1).median())
            .reindex(df.index)
        )

    # --- Tier 3 ---
    for src_col, new_col in [
        ("weight_carried_ratio", "weight_carried_ratio_relative"),
        ("days_since_last_race", "days_since_last_race_relative"),
        ("jockey_win_rate_expanding", "jockey_win_rate_expanding_relative"),
    ]:
        if src_col in df.columns and "race_id" in df.columns:
            df[new_col] = df[src_col] - df.groupby("race_id")[src_col].transform("mean")

    df.drop(columns=["__is_win"], errors="ignore", inplace=True)
    return df


def calculate_trainer_win_rate(df: pd.DataFrame) -> pd.Series:
    """
    調教師の過去勝率（ベイズ平滑化・全期間expanding）を返す。
    jockey_win_rate_expanding と同じ方式。C=3.0 で平滑化。
    """
    if "trainer_id" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[["trainer_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values(["trainer_id", "race_id"])
    rides = work_sorted.groupby("trainer_id").cumcount()
    wins = work_sorted.groupby("trainer_id")["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_running_style(df: pd.DataFrame) -> pd.Series:
    """
    脚質スコアを返す（過去3走の平均コーナー通過順位 / 出走頭数）。
    0に近いほど逃げ・先行、1に近いほど差し・追い込み。
    corner_passing は list[int]（例: [3, 2, 1]）を想定。
    """
    if "corner_passing" not in df.columns or "field_size" not in df.columns:
        return pd.Series(np.nan, index=df.index)

    def avg_corner(cp):
        if isinstance(cp, list) and len(cp) > 0:
            return np.mean(cp)
        return np.nan

    work = df[["horse_id", "race_id", "corner_passing", "field_size"]].copy()
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["avg_pos"] = work["corner_passing"].apply(avg_corner)
    work["style_raw"] = work["avg_pos"] / work["field_size"]

    work_sorted = work.sort_values(["horse_id", "race_id"])
    result = work_sorted.groupby("horse_id")["style_raw"].transform(
        lambda x: x.shift(1).rolling(window=3, min_periods=1).mean()
    )
    return result.reindex(work.index)


def calculate_jockey_trainer_win_rate(df: pd.DataFrame) -> pd.Series:
    """
    騎手×調教師コンビの過去勝率（ベイズ平滑化・全期間expanding）を返す。
    コンビ実績が少ない場合はグローバル平均に引き寄せる（C=3.0）。
    """
    jockey_col = next((c for c in ["jockey_id", "jockey"] if c in df.columns), None)
    if jockey_col is None or "trainer_id" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[[jockey_col, "trainer_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values([jockey_col, "trainer_id", "race_id"])
    rides = work_sorted.groupby([jockey_col, "trainer_id"]).cumcount()
    wins = work_sorted.groupby([jockey_col, "trainer_id"])["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_popularity_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    人気順位に関する特徴量を追加する。
    - prev_popularity: 前走の人気順位
    - popularity_change: 今回人気 - 前走人気（マイナス = 評価上昇）
    """
    if "horse_id" not in df.columns or "popularity" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "popularity"]].copy()
    work["popularity"] = pd.to_numeric(work["popularity"], errors="coerce")
    work_sorted = work.sort_values(["horse_id", "race_id"])

    prev_pop = work_sorted.groupby("horse_id")["popularity"].transform(lambda x: x.shift(1))
    df["prev_popularity"] = prev_pop.reindex(work.index)
    df["popularity_change"] = df["popularity"] - df["prev_popularity"]
    return df


def calculate_popularity_rank_diff(df: pd.DataFrame) -> pd.Series:
    """
    人気 vs 実着順の乖離（expanding平均）を返す。
    diff = popularity - rank（正 = 人気より上に来た、負 = 人気より下）
    過去の乖離傾向を shift(1) + expanding mean で集計。
    """
    if "horse_id" not in df.columns or "popularity" not in df.columns or "rank" not in df.columns:
        return pd.Series(np.nan, index=df.index)

    work = df[["horse_id", "race_id", "popularity", "rank"]].copy()
    work["popularity"] = pd.to_numeric(work["popularity"], errors="coerce")
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["diff"] = work["popularity"] - work["rank"]
    work_sorted = work.sort_values(["horse_id", "race_id"])
    result = work_sorted.groupby("horse_id")["diff"].transform(
        lambda x: x.shift(1).expanding().mean()
    )
    return result.reindex(work.index)


def calculate_prev_rank(df: pd.DataFrame) -> pd.Series:
    """前走の着順（絶対値）を返す。初出走は NaN（後段で平均補完）。"""
    if "horse_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(np.nan, index=df.index)

    work = df[["horse_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work_sorted = work.sort_values(["horse_id", "race_id"])
    prev = work_sorted.groupby("horse_id")["rank"].transform(lambda x: x.shift(1))
    return prev.reindex(work.index)


def calculate_horse_win_rate(df: pd.DataFrame) -> pd.Series:
    """
    馬の通算勝率（ベイズ平滑化・全期間expanding）を返す。
    騎手勝率と同じ方式。C=3.0 で平滑化。
    """
    if "horse_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[["horse_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values(["horse_id", "race_id"])
    rides = work_sorted.groupby("horse_id").cumcount()
    wins = work_sorted.groupby("horse_id")["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_horse_venue_win_rate(df: pd.DataFrame) -> pd.Series:
    """
    馬×競馬場別の過去勝率（ベイズ平滑化・全期間expanding）を返す。
    horse_track_win_rate（芝/ダ別）よりも細かい会場別実績を捉える。
    C=3.0 でスパース対策（1-2走しかない馬×会場組合せを平滑化）。
    """
    if "horse_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[["horse_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    work["venue"] = work["race_id"].astype(str).str[4:6]
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values(["horse_id", "venue", "race_id"])
    rides = work_sorted.groupby(["horse_id", "venue"]).cumcount()
    wins = work_sorted.groupby(["horse_id", "venue"])["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_jockey_venue_win_rate(df: pd.DataFrame) -> pd.Series:
    """
    騎手×競馬場別の過去勝率（ベイズ平滑化・全期間expanding）を返す。
    競馬場コードは race_id の4-5文字目から取得。
    """
    jockey_col = next((c for c in ["jockey_id", "jockey"] if c in df.columns), None)
    if jockey_col is None or "rank" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[[jockey_col, "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    work["venue"] = work["race_id"].astype(str).str[4:6]
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values([jockey_col, "venue", "race_id"])
    rides = work_sorted.groupby([jockey_col, "venue"]).cumcount()
    wins = work_sorted.groupby([jockey_col, "venue"])["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_historical_pci(df: pd.DataFrame) -> pd.DataFrame:
    """馬の過去レースにおける自身のPCIと、レース全体PCI(RPCI)の近走平均を返す。"""
    work = df[["horse_id", "race_id", "time", "last_3f", "distance"]].copy()

    work["time"] = pd.to_numeric(work["time"], errors="coerce")
    work["last_3f"] = pd.to_numeric(work["last_3f"], errors="coerce")
    work["distance"] = pd.to_numeric(work["distance"], errors="coerce")

    valid_mask = (work["distance"] > 600) & (work["time"] > 0) & (work["last_3f"] > 0)

    work["pace_dist"] = work["distance"] - 600
    work["pace_time"] = work["time"] - work["last_3f"]

    work["pace_3f"] = np.where(
        valid_mask & (work["pace_dist"] > 0),
        (work["pace_time"] / work["pace_dist"]) * 600,
        np.nan
    )
    work["pci_raw"] = np.where(
        valid_mask & (work["last_3f"] > 0),
        (work["pace_3f"] / work["last_3f"]) * 50,
        np.nan
    )
    work["rpci_raw"] = work.groupby("race_id")["pci_raw"].transform("mean")

    work_sorted = work.sort_values(["horse_id", "race_id"])

    past_pci = work_sorted.groupby("horse_id")["pci_raw"].transform(
        lambda x: x.shift(1).rolling(window=3, min_periods=1).mean()
    )
    past_rpci = work_sorted.groupby("horse_id")["rpci_raw"].transform(
        lambda x: x.shift(1).rolling(window=3, min_periods=1).mean()
    )

    df["past_pci"] = past_pci.reindex(work.index).fillna(50.0)
    df["past_rpci"] = past_rpci.reindex(work.index).fillna(50.0)

    return df


def calculate_owner_win_rate(df: pd.DataFrame) -> pd.Series:
    """馬主の過去勝率（ベイズ平滑化・全期間expanding）。trainer_win_rate と同じ方式。"""
    if "owner_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(0.0, index=df.index)

    C = 3.0
    work = df[["owner_id", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean = work["is_win"].mean()

    work_sorted = work.sort_values(["owner_id", "race_id"])
    rides = work_sorted.groupby("owner_id").cumcount()
    wins = work_sorted.groupby("owner_id")["is_win"].transform(
        lambda x: x.shift(1).fillna(0).cumsum()
    )
    result = (wins + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(work.index)


def calculate_lap_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    lap_times 配列から算出する特徴量を追加する。

    horse_uneven_pace_rank_ratio:
        過去走のうちラップ変動が大きい（race_lap_range > 中央値）レースでの
        expanding 平均着順割合。ペース変化に強い馬を検出する。
    """
    if "lap_times" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "rank", "field_size", "lap_times"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["rank_ratio"] = work["rank"] / work["field_size"]

    def lap_range(laps):
        try:
            if isinstance(laps, list) and len(laps) >= 2:
                return float(max(laps)) - float(min(laps))
        except Exception:
            pass
        return np.nan

    race_ranges = df.groupby("race_id")["lap_times"].first().apply(lap_range)
    work["race_lap_range"] = work["race_id"].map(race_ranges)
    median_range = work["race_lap_range"].median()

    work_sorted = work[["horse_id", "race_id", "rank_ratio", "race_lap_range"]].sort_values(
        ["horse_id", "race_id"]
    )

    def _lap_stats(group):
        lr_prev = group["race_lap_range"].shift(1)
        rr_prev = group["rank_ratio"].shift(1)
        uneven_rr = rr_prev.where(lr_prev > median_range)
        cnt = uneven_rr.expanding().count()
        mean = uneven_rr.expanding().mean().where(cnt >= 3)
        return mean

    result = work_sorted.groupby("horse_id", group_keys=False).apply(_lap_stats)
    df["horse_uneven_pace_rank_ratio"] = result.reindex(df.index)
    return df


def calculate_front_runner_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    corner_passing（馬ごとの最終コーナー通過順位）から算出する展開特徴量。

    horse_crowded_front_rank_ratio:
        過去走のうち逃げ・先行馬が多い（race_front_runner_count > 中央値）
        レースでの expanding 平均着順割合。
    """
    if "corner_passing" not in df.columns or "field_size" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "rank", "field_size", "corner_passing"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["rank_ratio"] = work["rank"] / work["field_size"]

    def last_corner(cp):
        try:
            if isinstance(cp, list) and len(cp) > 0:
                return float(cp[-1])
        except Exception:
            pass
        return np.nan

    work["last_cp"] = work["corner_passing"].apply(last_corner)
    work["is_front"] = (work["last_cp"] <= 3).astype(float)
    front_count = work.groupby("race_id")["is_front"].transform("sum")
    work["race_front_runner_count"] = front_count
    median_front = front_count.median()

    work_sorted = work[["horse_id", "race_id", "rank_ratio", "race_front_runner_count"]].sort_values(
        ["horse_id", "race_id"]
    )

    def _front_stats(group):
        fc_prev = group["race_front_runner_count"].shift(1)
        rr_prev = group["rank_ratio"].shift(1)
        crowded_rr = rr_prev.where(fc_prev > median_front)
        cnt = crowded_rr.expanding().count()
        mean = crowded_rr.expanding().mean().where(cnt >= 3)
        return mean

    result = work_sorted.groupby("horse_id", group_keys=False).apply(_front_stats)
    df["horse_crowded_front_rank_ratio"] = result.reindex(df.index)
    return df


# ---------------------------------------------------------------------------
# margin（着差）特徴量
# ---------------------------------------------------------------------------

def _margin_to_lengths(val) -> float:
    """着差テキストを馬身数（float）に変換する。1着はNaN。"""
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return np.nan
    s = str(val).strip()
    table = {"ハナ": 0.1, "アタマ": 0.2, "クビ": 0.3, "大": 10.0}
    if s in table:
        return table[s]
    # "2.1/2" → 2 + 1/2 = 2.5, "1.1/4" → 1.25, "1/2" → 0.5 など
    try:
        if "." in s and "/" in s:
            int_part, frac = s.split(".")
            num, den = frac.split("/")
            return float(int_part) + float(num) / float(den)
        elif "/" in s:
            num, den = s.split("/")
            return float(num) / float(den)
        else:
            return float(s)
    except Exception:
        return np.nan


def calculate_margin_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    margin（着差）フィールドから3つの特徴量を算出する。

    - prev_winning_margin_expanding : 過去に1着を取ったレースの着差（2着との差）の
      expanding 平均。勝ち馬としての支配力を表す。shift(1)でリーク防止。
    - prev_margin_ahead_expanding   : 直前着順の馬との着差の expanding 平均。
      接戦度・安定性を表す。
    - prev_margin_from_winner_expanding: レース内の1着からの累積着差の expanding 平均。
      prev_time_diff の馬身版。
    """
    if "margin" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "rank", "margin"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["margin_lengths"] = work["margin"].apply(_margin_to_lengths)

    # 1着からの累積着差を計算（レース内で rank=1 から順に累積）
    work_sorted_race = work.sort_values(["race_id", "rank"])
    work_sorted_race["margin_from_winner"] = work_sorted_race.groupby("race_id")["margin_lengths"].cumsum()
    # rank=1 は0
    work_sorted_race["margin_from_winner"] = work_sorted_race["margin_from_winner"].where(
        work_sorted_race["rank"] > 1, 0.0
    )
    work["margin_from_winner"] = work_sorted_race["margin_from_winner"].reindex(work.index)

    # 勝ち馬の着差: rank=2 の margin_lengths をそのレースのrank=1馬に付与
    # 同着でrace_idが重複する場合は最初の値を使う
    race_winning_margin = (
        work_sorted_race[work_sorted_race["rank"] == 2]
        .groupby("race_id")["margin_lengths"].first()
    )
    work["winning_margin"] = np.where(
        work["rank"] == 1,
        work["race_id"].map(race_winning_margin),
        np.nan,
    )

    # 直前着順との差 = margin_lengths そのまま（rank=1 は NaN）
    work["margin_ahead"] = np.where(work["rank"] > 1, work["margin_lengths"], np.nan)

    # horse_id × race_id でソートして expanding 統計を計算
    work_sorted = work.sort_values(["horse_id", "race_id"])

    def _expanding_mean_shifted(series):
        return series.shift(1).expanding().mean()

    for col, out_col in [
        ("winning_margin",    "prev_winning_margin_expanding"),
        ("margin_ahead",      "prev_margin_ahead_expanding"),
        ("margin_from_winner","prev_margin_from_winner_expanding"),
    ]:
        result = work_sorted.groupby("horse_id")[col].transform(_expanding_mean_shifted)
        df[out_col] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)

    return df


# ---------------------------------------------------------------------------
# 血統特徴量（競馬ラボ pedigree.json 由来）
# ---------------------------------------------------------------------------

def _load_pedigree() -> dict:
    if not PEDIGREE_PATH.exists():
        return {}
    with open(PEDIGREE_PATH, encoding="utf-8") as f:
        return json.load(f)


def calculate_sire_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    pedigree.json から血統情報を結合し、以下の特徴量を計算する。

    静的特徴量（リークなし）:
      - sire_bloodline       : 父系統カテゴリ（Roberto系, Mr. Prospector系 etc.）
      - maternal_sire_bloodline: 母父系統カテゴリ

    動的特徴量（expanding + shift(1) でリーク防止）:
      - sire_win_rate_expanding          : 父馬産駒の通算勝率
      - sire_win_rate_expanding_relative : レース内相対値
    """
    pedigree = _load_pedigree()
    if not pedigree or "horse_id" not in df.columns:
        df["sire_bloodline"]                 = np.nan
        df["maternal_sire_bloodline"]        = np.nan
        df["sire_win_rate_expanding"]        = np.nan
        df["sire_win_rate_expanding_relative"] = np.nan
        return df

    # horse_id → sire_id, bloodlines を対応付け
    horse_ids = df["horse_id"].astype(str)
    df["sire_id"]               = horse_ids.map(lambda h: pedigree.get(h, {}).get("sire_id"))
    df["sire_bloodline"]        = horse_ids.map(lambda h: pedigree.get(h, {}).get("sire_bloodline"))
    df["maternal_sire_bloodline"] = horse_ids.map(lambda h: pedigree.get(h, {}).get("maternal_sire_bloodline"))

    # sire_bloodline をカテゴリ型に
    df["sire_bloodline"]          = df["sire_bloodline"].astype("category")
    df["maternal_sire_bloodline"] = df["maternal_sire_bloodline"].astype("category")

    # 父馬産駒の expanding 勝率（sire_id × race_id の時系列）
    if df["sire_id"].notna().sum() > 0:
        C = 3.0
        work = df[["sire_id", "race_id", "rank"]].copy()
        work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
        global_mean = work["is_win"].mean()

        work_sorted = work.sort_values(["sire_id", "race_id"])
        rides = work_sorted.groupby("sire_id").cumcount()
        wins  = work_sorted.groupby("sire_id")["is_win"].transform(
            lambda x: x.shift(1).fillna(0).cumsum()
        )
        result = (wins + C * global_mean) / (rides + C)
        df["sire_win_rate_expanding"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    else:
        df["sire_win_rate_expanding"] = np.nan

    df["sire_win_rate_expanding_relative"] = (
        df["sire_win_rate_expanding"]
        - df.groupby("race_id")["sire_win_rate_expanding"].transform("mean")
    )

    # sire_id は中間計算用なので削除
    df.drop(columns=["sire_id"], inplace=True)

    return df
