import json
import pandas as pd
import numpy as np
from pathlib import Path

PEDIGREE_PATH          = Path(__file__).parent.parent.parent / "functions/scrape/pedigree.json"
PEDIGREE_KEIBALAB_PATH = Path(__file__).parent.parent.parent / "functions/scrape/keibalab/pedigree.json"
PEDIGREE_NETKEIBA_PATH = Path(__file__).parent.parent.parent / "functions/scrape/netkeiba/pedigree_netkeiba.json"
OMEGA_DATA_PATH        = Path(__file__).parent.parent.parent / "functions/scrape/keibalab/omegaData"

# ◎>○>▲>△>☆>注>★ の序数マッピング（Ωシステム予想印）
_MARK_ORDER = {'◎': 6, '○': 5, '▲': 4, '△': 3, '☆': 2, '注': 1, '★': 0}

_omega_df_cache: "pd.DataFrame | None" = None



# --- 時系列順（race_idは同年内で日付順にならない。(date, race_id) の順位で並べる）---
def _build_race_order() -> dict:
    import json as _json
    from pathlib import Path as _Path
    with open(_Path(__file__).parent.parent.parent / "data" / "race_dates.json") as _f:
        _d = _json.load(_f)
    return {rid: i for i, rid in enumerate(sorted(_d, key=lambda r: (_d[r], r)))}


_RACE_ORDER = _build_race_order()


def _chrono_key(col: pd.Series) -> pd.Series:
    """sort_values(key=) 用: race_id 列だけ (date, race_id) 順位に変換し、他の列はそのまま。"""
    if col.name == "race_id":
        order = col.astype(str).map(_RACE_ORDER)
        assert order.notna().all(), "race_dates.json に無い race_id"
        return order
    return col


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

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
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
        ["horse_id", "race_id"], key=_chrono_key
    )

    hid = work_sorted["horse_id"]
    pz_prev = work_sorted.groupby("horse_id")["race_last3f_zscore"].shift(1)
    rr_prev = work_sorted.groupby("horse_id")["rank_ratio"].shift(1)
    fast_rr = rr_prev.where(pz_prev < 0)
    slow_rr = rr_prev.where(pz_prev >= 0)
    fast_exp = fast_rr.groupby(hid).expanding()
    slow_exp = slow_rr.groupby(hid).expanding()
    fast_cnt  = fast_exp.count().reset_index(level=0, drop=True)
    fast_mean = fast_exp.mean().reset_index(level=0, drop=True)
    slow_cnt  = slow_exp.count().reset_index(level=0, drop=True)
    slow_mean = slow_exp.mean().reset_index(level=0, drop=True)
    df["horse_fast_close_rank_ratio"] = fast_mean.where(fast_cnt >= 3).reindex(df.index)
    df["horse_slow_close_rank_ratio"] = slow_mean.where(slow_cnt >= 3).reindex(df.index)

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
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)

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
        ["horse_id", "race_id"], key=_chrono_key
    )

    hid = work_sorted["horse_id"]
    pz_prev = work_sorted.groupby("horse_id")["race_pace_zscore"].shift(1)
    rr_prev = work_sorted.groupby("horse_id")["rank_ratio"].shift(1)
    fast_rr = rr_prev.where(pz_prev > 0)
    slow_rr = rr_prev.where(pz_prev <= 0)
    fast_exp = fast_rr.groupby(hid).expanding()
    slow_exp = slow_rr.groupby(hid).expanding()
    fast_cnt  = fast_exp.count().reset_index(level=0, drop=True)
    fast_mean = fast_exp.mean().reset_index(level=0, drop=True)
    slow_cnt  = slow_exp.count().reset_index(level=0, drop=True)
    slow_mean = slow_exp.mean().reset_index(level=0, drop=True)
    df["horse_fast_pace_rank_ratio"] = fast_mean.where(fast_cnt >= 3).reindex(df.index)
    df["horse_slow_pace_rank_ratio"] = slow_mean.where(slow_cnt >= 3).reindex(df.index)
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
    work_sorted = work.sort_values([jockey_col, "race_id"], key=_chrono_key)

    if window is None:
        rides = work_sorted.groupby(jockey_col).cumcount()
        _sh   = work_sorted.groupby(jockey_col)["is_win"].shift(1).fillna(0)
        wins  = _sh.groupby(work_sorted[jockey_col]).cumsum()
    else:
        _sh   = work_sorted.groupby(jockey_col)["is_win"].shift(1).fillna(0)
        _gb   = _sh.groupby(work_sorted[jockey_col])
        wins  = _gb.rolling(window=window, min_periods=1).sum().reset_index(level=0, drop=True)
        rides = _gb.rolling(window=window, min_periods=1).count().reset_index(level=0, drop=True)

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

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    _sh = work_sorted.groupby("horse_id")["_z_tmp"].shift(1)
    historical = _sh.groupby(work_sorted["horse_id"]).rolling(window=3, min_periods=1).mean().reset_index(level=0, drop=True)

    return historical.reindex(work.index)

def calculate_prev_time_diff(df: pd.DataFrame) -> pd.Series:
    """前走の1着馬とのタイム差（秒）を返す（当該レースは含まない）。"""
    work = df[["horse_id", "race_id", "time", "label"]].copy()
    work["time"] = pd.to_numeric(work["time"], errors="coerce")

    # レースごとの1着タイム（label==3 が1着）
    winner_time = work[work["label"] == 3].groupby("race_id")["time"].first()
    work["winner_time"] = work["race_id"].map(winner_time)
    work["time_diff"] = work["time"] - work["winner_time"]

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev_diff = work_sorted.groupby("horse_id")["time_diff"].shift(1)

    return prev_diff.reindex(work.index).fillna(10.0)


def calculate_prev_time_diff_w3(df: pd.DataFrame) -> pd.Series:
    """直近3走の1着タイム差加重平均（1.0/0.6/0.3）を返す。初出走は 10.0 で補完。"""
    work = df[["horse_id", "race_id", "time", "label"]].copy()
    work["time"] = pd.to_numeric(work["time"], errors="coerce")
    winner_time = work[work["label"] == 3].groupby("race_id")["time"].first()
    work["winner_time"] = work["race_id"].map(winner_time)
    work["time_diff"] = work["time"] - work["winner_time"]
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    grp = work_sorted.groupby("horse_id")["time_diff"]
    s1, s2, s3 = grp.shift(1), grp.shift(2), grp.shift(3)
    w1, w2, w3 = 1.0, 0.6, 0.3
    m1, m2, m3 = s1.notna().astype(float), s2.notna().astype(float), s3.notna().astype(float)
    num = s1.fillna(0) * w1 * m1 + s2.fillna(0) * w2 * m2 + s3.fillna(0) * w3 * m3
    den = w1 * m1 + w2 * m2 + w3 * m3
    result = num / den.replace(0, np.nan)
    return result.reindex(work.index).fillna(10.0)


def calculate_prev_rank_ratio(df: pd.DataFrame) -> pd.Series:
    """前走の着順割合（rank / field_size）を返す。初出走は 0.5 で補完。"""
    work = df[["horse_id", "race_id", "rank", "field_size"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["field_size"] = pd.to_numeric(work["field_size"], errors="coerce")
    work["rank_ratio"] = work["rank"] / work["field_size"]

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev_ratio = work_sorted.groupby("horse_id")["rank_ratio"].shift(1)

    return prev_ratio.reindex(work.index).fillna(0.5)


def calculate_jockey_track_win_rate(df: pd.DataFrame) -> pd.Series:
    """騎手×コース種別（芝/ダ）の過去勝率を返す（当該レースは含まない）。"""
    jockey_col = "jockey_id" if "jockey_id" in df.columns else "jockey"

    work = df[[jockey_col, "track_type", "race_id", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = (work["rank"] == 1).astype(int)

    work_sorted = work.sort_values([jockey_col, "track_type", "race_id"], key=_chrono_key)

    rides = work_sorted.groupby([jockey_col, "track_type"]).cumcount()
    _sh   = work_sorted.groupby([jockey_col, "track_type"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted[jockey_col], work_sorted["track_type"]]).cumsum()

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
        work = df[["horse_id", "race_id", "date"]].sort_values(["horse_id", "race_id"], key=_chrono_key)
        prev_date = work.groupby("horse_id")["date"].shift(1)
        df["days_since_last_race"] = (work["date"] - prev_date).dt.days.astype(float).reindex(df.index)

    if dist_col and "horse_id" in df.columns:
        work = df[["horse_id", "race_id", dist_col]].sort_values(["horse_id", "race_id"], key=_chrono_key)
        prev_dist = work.groupby("horse_id")[dist_col].shift(1)
        df["distance_diff"] = (work[dist_col] - prev_dist).reindex(df.index)
        df["distance_diff_ratio"] = ((work[dist_col] - prev_dist) / prev_dist).reindex(df.index)

    if "weight_carried" in df.columns and "horse_weight" in df.columns:
        df["weight_carried_ratio"] = df["weight_carried"] / df["horse_weight"]

    if all(c in df.columns for c in ["rank", "field_size", "horse_id"]):
        work = df[["horse_id", "race_id", "rank", "field_size"]].sort_values(["horse_id", "race_id"], key=_chrono_key).copy()
        work["__rank_ratio"] = work["rank"] / work["field_size"]
        df["prev_rank_ratio"] = (
            work.groupby("horse_id")["__rank_ratio"].shift(1)
            .reindex(df.index)
        )
        df["prev_rank_ratio_3"] = (
            work.groupby("horse_id")["__rank_ratio"]
            .transform(lambda x: x.shift(1).rolling(window=3, min_periods=1).mean())
            .reindex(df.index)
        )

    # --- Tier 2 ---
    jockey_col = next((c for c in ["jockey_id", "jockey"] if c in df.columns), None)

    if jockey_col and "__is_win" in df.columns:
        work = df[[jockey_col, "race_id", "__is_win"]].sort_values([jockey_col, "race_id"], key=_chrono_key)
        rides = work.groupby(jockey_col).cumcount()
        _sh   = work.groupby(jockey_col)["__is_win"].shift(1).fillna(0)
        wins  = _sh.groupby(work[jockey_col]).cumsum()
        df["jockey_win_rate_expanding"] = (
            ((wins + C * global_mean) / (rides + C)).reindex(df.index)
        )

    if all(c in df.columns for c in ["horse_id", "track_type"]) and "__is_win" in df.columns:
        work = df[["horse_id", "track_type", "race_id", "__is_win"]].sort_values(
            ["horse_id", "track_type", "race_id"], key=_chrono_key
        )
        rides = work.groupby(["horse_id", "track_type"]).cumcount()
        _sh   = work.groupby(["horse_id", "track_type"])["__is_win"].shift(1).fillna(0)
        wins  = _sh.groupby([work["horse_id"], work["track_type"]]).cumsum()
        df["horse_track_win_rate"] = (
            ((wins + C * global_mean) / (rides + C)).reindex(df.index)
        )

    if "prize" in df.columns and "horse_id" in df.columns:
        work = df[["horse_id", "race_id", "prize"]].sort_values(["horse_id", "race_id"], key=_chrono_key)
        _sh = work.groupby("horse_id")["prize"].shift(1)
        df["prev_prize_median_5"] = (
            _sh.groupby(work["horse_id"]).rolling(window=5, min_periods=1).median()
            .reset_index(level=0, drop=True)
            .reindex(df.index)
        )
        df["prev_prize_median_5_log"] = (
            np.log1p(_sh).groupby(work["horse_id"]).rolling(window=5, min_periods=1).median()
            .reset_index(level=0, drop=True)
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

    work_sorted = work.sort_values(["trainer_id", "race_id"], key=_chrono_key)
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

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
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

    work_sorted = work.sort_values([jockey_col, "trainer_id", "race_id"], key=_chrono_key)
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
    - popularity_change_ratio: popularity_change / prev_popularity（相対変化率）
    """
    if "horse_id" not in df.columns or "popularity" not in df.columns:
        return df

    work = df[["horse_id", "race_id", "popularity"]].copy()
    work["popularity"] = pd.to_numeric(work["popularity"], errors="coerce")
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)

    prev_pop = work_sorted.groupby("horse_id")["popularity"].shift(1)
    df["prev_popularity"] = prev_pop.reindex(work.index)
    df["popularity_change"] = df["popularity"] - df["prev_popularity"]
    df["popularity_change_ratio"] = df["popularity_change"] / df["prev_popularity"]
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
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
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
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev = work_sorted.groupby("horse_id")["rank"].shift(1)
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

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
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

    work_sorted = work.sort_values(["horse_id", "venue", "race_id"], key=_chrono_key)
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

    work_sorted = work.sort_values([jockey_col, "venue", "race_id"], key=_chrono_key)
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

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)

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

    work_sorted = work.sort_values(["owner_id", "race_id"], key=_chrono_key)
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
        ["horse_id", "race_id"], key=_chrono_key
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
        ["horse_id", "race_id"], key=_chrono_key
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
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)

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

def calculate_speed_index(df: pd.DataFrame) -> pd.DataFrame:
    """
    スピード指数を計算する。

    speed_index（当該レースの指数）:
        (base_time - actual_time) × (distance / 200) + (weight_carried - 55) × 2 + 80
        base_time = (venue_code, distance, track_type, track_condition) ごとの expanding 平均
        ※ base_time は expanding mean（sort by race_id）でリーク防止

    prev_speed_index_expanding:
        馬ごとの過去スピード指数の expanding 平均（shift(1) でリーク防止）

    prev_speed_index_expanding_relative:
        レース内相対値（レース平均を引く）
    """
    required = ["time", "weight_carried", "distance", "track_type", "track_condition", "race_id", "horse_id", "venue_code"]
    for col in required:
        if col not in df.columns:
            df["speed_index"] = np.nan
            df["prev_speed_index_expanding"] = np.nan
            df["prev_speed_index_expanding_relative"] = np.nan
            return df

    work = df[required].copy()
    work["time"]           = pd.to_numeric(work["time"],           errors="coerce")
    work["weight_carried"] = pd.to_numeric(work["weight_carried"], errors="coerce")
    work["distance"]       = pd.to_numeric(work["distance"],       errors="coerce")

    # base_time: (venue_code, distance, track_type, track_condition) × race_id の expanding 平均
    group_key = ["venue_code", "distance", "track_type", "track_condition"]
    work_sorted = work.sort_values(["venue_code", "distance", "track_type", "track_condition", "race_id"], key=_chrono_key)
    work_sorted["base_time"] = work_sorted.groupby(group_key)["time"].transform(
        lambda x: x.expanding().mean().shift(1)
    )
    # 初回（NaN）は全体平均で補完
    work["base_time"] = pd.Series(work_sorted["base_time"].values, index=work_sorted.index).reindex(work.index)
    overall_mean = work.groupby(group_key)["time"].transform("mean")
    work["base_time"] = work["base_time"].fillna(overall_mean)

    # speed_index
    dist_coeff = work["distance"] / 200.0
    weight_adj = (work["weight_carried"] - 55) * 2
    work["speed_index"] = (work["base_time"] - work["time"]) * dist_coeff + weight_adj + 80

    df["speed_index"] = work["speed_index"]

    # prev_speed_index_expanding: 馬ごとの過去指数 expanding 平均（shift(1)）
    work2 = df[["horse_id", "race_id", "speed_index"]].copy()
    work2_sorted = work2.sort_values(["horse_id", "race_id"], key=_chrono_key)
    _sh = work2_sorted.groupby("horse_id")["speed_index"].shift(1)
    df["prev_speed_index_expanding"] = (
        _sh.groupby(work2_sorted["horse_id"]).expanding().mean()
        .reset_index(level=0, drop=True)
        .reindex(df.index)
    )

    df["prev_speed_index_expanding_relative"] = (
        df["prev_speed_index_expanding"]
        - df.groupby("race_id")["prev_speed_index_expanding"].transform("mean")
    )

    return df


def _load_pedigree() -> dict:
    """統合血統データをロードする。merge_pedigree.py で生成した pedigree.json を優先使用。"""
    # 統合済みファイルがあればそれを使う
    if PEDIGREE_PATH.exists():
        with open(PEDIGREE_PATH, encoding="utf-8") as f:
            return json.load(f)
    # フォールバック: 個別ファイルをその場でマージ
    pedigree: dict = {}
    if PEDIGREE_NETKEIBA_PATH.exists():
        with open(PEDIGREE_NETKEIBA_PATH, encoding="utf-8") as f:
            pedigree.update(json.load(f))
    if PEDIGREE_KEIBALAB_PATH.exists():
        with open(PEDIGREE_KEIBALAB_PATH, encoding="utf-8") as f:
            pedigree.update(json.load(f))
    return pedigree


def calculate_sire_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    pedigree.json から血統情報を結合し、以下の特徴量を計算する。

    静的特徴量（リークなし）:
      - sire_bloodline            : 父系統カテゴリ
      - maternal_sire_bloodline   : 母父系統カテゴリ

    動的特徴量（expanding + shift(1) でリーク防止）:
      - sire_win_rate_expanding              : 父馬産駒の通算勝率
      - sire_win_rate_expanding_relative     : レース内相対値
      - maternal_sire_win_rate_expanding     : 母父産駒の通算勝率
      - maternal_sire_win_rate_expanding_relative : レース内相対値
    """
    pedigree = _load_pedigree()
    if not pedigree or "horse_id" not in df.columns:
        df["sire_bloodline"]                          = np.nan
        df["maternal_sire_bloodline"]                 = np.nan
        df["sire_win_rate_expanding"]                 = np.nan
        df["sire_win_rate_expanding_relative"]        = np.nan
        df["maternal_sire_win_rate_expanding"]        = np.nan
        df["maternal_sire_win_rate_expanding_relative"] = np.nan
        return df

    horse_ids = df["horse_id"].astype(str)
    sire_id_map         = {k: v.get("sire_id")                for k, v in pedigree.items() if v}
    sire_bl_map         = {k: v.get("sire_bloodline")          for k, v in pedigree.items() if v}
    mat_sire_id_map     = {k: v.get("maternal_sire_id")        for k, v in pedigree.items() if v}
    mat_sire_bl_map     = {k: v.get("maternal_sire_bloodline") for k, v in pedigree.items() if v}

    df["sire_id"]                 = horse_ids.map(sire_id_map)
    df["maternal_sire_id"]        = horse_ids.map(mat_sire_id_map)
    df["sire_bloodline"]          = horse_ids.map(sire_bl_map).astype("category")
    df["maternal_sire_bloodline"] = horse_ids.map(mat_sire_bl_map).astype("category")

    C = 3.0
    work_base = df[["race_id", "rank"]].copy()
    work_base["is_win"] = np.where(
        work_base["rank"].notna(), (work_base["rank"] == 1).astype(float), np.nan
    )
    global_mean = work_base["is_win"].mean()

    def _expanding_win_rate(id_col: str) -> "pd.Series":
        work = pd.concat([df[[id_col, "race_id"]], work_base["is_win"]], axis=1).copy()
        work = work[work[id_col].notna()]
        if work.empty:
            return pd.Series(np.nan, index=df.index)
        work_sorted = work.sort_values([id_col, "race_id"], key=_chrono_key)
        rides = work_sorted.groupby(id_col).cumcount()
        _sh   = work_sorted.groupby(id_col)["is_win"].shift(1).fillna(0)
        wins  = _sh.groupby(work_sorted[id_col]).cumsum()
        result = (wins + C * global_mean) / (rides + C)
        return pd.Series(result.values, index=work_sorted.index).reindex(df.index)

    df["sire_win_rate_expanding"]          = _expanding_win_rate("sire_id")
    df["maternal_sire_win_rate_expanding"] = _expanding_win_rate("maternal_sire_id")

    for src, dst in [
        ("sire_win_rate_expanding",          "sire_win_rate_expanding_relative"),
        ("maternal_sire_win_rate_expanding", "maternal_sire_win_rate_expanding_relative"),
    ]:
        df[dst] = df[src] - df.groupby("race_id")[src].transform("mean")

    def _expanding_win_rate_grouped(id_col: str, group_col: str, c: float) -> "pd.Series":
        if group_col not in df.columns:
            return pd.Series(np.nan, index=df.index)
        work = pd.concat([df[[id_col, group_col, "race_id"]], work_base["is_win"]], axis=1).copy()
        work = work[work[id_col].notna() & work[group_col].notna()]
        if work.empty:
            return pd.Series(np.nan, index=df.index)
        work_sorted = work.sort_values([id_col, group_col, "race_id"], key=_chrono_key)
        rides = work_sorted.groupby([id_col, group_col]).cumcount()
        _sh   = work_sorted.groupby([id_col, group_col])["is_win"].shift(1).fillna(0)
        wins  = _sh.groupby([work_sorted[id_col], work_sorted[group_col]]).cumsum()
        result = (wins + c * global_mean) / (rides + c)
        return pd.Series(result.values, index=work_sorted.index).reindex(df.index)

    # 新規候補（20260920）: 父馬×馬場状態（重馬場適性）
    df["sire_track_condition_win_rate"] = _expanding_win_rate_grouped("sire_id", "track_condition", c=5.0)
    df["sire_track_condition_win_rate_relative"] = (
        df["sire_track_condition_win_rate"]
        - df.groupby("race_id")["sire_track_condition_win_rate"].transform("mean")
    )

    # 新規候補（20260920）: 父馬×距離短縮ローテーション
    if "distance_diff" in df.columns:
        df["__is_shorten"] = np.where(
            df["distance_diff"].notna(), (df["distance_diff"] < 0).astype(float), np.nan
        )
    else:
        df["__is_shorten"] = np.nan
    df["sire_distance_shorten_win_rate"] = _expanding_win_rate_grouped("sire_id", "__is_shorten", c=5.0)
    df["sire_distance_shorten_win_rate_relative"] = (
        df["sire_distance_shorten_win_rate"]
        - df.groupby("race_id")["sire_distance_shorten_win_rate"].transform("mean")
    )

    # 新規候補（20260920）: 父馬×コース形状（venue×track_type）
    # venue_code はこの関数の呼び出し時点でまだ df に存在しないため race_id から直接導出する
    if "track_type" in df.columns:
        _venue = df["race_id"].astype(str).str[4:6]
        df["__venue_track"] = _venue + "_" + df["track_type"].astype(str)
        df.loc[df["track_type"].isna(), "__venue_track"] = np.nan
    else:
        df["__venue_track"] = np.nan
    df["sire_course_win_rate"] = _expanding_win_rate_grouped("sire_id", "__venue_track", c=10.0)
    df["sire_course_win_rate_relative"] = (
        df["sire_course_win_rate"] - df.groupby("race_id")["sire_course_win_rate"].transform("mean")
    )

    df.drop(columns=["sire_id", "maternal_sire_id", "__is_shorten", "__venue_track"], inplace=True)

    return df


def calculate_track_condition_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    馬場状態（track_condition）に基づく expanding 勝率特徴量を追加する。

    horse_track_condition_win_rate:
        馬×馬場状態別の expanding 勝率（ベイズ平滑化）。重馬場巧者などの適性を捉える。

    trainer_track_condition_win_rate:
        調教師×馬場状態別の expanding 勝率（ベイズ平滑化）。
    """
    required = ["horse_id", "race_id", "rank", "track_condition"]
    if not all(c in df.columns for c in required):
        return df

    C = 3.0
    work = df[required].copy()
    work["rank"]   = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean    = work["is_win"].mean()

    work_sorted = work.sort_values(["horse_id", "track_condition", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby(["horse_id", "track_condition"]).cumcount()
    _sh   = work_sorted.groupby(["horse_id", "track_condition"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted["horse_id"], work_sorted["track_condition"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["horse_track_condition_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["horse_track_condition_win_rate_relative"] = (
        df["horse_track_condition_win_rate"]
        - df.groupby("race_id")["horse_track_condition_win_rate"].transform("mean")
    )

    trainer_col = next((c for c in ["trainer_id", "trainer"] if c in df.columns), None)
    if trainer_col:
        work2 = df[[trainer_col, "race_id", "rank", "track_condition"]].copy()
        work2["rank"]   = pd.to_numeric(work2["rank"], errors="coerce")
        work2["is_win"] = np.where(work2["rank"].notna(), (work2["rank"] == 1).astype(float), np.nan)
        work2_sorted = work2.sort_values([trainer_col, "track_condition", "race_id"], key=_chrono_key)
        rides2 = work2_sorted.groupby([trainer_col, "track_condition"]).cumcount()
        _sh2   = work2_sorted.groupby([trainer_col, "track_condition"])["is_win"].shift(1).fillna(0)
        wins2  = _sh2.groupby([work2_sorted[trainer_col], work2_sorted["track_condition"]]).cumsum()
        result2 = (wins2 + C * global_mean) / (rides2 + C)
        df["trainer_track_condition_win_rate"] = pd.Series(result2.values, index=work2_sorted.index).reindex(df.index)
        df["trainer_track_condition_win_rate_relative"] = (
            df["trainer_track_condition_win_rate"]
            - df.groupby("race_id")["trainer_track_condition_win_rate"].transform("mean")
        )

    return df


def calculate_distance_win_rate(df: pd.DataFrame) -> pd.DataFrame:
    """
    距離帯別（200m刻み）の expanding 勝率特徴量を追加する。

    horse_distance_win_rate:
        馬×距離帯別の expanding 勝率（ベイズ平滑化）。短距離/長距離適性を捉える。
    """
    required = ["horse_id", "race_id", "rank", "distance"]
    if not all(c in df.columns for c in required):
        return df

    C = 3.0
    work = df[required].copy()
    work["rank"]        = pd.to_numeric(work["rank"],     errors="coerce")
    work["distance"]    = pd.to_numeric(work["distance"], errors="coerce")
    work["dist_bucket"] = (work["distance"] // 200 * 200).astype("Int64")
    work["is_win"]      = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean         = work["is_win"].mean()

    work_sorted = work.sort_values(["horse_id", "dist_bucket", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby(["horse_id", "dist_bucket"]).cumcount()
    _sh   = work_sorted.groupby(["horse_id", "dist_bucket"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted["horse_id"], work_sorted["dist_bucket"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["horse_distance_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["horse_distance_win_rate_relative"] = (
        df["horse_distance_win_rate"]
        - df.groupby("race_id")["horse_distance_win_rate"].transform("mean")
    )

    return df


def calculate_jockey_recent_win_rate(df: pd.DataFrame, window: int = 30) -> pd.Series:
    """
    騎手の直近N走勝率（ローリング）を返す。
    通算勝率（expanding）が長期傾向を捉えるのに対し、直近フォームを捉える。
    """
    jockey_col = "jockey_id" if "jockey_id" in df.columns else "jockey"
    if jockey_col not in df.columns:
        return pd.Series(np.nan, index=df.index)

    work = df[[jockey_col, "race_id", "rank"]].copy()
    work["rank"]   = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"] = (work["rank"] == 1).astype(int)
    work_sorted    = work.sort_values([jockey_col, "race_id"], key=_chrono_key)

    _sh   = work_sorted.groupby(jockey_col)["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby(work_sorted[jockey_col]).rolling(window=window, min_periods=5).sum().reset_index(level=0, drop=True)
    rides = _sh.groupby(work_sorted[jockey_col]).rolling(window=window, min_periods=5).count().reset_index(level=0, drop=True)
    result = np.where(rides >= 5, wins / rides, np.nan)
    return pd.Series(result, index=work_sorted.index).reindex(work.index)


def calculate_sire_track_type_win_rate(df: pd.DataFrame) -> pd.DataFrame:
    """
    父馬産駒の芝/ダ別 expanding 勝率を追加する。

    sire_track_type_win_rate:
        父馬の産駒を芝/ダ別に集計した expanding 勝率（ベイズ平滑化）。
        血統×コース種別の適性を捉える（ダート血統・芝血統など）。
    """
    required = ["horse_id", "race_id", "rank", "track_type"]
    if not all(c in df.columns for c in required):
        return df

    pedigree = _load_pedigree()
    if not pedigree:
        df["sire_track_type_win_rate"]          = np.nan
        df["sire_track_type_win_rate_relative"] = np.nan
        return df

    C = 3.0
    sire_id_map = {k: v.get("sire_id") for k, v in pedigree.items() if v}
    work = df[required].copy()
    work["rank"]    = pd.to_numeric(work["rank"], errors="coerce")
    work["is_win"]  = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    work["sire_id"] = df["horse_id"].astype(str).map(sire_id_map)
    global_mean     = work["is_win"].mean()

    work_valid  = work.dropna(subset=["sire_id"])
    work_sorted = work_valid.sort_values(["sire_id", "track_type", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby(["sire_id", "track_type"]).cumcount()
    _sh   = work_sorted.groupby(["sire_id", "track_type"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted["sire_id"], work_sorted["track_type"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["sire_track_type_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["sire_track_type_win_rate_relative"] = (
        df["sire_track_type_win_rate"]
        - df.groupby("race_id")["sire_track_type_win_rate"].transform("mean")
    )

    return df


def calculate_jockey_changed(df: pd.DataFrame) -> pd.Series:
    """
    前走から騎手が変わったか（1=乗り替わり、0=継続、NaN=初出走）。
    乗り替わりは陣営の意図を反映する重要シグナル。
    """
    if "jockey_id" not in df.columns or "horse_id" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "jockey_id"]].copy()
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev_jockey = work_sorted.groupby("horse_id")["jockey_id"].shift(1)
    changed = (work_sorted["jockey_id"] != prev_jockey).astype(float)
    changed[prev_jockey.isna()] = np.nan
    return pd.Series(changed.values, index=work_sorted.index).reindex(df.index)


def calculate_jockey_change_upgrade(df: pd.DataFrame) -> pd.Series:
    """
    乗り替わりの質（連続値）: 今回騎手のjockey_win_rate_expanding - 前走騎手の同値。
    乗り替わりなしは0、初出走はNaN。プラスが大きいほど「格上げ」、マイナスが大きいほど「格下げ」。
    jockey_win_rate_expanding は既に shift(1) 済みでリークがないため、
    ここでは horse_id 単位で shift(1) するだけで良い。
    """
    required = ["horse_id", "race_id", "jockey_changed", "jockey_win_rate_expanding"]
    if not all(c in df.columns for c in required):
        return pd.Series(np.nan, index=df.index)
    work = df[required].copy()
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev_win_rate = work_sorted.groupby("horse_id")["jockey_win_rate_expanding"].shift(1)
    delta = work_sorted["jockey_win_rate_expanding"] - prev_win_rate
    delta = pd.Series(
        np.where(work_sorted["jockey_changed"] == 1, delta, 0.0),
        index=work_sorted.index,
    )
    delta[work_sorted["jockey_changed"].isna()] = np.nan
    return delta.reindex(df.index)


def calculate_horse_place_rate(df: pd.DataFrame) -> pd.Series:
    """
    馬の複勝率（3着以内率）expanding 平均（ベイズ平滑化）。
    勝率とは別の粘り強さ・安定性指標。
    """
    if "horse_id" not in df.columns or "rank" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    C = 5.0
    work = df[["horse_id", "race_id", "rank"]].copy()
    work["rank"]     = pd.to_numeric(work["rank"], errors="coerce")
    work["is_place"] = np.where(work["rank"].notna(), (work["rank"] <= 3).astype(float), np.nan)
    global_mean      = work["is_place"].mean()
    work_sorted      = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby("horse_id").cumcount()
    _sh   = work_sorted.groupby("horse_id")["is_place"].shift(1).fillna(0)
    places = _sh.groupby(work_sorted["horse_id"]).cumsum()
    result = (places + C * global_mean) / (rides + C)
    return pd.Series(result.values, index=work_sorted.index).reindex(df.index)


def calculate_corner_chase(df: pd.DataFrame) -> pd.Series:
    """
    4コーナー（最終コーナー）通過順位 - 最終着順 の expanding 平均。
    正の値 → 差し・追い込み力が高い（来た馬）
    負の値 → 逃げ・先行が失速気味
    """
    if "corner_passing" not in df.columns or "horse_id" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "corner_passing", "rank"]].copy()
    work["rank"] = pd.to_numeric(work["rank"], errors="coerce")

    def last_corner(cp):
        if isinstance(cp, list) and len(cp) > 0:
            try:
                return float(cp[-1])
            except Exception:
                return np.nan
        return np.nan

    work["last_corner"] = work["corner_passing"].apply(last_corner)
    work["chase"] = work["last_corner"] - work["rank"]
    work_sorted   = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    result = work_sorted.groupby("horse_id")["chase"].transform(
        lambda x: x.shift(1).expanding().mean()
    )
    return pd.Series(result.values, index=work_sorted.index).reindex(df.index)


def calculate_prev_odds_expanding(df: pd.DataFrame) -> pd.Series:
    """
    前走単勝オッズの expanding 平均。
    過去の市場評価の蓄積値。高い→常に人気薄、低い→安定した人気。
    """
    if "odds" not in df.columns or "horse_id" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "odds"]].copy()
    work["odds"]    = pd.to_numeric(work["odds"], errors="coerce")
    work_sorted     = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    result = work_sorted.groupby("horse_id")["odds"].transform(
        lambda x: x.shift(1).expanding().mean()
    )
    return pd.Series(result.values, index=work_sorted.index).reindex(df.index)


def calculate_frame_track_win_rate(df: pd.DataFrame) -> pd.DataFrame:
    """
    枠番 × コース種別（芝/ダ）の expanding 勝率（ベイズ平滑化）。
    内枠有利/外枠有利の芝・ダ別傾向を捉える。
    """
    required = ["frame_number", "track_type", "race_id", "rank"]
    if not all(c in df.columns for c in required):
        df["frame_track_win_rate"]          = np.nan
        df["frame_track_win_rate_relative"] = np.nan
        return df
    C = 10.0
    work = df[required].copy()
    work["rank"]      = pd.to_numeric(work["rank"], errors="coerce")
    work["frame_number"] = pd.to_numeric(work["frame_number"], errors="coerce")
    work["is_win"]    = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean       = work["is_win"].mean()
    work_sorted       = work.sort_values(["frame_number", "track_type", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby(["frame_number", "track_type"]).cumcount()
    _sh   = work_sorted.groupby(["frame_number", "track_type"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted["frame_number"], work_sorted["track_type"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["frame_track_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["frame_track_win_rate_relative"] = (
        df["frame_track_win_rate"]
        - df.groupby("race_id")["frame_track_win_rate"].transform("mean")
    )
    return df


def calculate_frame_course_bias(df: pd.DataFrame) -> pd.DataFrame:
    """
    枠番×開催競馬場×コース種別×距離 の expanding 複勝率（ベイズ平滑化）。
    新潟芝1000m大外枠有利のような特定コース限定の枠バイアスを捉える狙い。
    frame_track_win_rate（枠×track_typeのみ、不採用済み）よりも細かい粒度で再検証する。
    """
    required = ["frame_number", "track_type", "distance", "race_id", "rank"]
    if not all(c in df.columns for c in required):
        df["frame_course_win_rate"]          = np.nan
        df["frame_course_win_rate_relative"] = np.nan
        return df

    C = 15.0
    work = df[required].copy()
    work["rank"]         = pd.to_numeric(work["rank"], errors="coerce")
    work["frame_number"] = pd.to_numeric(work["frame_number"], errors="coerce")
    work["is_place"]     = np.where(work["rank"].notna(), (work["rank"] <= 3).astype(float), np.nan)
    global_mean          = work["is_place"].mean()

    # venue_code はこの関数の呼び出し時点でまだ df に存在しない可能性があるため race_id から直接導出する
    venue = df["race_id"].astype(str).str[4:6]
    work["course_key"] = (
        venue + "_" + work["track_type"].astype(str) + "_" + work["distance"].astype(str)
    )
    work.loc[work["track_type"].isna() | work["distance"].isna(), "course_key"] = np.nan
    work = work.dropna(subset=["frame_number", "course_key"])
    if work.empty:
        df["frame_course_win_rate"]          = np.nan
        df["frame_course_win_rate_relative"] = np.nan
        return df

    work_sorted = work.sort_values(["frame_number", "course_key", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby(["frame_number", "course_key"]).cumcount()
    _sh   = work_sorted.groupby(["frame_number", "course_key"])["is_place"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted["frame_number"], work_sorted["course_key"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["frame_course_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["frame_course_win_rate_relative"] = (
        df["frame_course_win_rate"] - df.groupby("race_id")["frame_course_win_rate"].transform("mean")
    )
    return df


def calculate_load_ratio_bucket(df: pd.DataFrame) -> pd.Series:
    """
    斤量馬体重比（load_ratio）のしきい値バケット。
    0=低負荷（≤11%）, 1=中間, 2=高負荷（≥12.5%）。
    load_ratioはレース内相対化なしの絶対比率（weight_carried_ratio_relativeとは別軸）。
    """
    if "load_ratio" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    bucket = pd.cut(df["load_ratio"], bins=[-np.inf, 0.11, 0.125, np.inf], labels=[0, 1, 2])
    return bucket.astype(float)


def calculate_horse_prize_expanding(df: pd.DataFrame) -> pd.Series:
    """
    馬の過去獲得賞金の expanding 平均（百万円単位）。
    オッズとは独立した実績ベースの能力指標。
    """
    if "prize" not in df.columns or "horse_id" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "prize"]].copy()
    work["prize"]   = pd.to_numeric(work["prize"], errors="coerce")
    work_sorted     = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    result = work_sorted.groupby("horse_id")["prize"].transform(
        lambda x: x.shift(1).expanding().mean()
    )
    return pd.Series(result.values, index=work_sorted.index).reindex(df.index)


def calculate_season_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    race_id の年内順位から季節性エンコーディング（sin/cos）を生成する。
    race_id 先頭4文字を年とし、年内の race_id ソート順位（0〜1）を
    正弦・余弦変換することで循環季節性を近似する。
    （race_id は 会場コード+開催+日+レース番号 の順なので年内時系列とほぼ対応）
    """
    if "race_id" not in df.columns:
        df["season_sin"] = np.nan
        df["season_cos"] = np.nan
        return df

    race_str = df["race_id"].astype(str)
    year = race_str.str[:4]

    unique = pd.DataFrame({"race_id": df["race_id"], "year": year}).drop_duplicates()
    unique = unique.sort_values(["year", "race_id"], key=_chrono_key)
    unique["_rank"] = unique.groupby("year").cumcount()
    total = unique.groupby("year")["race_id"].transform("count")
    unique["year_pos"] = unique["_rank"] / (total - 1).clip(lower=1)

    mapping = unique.set_index("race_id")["year_pos"]
    pos = df["race_id"].map(mapping).fillna(0.5)

    df["season_sin"] = np.sin(2 * np.pi * pos)
    df["season_cos"] = np.cos(2 * np.pi * pos)
    return df


def calculate_seasonal_interaction_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    「夏は牝馬」「3歳馬の夏季斤量恩恵」の交互作用特徴量（expanding勝率、ベイズ平滑化）。

    is_summer: date.dt.month が 6〜9月かどうか（実際の暦日付ベース。season_sin/cosは
    race_idの年内順位を使った近似のため、こちらは真の暦月を使う）。

    sex_summer_win_rate: (sex, is_summer) 別のexpanding勝率
    age3_summer_win_rate: (age<=3, is_summer) 別のexpanding勝率
    """
    required = ["race_id", "rank", "date"]
    cols = ["sex_summer_win_rate", "sex_summer_win_rate_relative",
            "age3_summer_win_rate", "age3_summer_win_rate_relative"]
    if not all(c in df.columns for c in required) or "sex" not in df.columns or "age" not in df.columns:
        for c in cols:
            df[c] = np.nan
        return df

    C = 3.0
    work_base = df[["race_id", "rank", "date"]].copy()
    work_base["rank"]   = pd.to_numeric(work_base["rank"], errors="coerce")
    work_base["is_win"] = np.where(work_base["rank"].notna(), (work_base["rank"] == 1).astype(float), np.nan)
    # date が欠損している行は is_summer も欠損扱い（誤って「夏でない」に分類しない）
    work_base["is_summer"] = work_base["date"].dt.month.isin([6, 7, 8, 9]).astype(float)
    work_base.loc[work_base["date"].isna(), "is_summer"] = np.nan
    global_mean = work_base["is_win"].mean()

    def _expanding_win_rate_grouped(group_col: "pd.Series") -> "pd.Series":
        # sex や is_young は同一レース内の複数馬で同じ値になりうる（is_summerはレース内で必ず同じ値）。
        # 行単位でshift(1)すると「同じレースの別の馬の結果」を参照してしまうリークになるため、
        # 必ずレース単位（race_id, バケット）で集計してからexpanding+shiftする。
        work = pd.concat(
            [df[["race_id"]], work_base[["is_win", "is_summer"]], group_col.rename("__g")], axis=1
        )
        work = work.dropna(subset=["__g", "is_summer"])
        if work.empty:
            return pd.Series(np.nan, index=df.index)

        race_level = (
            work.groupby(["__g", "is_summer", "race_id"])["is_win"]
            .agg(wins="sum", rides="count")
            .reset_index()
            .sort_values(["__g", "is_summer", "race_id"], key=_chrono_key)
        )
        race_level["cum_wins"]  = race_level.groupby(["__g", "is_summer"])["wins"].cumsum()
        race_level["cum_rides"] = race_level.groupby(["__g", "is_summer"])["rides"].cumsum()
        prev_wins  = race_level.groupby(["__g", "is_summer"])["cum_wins"].shift(1).fillna(0)
        prev_rides = race_level.groupby(["__g", "is_summer"])["cum_rides"].shift(1).fillna(0)
        race_level["result"] = (prev_wins + C * global_mean) / (prev_rides + C)

        merged = work.merge(
            race_level[["__g", "is_summer", "race_id", "result"]],
            on=["__g", "is_summer", "race_id"], how="left",
        )
        return pd.Series(merged["result"].values, index=work.index).reindex(df.index)

    df["sex_summer_win_rate"] = _expanding_win_rate_grouped(df["sex"])
    df["sex_summer_win_rate_relative"] = (
        df["sex_summer_win_rate"] - df.groupby("race_id")["sex_summer_win_rate"].transform("mean")
    )

    age_numeric = pd.to_numeric(df["age"], errors="coerce")
    is_young = pd.Series(np.where(age_numeric.notna(), (age_numeric <= 3).astype(float), np.nan), index=df.index)
    df["age3_summer_win_rate"] = _expanding_win_rate_grouped(is_young)
    df["age3_summer_win_rate_relative"] = (
        df["age3_summer_win_rate"] - df.groupby("race_id")["age3_summer_win_rate"].transform("mean")
    )

    return df


def calculate_horse_career_count(df: pd.DataFrame) -> pd.Series:
    """
    馬のキャリア出走数（当該レース以前の累計出走数）。
    初出走は 0、経験豊富な馬ほど大きい値。
    """
    if "horse_id" not in df.columns or "race_id" not in df.columns:
        return pd.Series(0, index=df.index)
    work = df[["horse_id", "race_id"]].copy()
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    result = work_sorted.groupby("horse_id").cumcount()
    return pd.Series(result.values, index=work_sorted.index).reindex(df.index).fillna(0)


def calculate_jockey_distance_win_rate(df: pd.DataFrame) -> pd.DataFrame:
    """
    騎手×距離帯別（200m刻み）の expanding 勝率特徴量を追加する。

    jockey_distance_win_rate:
        騎手×距離帯別の expanding 勝率（ベイズ平滑化）。短距離/長距離での騎乗適性を捉える。
    """
    jockey_col = "jockey_id" if "jockey_id" in df.columns else "jockey"
    required = [jockey_col, "race_id", "rank", "distance"]
    if not all(c in df.columns for c in required):
        df["jockey_distance_win_rate"] = np.nan
        df["jockey_distance_win_rate_relative"] = np.nan
        return df

    C = 3.0
    work = df[required].copy()
    work["rank"]        = pd.to_numeric(work["rank"],     errors="coerce")
    work["distance"]    = pd.to_numeric(work["distance"], errors="coerce")
    work["dist_bucket"] = (work["distance"] // 200 * 200).astype("Int64")
    work["is_win"]      = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean         = work["is_win"].mean()

    work_sorted = work.sort_values([jockey_col, "dist_bucket", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby([jockey_col, "dist_bucket"]).cumcount()
    _sh   = work_sorted.groupby([jockey_col, "dist_bucket"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted[jockey_col], work_sorted["dist_bucket"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["jockey_distance_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["jockey_distance_win_rate_relative"] = (
        df["jockey_distance_win_rate"]
        - df.groupby("race_id")["jockey_distance_win_rate"].transform("mean")
    )
    return df


def calculate_trainer_distance_win_rate(df: pd.DataFrame) -> pd.DataFrame:
    """
    調教師×距離帯別（200m刻み）の expanding 勝率特徴量を追加する。

    trainer_distance_win_rate:
        調教師×距離帯別の expanding 勝率（ベイズ平滑化）。距離適性のある調教師を識別する。
    """
    trainer_col = "trainer_id" if "trainer_id" in df.columns else "trainer"
    required = [trainer_col, "race_id", "rank", "distance"]
    if not all(c in df.columns for c in required):
        df["trainer_distance_win_rate"] = np.nan
        df["trainer_distance_win_rate_relative"] = np.nan
        return df

    C = 3.0
    work = df[required].copy()
    work["rank"]        = pd.to_numeric(work["rank"],     errors="coerce")
    work["distance"]    = pd.to_numeric(work["distance"], errors="coerce")
    work["dist_bucket"] = (work["distance"] // 200 * 200).astype("Int64")
    work["is_win"]      = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)
    global_mean         = work["is_win"].mean()

    work_sorted = work.sort_values([trainer_col, "dist_bucket", "race_id"], key=_chrono_key)
    rides = work_sorted.groupby([trainer_col, "dist_bucket"]).cumcount()
    _sh   = work_sorted.groupby([trainer_col, "dist_bucket"])["is_win"].shift(1).fillna(0)
    wins  = _sh.groupby([work_sorted[trainer_col], work_sorted["dist_bucket"]]).cumsum()
    result = (wins + C * global_mean) / (rides + C)
    df["trainer_distance_win_rate"] = pd.Series(result.values, index=work_sorted.index).reindex(df.index)
    df["trainer_distance_win_rate_relative"] = (
        df["trainer_distance_win_rate"]
        - df.groupby("race_id")["trainer_distance_win_rate"].transform("mean")
    )
    return df


def calculate_race_class_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    レース難易度（1着賞金）を重みとした質調整済み成績特徴量。

    race_max_prize:
        そのレースの1着賞金（万円）。レース難易度の代理変数。
        G1(10000万+) >> G2/G3 > OP > 3勝C > 2勝C > 1勝C > 未勝利(400-700万)

    horse_quality_win_rate:
        過去レースを log1p(1着賞金) で重み付けした勝率（expanding）。
        強いレースでの勝利を高く評価。単純勝率より質を反映する。

    horse_avg_race_level:
        過去出走レースの log1p(1着賞金) の expanding 平均。
        馬がどのクラスレベルで走ってきたかを表す。

    class_uplift:
        今走レベル / 馬の過去平均レベル。
        > 1.0 = 格上挑戦、< 1.0 = 格下降（格下げは好走シグナル）。
    """
    required = ["horse_id", "race_id", "rank", "prize"]
    if not all(c in df.columns for c in required):
        for col in ["horse_quality_win_rate", "horse_avg_race_level",
                    "class_uplift", "horse_quality_win_rate_relative"]:
            df[col] = np.nan
        return df

    work = df[required].copy()
    work["prize"] = pd.to_numeric(work["prize"], errors="coerce")
    work["rank"]  = pd.to_numeric(work["rank"],  errors="coerce")

    # 1着賞金 = レース内最大賞金
    work["race_max_prize"] = work.groupby("race_id")["prize"].transform("max")
    work["log_prize"]      = np.log1p(work["race_max_prize"].fillna(0))
    work["is_win"]         = np.where(work["rank"].notna(), (work["rank"] == 1).astype(float), np.nan)

    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    grp = work_sorted["horse_id"]

    s_win       = work_sorted.groupby("horse_id")["is_win"].shift(1).fillna(0)
    s_log_prize = work_sorted.groupby("horse_id")["log_prize"].shift(1).fillna(0)

    # 重み付き勝率: Σ(win × log_prize) / Σ(log_prize)
    cum_win_w  = (s_win * s_log_prize).groupby(grp).cumsum()
    cum_w      = s_log_prize.groupby(grp).cumsum()
    quality_wr = pd.Series(
        (cum_win_w / cum_w.replace(0, np.nan)).values,
        index=work_sorted.index,
    )

    # 過去の平均レースレベル（expanding mean of log_prize）
    avg_level = work_sorted.groupby("horse_id")["log_prize"].transform(
        lambda x: x.shift(1).expanding().mean()
    )

    # 格上/格下指標
    uplift = pd.Series(
        (work_sorted["log_prize"].values / pd.Series(avg_level.values, index=work_sorted.index).replace(0, np.nan)),
        index=work_sorted.index,
    )

    df["horse_quality_win_rate"] = quality_wr.reindex(df.index)
    df["horse_avg_race_level"]   = pd.Series(avg_level.values, index=work_sorted.index).reindex(df.index)
    df["class_uplift"]           = uplift.reindex(df.index)

    df["horse_quality_win_rate_relative"] = (
        df["horse_quality_win_rate"]
        - df.groupby("race_id")["horse_quality_win_rate"].transform("mean")
    )

    return df


def _load_omega_data() -> pd.DataFrame:
    """omegaData ディレクトリから全 JSON を読み込み (race_id, horse_id) keyed な DataFrame を返す。結果をキャッシュ。"""
    global _omega_df_cache
    if _omega_df_cache is not None:
        return _omega_df_cache

    if not OMEGA_DATA_PATH.exists():
        _omega_df_cache = pd.DataFrame(columns=["race_id", "horse_id", "omega_score", "omega_mark"])
        return _omega_df_cache

    records = []
    for p in OMEGA_DATA_PATH.glob("*.json"):
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            continue
        race_id = str(d.get("race_id", p.stem))
        for h in d.get("horses", []):
            horse_id = str(h.get("horse_id", ""))
            if not horse_id:
                continue
            records.append({
                "race_id":     race_id,
                "horse_id":    horse_id,
                "omega_score": h.get("omega_score"),
                "omega_mark":  _MARK_ORDER.get(h.get("omega"), np.nan),
            })

    _omega_df_cache = pd.DataFrame(records) if records else pd.DataFrame(
        columns=["race_id", "horse_id", "omega_score", "omega_mark"]
    )
    return _omega_df_cache


def calculate_omega_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    keibalab Ω指数に基づく特徴量を追加する。リーク無し（レース前公開情報）。

    omega_score          : Ωスコア（0-100）。高いほど評価が高い。
    omega_score_relative : レース内相対値（自身スコア - レース平均）。
    omega_score_rank     : レース内順位（1=最高スコア）。
    omega_mark           : Ωマーク序数値（◎=6…★=0）。
    """
    omega_df = _load_omega_data()
    if omega_df.empty:
        for col in ["omega_score", "omega_score_relative", "omega_score_rank", "omega_mark"]:
            df[col] = np.nan
        return df

    df_work = df[["race_id", "horse_id"]].copy()
    df_work["race_id"]  = df_work["race_id"].astype(str)
    df_work["horse_id"] = df_work["horse_id"].astype(str)

    merged = df_work.merge(omega_df, on=["race_id", "horse_id"], how="left")
    merged.index = df_work.index

    _score = pd.to_numeric(merged["omega_score"], errors="coerce")
    df["omega_score"] = _score.where(_score >= 0)  # -1 (無効値) を NaN に
    df["omega_mark"]  = pd.to_numeric(merged["omega_mark"],  errors="coerce")

    df["omega_score_relative"] = (
        df["omega_score"] - df.groupby("race_id")["omega_score"].transform("mean")
    )
    df["omega_score_rank"] = df.groupby("race_id")["omega_score"].transform(
        lambda x: x.rank(ascending=False, method="min")
    )

    return df


def calculate_prev_track_type_match(df: pd.DataFrame) -> pd.Series:
    """
    前走と今走のコース種別（芝/ダート）が一致するかのフラグ（1=一致, 0=不一致）。
    初出走は NaN。芝→芝、ダ→ダの連続出走かどうかを表す。
    """
    if "horse_id" not in df.columns or "track_type" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "track_type"]].copy()
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev_track = work_sorted.groupby("horse_id")["track_type"].shift(1)
    match = (work_sorted["track_type"] == prev_track).astype(float)
    match[prev_track.isna()] = np.nan
    return pd.Series(match.values, index=work_sorted.index).reindex(df.index)


def calculate_horse_weight_trend(df: pd.DataFrame) -> pd.Series:
    """
    直近3走の馬体重トレンド（1走前 - 3走前）/ 2。
    正 = 増加傾向、負 = 減少傾向（絞れている）。
    2走分以上データがない場合は NaN。
    """
    if "horse_id" not in df.columns or "horse_weight" not in df.columns:
        return pd.Series(np.nan, index=df.index)
    work = df[["horse_id", "race_id", "horse_weight"]].copy()
    work["horse_weight"] = pd.to_numeric(work["horse_weight"], errors="coerce")
    work_sorted = work.sort_values(["horse_id", "race_id"], key=_chrono_key)
    prev1 = work_sorted.groupby("horse_id")["horse_weight"].shift(1)
    prev3 = work_sorted.groupby("horse_id")["horse_weight"].shift(3)
    trend = (prev1 - prev3) / 2
    return pd.Series(trend.values, index=work_sorted.index).reindex(df.index)


def calculate_horse_weight_trend_3m(df: pd.DataFrame, window_days: int = 90) -> pd.Series:
    """
    直近window_days（デフォルト90日=3ヶ月）以内の同馬の過去レース（今回のレースは含まない）の
    馬体重を対象に、日数×体重の最小二乗回帰の傾き（kg/日）を返す。

    horse_weight_trend（レース数固定の(1走前-3走前)/2）と異なり、レース間隔のばらつきを
    日数で正規化する。ウィンドウ内に2走未満しかない場合はNaN（サンプル数の閾値を明示せず、
    直近3ヶ月に十分な出走がない馬は自然にNaNになる）。
    """
    required = ["horse_id", "race_id", "date", "horse_weight"]
    if not all(c in df.columns for c in required):
        return pd.Series(np.nan, index=df.index)

    work = df[required].copy()
    work["horse_weight"] = pd.to_numeric(work["horse_weight"], errors="coerce")
    work = work.dropna(subset=["date"])
    if work.empty:
        return pd.Series(np.nan, index=df.index)
    work = work.sort_values(["horse_id", "date", "race_id"], key=_chrono_key)

    results: dict = {}

    for _, g in work.groupby("horse_id", sort=False):
        n = len(g)
        if n < 3:
            continue
        dates   = g["date"].values.astype("datetime64[D]").astype(np.float64)
        weights = g["horse_weight"].values.astype(np.float64)
        labels  = g.index.to_numpy()

        j_start = 0
        sum_x = sum_y = sum_xy = sum_xx = 0.0
        count = 0
        for i in range(n):
            if i > 0:
                xi, yi = dates[i - 1], weights[i - 1]
                if not np.isnan(yi):
                    sum_x += xi; sum_y += yi; sum_xy += xi * yi; sum_xx += xi * xi
                    count += 1
            while j_start < i and (dates[i] - dates[j_start]) > window_days:
                xj, yj = dates[j_start], weights[j_start]
                if not np.isnan(yj):
                    sum_x -= xj; sum_y -= yj; sum_xy -= xj * yj; sum_xx -= xj * xj
                    count -= 1
                j_start += 1
            if count >= 2:
                denom = count * sum_xx - sum_x * sum_x
                if denom != 0:
                    results[labels[i]] = (count * sum_xy - sum_x * sum_y) / denom

    if not results:
        return pd.Series(np.nan, index=df.index)
    return pd.Series(results).reindex(df.index)


def calculate_horse_weight_trend_weighted(
    df: pd.DataFrame, window_days: int = 90, halflife_days: float = 30.0, shrink_c: float = 1.5
) -> pd.Series:
    """
    horse_weight_trend_3m の重み付け改良版。

    直近window_days（90日）以内の同馬の過去レース（今回のレースは含まない）を対象に、
    「日数×体重」の重み付き最小二乗回帰の傾き（kg/日）を返す。重みは指数減衰
    （半減期halflife_days=30日）で直近ほど大きくする。ウィンドウ外の点は完全に除外し
    （遠い点のレバレッジ問題を回避）、ウィンドウ内では単純な等重み回帰ではなく直近重視にする。

    有効重み（Σw）が小さい馬（ウィンドウ内のレースが少ない・古い）ほど傾きを0（トレンドなし）
    に収縮する（shrink_c）。ウィンドウ内に2走未満しかない場合はNaN。
    """
    from collections import deque as _deque

    required = ["horse_id", "race_id", "date", "horse_weight"]
    if not all(c in df.columns for c in required):
        return pd.Series(np.nan, index=df.index)

    work = df[required].copy()
    work["horse_weight"] = pd.to_numeric(work["horse_weight"], errors="coerce")
    work = work.dropna(subset=["date"])
    if work.empty:
        return pd.Series(np.nan, index=df.index)
    work = work.sort_values(["horse_id", "date", "race_id"], key=_chrono_key)

    lam = np.log(2) / halflife_days
    results: dict = {}

    for _, g in work.groupby("horse_id", sort=False):
        n = len(g)
        if n < 3:
            continue
        # 数値安定化のため馬ごとに最初のレースを日数原点にする（傾きの値には影響しない）
        dates0  = g["date"].values.astype("datetime64[D]").astype(np.float64)
        dates   = dates0 - dates0[0]
        weights = g["horse_weight"].values.astype(np.float64)
        labels  = g.index.to_numpy()

        pts: "_deque" = _deque()  # (date, weight) のうちウィンドウ内にある過去レース
        S0 = S1 = Sy = Sxy = Sxx = 0.0
        last_date = None

        for i in range(n):
            xi, yi = dates[i], weights[i]

            if last_date is not None:
                dt = xi - last_date
                if dt > 0:
                    decay = np.exp(-lam * dt)
                    S0 *= decay; S1 *= decay; Sy *= decay; Sxy *= decay; Sxx *= decay

            while pts and (xi - pts[0][0]) > window_days:
                px, py = pts.popleft()
                if not np.isnan(py):
                    w = np.exp(-lam * (xi - px))
                    S0 -= w; S1 -= w * px; Sy -= w * py; Sxy -= w * px * py; Sxx -= w * px * px

            if len(pts) >= 2:
                denom = S0 * Sxx - S1 * S1
                if denom != 0:
                    slope = (S0 * Sxy - S1 * Sy) / denom
                    results[labels[i]] = slope * S0 / (S0 + shrink_c)

            last_date = xi
            if not np.isnan(yi):
                pts.append((xi, yi))
                S0 += 1.0; S1 += xi; Sy += yi; Sxy += xi * yi; Sxx += xi * xi

    if not results:
        return pd.Series(np.nan, index=df.index)
    return pd.Series(results).reindex(df.index)


def extract_race_number(df: pd.DataFrame) -> pd.Series:
    """
    race_id末尾2桁からレース番号（1〜12）を抽出。
    後半レースほど格が高い傾向（11R・12Rはメインレース）。
    """
    return df["race_id"].astype(str).str[-2:].astype(int)


def load_race_grade(df: pd.DataFrame) -> pd.Series:
    """
    parse_race_grade.py で生成した data/race_grades.json を読み込み、
    race_id ごとのレース格スコアを返す。
    0=新馬 1=未勝利 2=1勝 3=2勝 4=3勝 5=OP/特別 6=G3 7=G2 8=G1 9=NAR-A1
    JSONが存在しない場合は NaN を返す。
    """
    import os as _os, json as _json
    grade_path = _os.path.join(
        _os.path.dirname(__file__), "..", "..", "data", "race_grades.json"
    )
    if not _os.path.exists(grade_path):
        return pd.Series(np.nan, index=df.index)
    with open(grade_path, encoding="utf-8") as fh:
        grade_map = _json.load(fh)
    return df["race_id"].astype(str).map(grade_map).astype(float)


_weather_cache: "dict | None" = None
_race_dates_cache: "dict | None" = None

def load_weather_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    fetch_weather.py で生成した data/weather_daily.json と data/race_dates.json を
    読み込み、気象特徴量を返す。
    返すカラム: weather_temp_mean, weather_temp_max, weather_temp_min,
                weather_precip, weather_wind_speed, weather_humidity
    JSONが存在しない場合は全 NaN を返す。
    降水量 NaN（'--' = 痕跡降水）は 0 に変換。
    """
    import os as _os, json as _json
    global _weather_cache, _race_dates_cache

    cols = ["weather_temp_mean", "weather_temp_max", "weather_temp_min",
            "weather_precip", "weather_wind_speed", "weather_humidity"]

    weather_path = _os.path.join(_os.path.dirname(__file__), "..", "..", "data", "weather_daily.json")
    dates_path   = _os.path.join(_os.path.dirname(__file__), "..", "..", "data", "race_dates.json")

    if not _os.path.exists(weather_path) or not _os.path.exists(dates_path):
        return pd.DataFrame(np.nan, index=df.index, columns=cols)

    if _weather_cache is None:
        with open(weather_path, encoding="utf-8") as fh:
            _weather_cache = _json.load(fh)
    if _race_dates_cache is None:
        with open(dates_path, encoding="utf-8") as fh:
            _race_dates_cache = _json.load(fh)

    rows = []
    for race_id in df["race_id"].astype(str):
        date_str = _race_dates_cache.get(race_id)
        venue    = race_id[4:6]
        key      = f"{venue}_{date_str}" if date_str else None
        w        = _weather_cache.get(key, {}) if key else {}
        rows.append({
            "weather_temp_mean":  w.get("temp_mean"),
            "weather_temp_max":   w.get("temp_max"),
            "weather_temp_min":   w.get("temp_min"),
            "weather_precip":     w.get("precip") if w.get("precip") is not None else 0.0,
            "weather_wind_speed": w.get("wind_speed"),
            "weather_humidity":   w.get("humidity"),
        })

    result = pd.DataFrame(rows, index=df.index)
    # 降水量 NaN (='--' で取得できなかった日) も 0 に変換
    result["weather_precip"] = result["weather_precip"].fillna(0.0)
    return result
