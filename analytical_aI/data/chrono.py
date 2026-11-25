"""時系列順の並び・分割ヘルパー（race_idは年+会場+回+日+Rで、日付順ではない）。

使い方:
    from analytical_aI.data.chrono import chrono_races, split_by_date
    races = chrono_races(df)              # (date, race_id) 昇順のrace_idリスト（dfに date 列が必要）
    train, unseen = split_by_date(df, 0.8) # 同じ日付が両側にまたがらない日付境界で分割

注意: sorted(df['race_id'].unique()) は日付順ではない（同年内は会場順）。分割・前半後半の切り分けには必ずこちらを使う。
"""
import pandas as pd


def chrono_races(df: pd.DataFrame) -> list:
    """(date, race_id) 昇順のユニークなrace_idのリスト。dateがNaTなら例外。"""
    r = df[["race_id", "date"]].drop_duplicates("race_id")
    if r["date"].isna().any():
        raise ValueError("date が NaT のレースがある（race_dates.json に無い race_id）")
    return r.sort_values(["date", "race_id"])["race_id"].tolist()


def split_by_date(df: pd.DataFrame, ratio: float):
    """レース数で ratio の位置を日付境界に丸めて (前, 後) に分割。"""
    r = df[["race_id", "date"]].drop_duplicates("race_id")
    per_day = r.groupby("date").size().sort_index()
    cum = per_day.cumsum()
    cut_date = cum[cum >= ratio * len(r)].index[0]  # この日までを前側に含める
    before = df[df["date"] <= cut_date].copy()
    after = df[df["date"] > cut_date].copy()
    return before, after
