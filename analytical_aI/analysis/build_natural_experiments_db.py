"""
「実験計画法」検討で候補B・C・E・D(いずれも見送り→ユーザー指示で追加実施)のための
SQLiteデータベース構築スクリプト。

背景:
  data_scientist/20260922_investigation_notes.md §4/§6 で比較検討した5候補のうち、
  候補A(枠番バイアス)のみ先行実施済み(frame_bias_test.R)。
  ユーザーから「一応全部やってみて」との指示があり、残り4候補も実施する。
  A(枠番=抽選)と異なり、B/C/D/Eは**割り当てが非ランダムな自然発生変数**であり、
  「実験計画法」というより観察研究(observational study)に近い。この点は各テストの
  レポートに明記する(投資ノート§3の弱点をそのまま引き継ぐことを承知の上で実施)。

候補:
  B. 季節×馬齢(3歳馬の夏季斤量恩恵): is_young(age<=3) × is_summer(6-9月) の交互作用
  C. 馬体重増減方向: weight_change を増加(>+4kg)/減少(<-4kg)/安定(-4~+4kg)の3群に分け好走率を比較
  E. 距離短縮ローテーション: 前走より距離が短くなった馬(is_shorten)の好走率
  D. オッズ変動(早期→確定): data/keibaodds_tanpuku.json (547レースのみracedataと一致)を使用

前処理基準(既存と同じ):
  - ばんえい(venue_code=65)除外
  - 障害競走(レース内最小time>160秒)除外
  - distance列の平均値混入バグ(1434.558906)の行を除外

実行:
  .venv/bin/python3 -m analytical_aI.analysis.build_natural_experiments_db
"""
import json
import os
import sqlite3
import sys
from pathlib import Path

import pandas as pd

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data

DB_PATH = Path(project_root) / "data" / "cache" / "natural_experiments_analysis.db"
RACE_DATES_PATH = Path(project_root) / "data" / "race_dates.json"
KEIBAODDS_PATH = Path(project_root) / "data" / "keibaodds_tanpuku.json"

DISTANCE_BUG_VALUE = 1434.558906
SUMMER_MONTHS = {6, 7, 8, 9}
WEIGHT_CHANGE_THRESHOLD = 4  # ±4kg(事前決定。安定/増加/減少の3群分割に使う)


def load_base_df() -> pd.DataFrame:
    print("=== 生データ読み込み・前処理 ===")
    records = load_and_process_race_data(str(DATA_PATH))
    df = pd.DataFrame(records)
    df["venue_code"] = df["race_id"].astype(str).str[4:6]
    df["rank_num"] = pd.to_numeric(df["rank"], errors="coerce")

    df = df[df["venue_code"] != "65"].copy()
    min_time = df.groupby("race_id")["time"].transform("min")
    df = df[min_time <= 160].copy()
    df = df[df["distance"] != DISTANCE_BUG_VALUE].copy()
    df = df.dropna(subset=["track_type", "rank_num"])

    df["is_win"] = (df["rank_num"] == 1).astype(int)
    df["is_place"] = (df["rank_num"] <= 3).astype(int)

    with open(RACE_DATES_PATH, encoding="utf-8") as f:
        race_dates = json.load(f)
    df["date"] = df["race_id"].astype(str).map(race_dates)
    df = df.dropna(subset=["date"]).copy()
    df["date"] = df["date"].astype(str)
    df["month"] = df["date"].str[4:6].astype(int)

    print(f"base rows: {len(df):,} / races: {df['race_id'].nunique():,}")
    return df


def build_candidate_b(df: pd.DataFrame) -> pd.DataFrame:
    """候補B: 季節(is_summer) x 馬齢(is_young) の交互作用"""
    out = df.copy()
    out["is_summer"] = out["month"].isin(SUMMER_MONTHS).astype(int)
    out["is_young"] = (out["age"] <= 3).astype(int)
    return out[["race_id", "is_young", "is_summer", "is_win", "is_place"]]


def build_candidate_c(df: pd.DataFrame) -> pd.DataFrame:
    """候補C: 馬体重増減方向(3群)"""
    out = df.dropna(subset=["weight_change"]).copy()

    def categorize(x):
        if x > WEIGHT_CHANGE_THRESHOLD:
            return "increase"
        if x < -WEIGHT_CHANGE_THRESHOLD:
            return "decrease"
        return "stable"

    out["weight_change_category"] = out["weight_change"].apply(categorize)
    return out[["race_id", "weight_change_category", "is_win", "is_place"]]


def build_candidate_e(df: pd.DataFrame) -> pd.DataFrame:
    """候補E: 距離短縮ローテーション(前走比で距離が短くなったか)"""
    out = df.dropna(subset=["horse_id"]).copy()
    out = out.sort_values(["horse_id", "date", "race_id"])
    out["prev_distance"] = out.groupby("horse_id")["distance"].shift(1)
    out = out.dropna(subset=["prev_distance"]).copy()
    out["is_shorten"] = (out["distance"] < out["prev_distance"]).astype(int)
    return out[["race_id", "is_shorten", "is_win", "is_place"]]


def build_candidate_d() -> pd.DataFrame:
    """候補D: 早期オッズ→確定オッズの短縮率(shrink_ratio)と勝敗の関係
    keibaoddsデータ(996レース)のうちracedataに存在するrace_idのみを対象にする。
    """
    print("\n=== 候補D: keibaodds結合 ===")
    with open(KEIBAODDS_PATH, encoding="utf-8") as f:
        odds_data = json.load(f)

    records = load_and_process_race_data(str(DATA_PATH))
    race_df = pd.DataFrame(records)
    race_df["venue_code"] = race_df["race_id"].astype(str).str[4:6]
    race_df["rank_num"] = pd.to_numeric(race_df["rank"], errors="coerce")
    race_df = race_df[race_df["venue_code"] != "65"].copy()
    min_time = race_df.groupby("race_id")["time"].transform("min")
    race_df = race_df[min_time <= 160].copy()
    race_df = race_df.dropna(subset=["rank_num"])
    race_df["is_win"] = (race_df["rank_num"] == 1).astype(int)
    race_df["is_place"] = (race_df["rank_num"] <= 3).astype(int)
    race_df["race_id"] = race_df["race_id"].astype(str)

    rows = []
    matched_races = 0
    for race_id, race in odds_data.items():
        if race_id not in set(race_df["race_id"]):
            continue
        matched_races += 1
        for horse_number, h in race.get("horses", {}).items():
            rows.append({
                "race_id": race_id,
                "horse_number": int(horse_number),
                "final_odds": h.get("final_odds"),
                "early_odds": h.get("early_odds"),
                "shrink_ratio": h.get("shrink_ratio"),
            })
    odds_df = pd.DataFrame(rows)
    print(f"keibaoddsとracedataが一致したレース数: {matched_races}")

    merged = odds_df.merge(
        race_df[["race_id", "horse_number", "is_win", "is_place"]],
        on=["race_id", "horse_number"], how="inner",
    )
    merged = merged.dropna(subset=["shrink_ratio", "final_odds"])
    print(f"結合後の出走頭数: {len(merged):,}")
    return merged[["race_id", "final_odds", "shrink_ratio", "is_win", "is_place"]]


def main():
    df = load_base_df()

    b = build_candidate_b(df)
    c = build_candidate_c(df)
    e = build_candidate_e(df)
    d = build_candidate_d()

    print("\n=== 各候補の行数 ===")
    print("B(季節x馬齢):", len(b))
    print("C(体重増減):", len(c))
    print("E(距離短縮):", len(e))
    print("D(オッズ変動):", len(d))

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    b.to_sql("candidate_b", conn, index=False, if_exists="replace")
    c.to_sql("candidate_c", conn, index=False, if_exists="replace")
    e.to_sql("candidate_e", conn, index=False, if_exists="replace")
    d.to_sql("candidate_d", conn, index=False, if_exists="replace")
    conn.commit()
    conn.close()
    print(f"\nSQLiteファイルに保存: {DB_PATH}")


if __name__ == "__main__":
    main()
