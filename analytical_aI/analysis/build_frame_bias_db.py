"""
枠番(post position)バイアス実験のための SQLite データベース構築スクリプト。

背景:
  data_scientist/20260922_investigation_notes.md で計画した「枠番バイアスは
  会場(コース形状)によって効果の向きが違うのではないか」という仮説を、
  Rでの統計検定(カイ二乗検定・二元配置分散分析)にかけるための土台データを作る。

  日本の中央競馬の枠順はレース確定後に抽選で決まり、馬の実力とは独立に
  割り当てられる。そのため frame_number<=4(内枠) / 5-8(外枠) というルールベースの
  2群分割は、疑似ランダム化比較として扱える(詳細は investigation_notes.md §8.4)。

対象コース(投資ノート§8.1で確定、パイロット集計で使った4会場そのまま採用):
  小倉(10) 芝1200m / 福島(03) 芝1200m / 東京(05) 芝1400m / 中京(07) 芝1400m

前処理基準(既存のpreprocessor.py・sql_seasonal_analysis.pyと同じ):
  - ばんえい(venue_code=65)除外
  - 障害競走(レース内最小timeが160秒超)除外
  - distance列の平均値混入バグ(1434.558906)の行を除外(memos/TASKS.md参照)

SQL/R分業(投資ノート§8.6):
  ここではテーブルを作るだけで、GROUP BY集計・統計検定はRスクリプト
  (frame_bias_test.R)側でRSQLite経由のSQLとして行う。

実行:
  .venv/bin/python3 -m analytical_aI.analysis.build_frame_bias_db
"""
import os
import sys
import sqlite3
from pathlib import Path

import pandas as pd

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data

DB_PATH = Path(project_root) / "data" / "cache" / "frame_bias_analysis.db"

# (venue_code, distance) -> venue_name。investigation_notes.md §5.1のパイロット集計と同一条件。
TARGET_COURSES = {
    ("10", 1200.0): "小倉",
    ("03", 1200.0): "福島",
    ("05", 1400.0): "東京",
    ("07", 1400.0): "中京",
}
DISTANCE_BUG_VALUE = 1434.558906


def build_database() -> None:
    print("=== 1. 生データ読み込み ===")
    records = load_and_process_race_data(str(DATA_PATH))
    df = pd.DataFrame(records)

    df["venue_code"] = df["race_id"].astype(str).str[4:6]
    df["rank_num"] = pd.to_numeric(df["rank"], errors="coerce")

    # 既存の前処理基準(ばんえい・障害・distanceバグ)を踏襲
    df = df[df["venue_code"] != "65"].copy()
    min_time = df.groupby("race_id")["time"].transform("min")
    df = df[min_time <= 160].copy()
    df = df[df["distance"] != DISTANCE_BUG_VALUE].copy()
    df = df.dropna(subset=["track_type", "rank_num", "frame_number"])

    # 対象4会場×距離のみに絞り込み
    df = df[df["track_type"] == "芝"].copy()
    key = list(zip(df["venue_code"], df["distance"]))
    df["venue_name"] = [TARGET_COURSES.get(k) for k in key]
    df = df.dropna(subset=["venue_name"]).copy()

    df["is_win"] = (df["rank_num"] == 1).astype(int)
    df["is_place"] = (df["rank_num"] <= 3).astype(int)
    df["frame_group"] = df["frame_number"].apply(lambda x: "inner" if x <= 4 else "outer")

    races = df[["race_id", "venue_code", "venue_name", "track_type", "distance"]].drop_duplicates("race_id")
    horses = df[[
        "race_id", "venue_name", "frame_number", "frame_group",
        "rank_num", "is_win", "is_place",
    ]].copy()

    print(f"races: {len(races):,} 件 / horses: {len(horses):,} 件")
    print(races.groupby("venue_name").size())

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    races.to_sql("races", conn, index=False, if_exists="replace")
    horses.to_sql("horses", conn, index=False, if_exists="replace")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_horses_race_id ON horses(race_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_races_race_id ON races(race_id)")
    conn.commit()
    conn.close()
    print(f"\nSQLiteファイルに保存: {DB_PATH}")


if __name__ == "__main__":
    build_database()
