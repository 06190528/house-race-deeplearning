"""
SQL(SQLite)で生データを集計し、「牝馬は夏季に勝率が上がる」という仮説を
統計的検定(カイ二乗検定)で検証するスクリプト。

背景:
  memos/domain_knowledge.md の「1. 夏は牝馬」は外部レポートからの引用であり、
  自データでの再検証はまだ行われていなかった。このスクリプトで自データを用いて検証する。

やること:
  1. functions/scrape/racedata/*.json (生データ) と data/race_dates.json を
     SQLiteのテーブルに読み込む(ばんえい・障害競走は既存の前処理と同じ基準で除外)
  2. SQLのGROUP BY/JOINで 性別×季節(夏フラグ) 別の勝率を集計
  3. 牝馬・牡馬それぞれについて 夏 vs 非夏 の勝率差をカイ二乗検定で検定

実行:
  .venv/bin/python3 -m analytical_aI.analysis.sql_seasonal_analysis
"""
import json
import os
import sqlite3
import sys
from pathlib import Path

import pandas as pd
from scipy.stats import chi2_contingency

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data

DB_PATH = Path(project_root) / "data" / "cache" / "seasonal_sql_analysis.db"
RACE_DATES_PATH = Path(project_root) / "data" / "race_dates.json"
REPORT_PATH = Path(project_root) / "memos" / "reports" / "20260922_seasonal_sex_win_rate.md"

SUMMER_MONTHS = {6, 7, 8, 9}


def build_database() -> sqlite3.Connection:
    print("=== 1. 生データ読み込み ===")
    records = load_and_process_race_data(str(DATA_PATH))
    df = pd.DataFrame(records)

    with open(RACE_DATES_PATH, encoding="utf-8") as f:
        race_dates = json.load(f)
    df["date"] = df["race_id"].astype(str).map(race_dates)
    df = df.dropna(subset=["date"])
    df["month"] = df["date"].astype(str).str[4:6].astype(int)
    df["venue_code"] = df["race_id"].astype(str).str[4:6]

    # 前処理(preprocessor.py)と同じ除外基準: ばんえい(venue=65)・障害競走
    df = df[df["venue_code"] != "65"].copy()
    min_time = df.groupby("race_id")["time"].transform("min")
    df = df[min_time <= 160].copy()

    df["is_win"] = (df["rank"] == 1).astype(int)
    df["is_summer"] = df["month"].isin(SUMMER_MONTHS).astype(int)

    races = df[["race_id", "date", "month", "is_summer", "weather"]].drop_duplicates("race_id")
    horses = df[["race_id", "sex", "age", "rank", "is_win", "popularity", "odds"]].copy()

    conn = sqlite3.connect(":memory:")
    races.to_sql("races", conn, index=False)
    horses.to_sql("horses", conn, index=False)
    conn.execute("CREATE INDEX idx_horses_race_id ON horses(race_id)")
    conn.execute("CREATE INDEX idx_races_race_id ON races(race_id)")
    print(f"races: {len(races):,} 件 / horses: {len(horses):,} 件")

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    file_conn = sqlite3.connect(DB_PATH)
    conn.backup(file_conn)
    file_conn.close()
    print(f"SQLiteファイルに保存: {DB_PATH}")

    return conn


def run_sql_aggregation(conn: sqlite3.Connection) -> pd.DataFrame:
    print("\n=== 2. SQL集計: 性別×季節(夏フラグ)別の勝率 ===")
    query = """
        SELECT
            h.sex,
            r.is_summer,
            COUNT(*) AS starts,
            SUM(h.is_win) AS wins,
            ROUND(100.0 * SUM(h.is_win) / COUNT(*), 2) AS win_rate_pct
        FROM horses h
        JOIN races r ON h.race_id = r.race_id
        WHERE h.sex IN ('牝', '牡')
        GROUP BY h.sex, r.is_summer
        ORDER BY h.sex, r.is_summer
    """
    result = pd.read_sql_query(query, conn)
    print(result.to_string(index=False))
    return result


def run_significance_test(conn: sqlite3.Connection, sex: str) -> dict:
    query = """
        SELECT r.is_summer, h.is_win, COUNT(*) AS n
        FROM horses h
        JOIN races r ON h.race_id = r.race_id
        WHERE h.sex = ?
        GROUP BY r.is_summer, h.is_win
    """
    df = pd.read_sql_query(query, conn, params=(sex,))
    table = (
        df.pivot(index="is_summer", columns="is_win", values="n")
        .reindex(index=[0, 1], columns=[0, 1])
        .fillna(0)
    )
    chi2, p_value, dof, _ = chi2_contingency(table.values)
    win_rate_summer = table.loc[1, 1] / table.loc[1].sum() * 100
    win_rate_other = table.loc[0, 1] / table.loc[0].sum() * 100
    return {
        "sex": sex,
        "win_rate_summer_pct": round(win_rate_summer, 2),
        "win_rate_other_pct": round(win_rate_other, 2),
        "diff_pt": round(win_rate_summer - win_rate_other, 2),
        "chi2": round(chi2, 2),
        "p_value": p_value,
        "n_summer": int(table.loc[1].sum()),
        "n_other": int(table.loc[0].sum()),
    }


def write_report(agg: pd.DataFrame, tests: list[dict]):
    lines = [
        "# 20260922 — 「夏は牝馬」仮説のSQL+統計的検証",
        "",
        "## 背景",
        "`memos/domain_knowledge.md` の「1. 夏は牝馬」は外部レポートの引用値で、自データ未検証だった。",
        "自前の生データ(functions/scrape/racedata)をSQLiteに読み込み、GROUP BY/JOINで集計し、",
        "カイ二乗検定で夏季(6〜9月)とそれ以外で勝率に有意差があるかを検証した。",
        "",
        "## SQL集計結果(性別×夏フラグ別 勝率)",
        "```",
        agg.to_string(index=False),
        "```",
        "",
        "## 統計的検定(カイ二乗検定: 夏フラグ × 勝敗)",
        "",
        "| 性別 | 夏季勝率 | 非夏季勝率 | 差(pt) | chi2 | p値 | 夏季N | 非夏季N |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for t in tests:
        lines.append(
            f"| {t['sex']} | {t['win_rate_summer_pct']}% | {t['win_rate_other_pct']}% | "
            f"{t['diff_pt']:+.2f} | {t['chi2']} | {t['p_value']:.2e} | {t['n_summer']:,} | {t['n_other']:,} |"
        )
    lines += [
        "",
        "## 判定",
    ]
    for t in tests:
        sig = "有意差あり(p<0.05)" if t["p_value"] < 0.05 else "有意差なし(p>=0.05)"
        lines.append(f"- {t['sex']}馬: {sig}")
    lines += [
        "",
        "## 次のアクション",
        "- `memos/domain_knowledge.md` の該当セクションに「自データで検証済み」の結果を追記する",
        "- 有意差が確認できた場合のみ `sex_summer_win_rate` 特徴量の実装検討をTASKS.mdへ追加する",
    ]
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
    print(f"\nレポートを書き出しました: {REPORT_PATH}")


def main():
    conn = build_database()
    agg = run_sql_aggregation(conn)
    print("\n=== 3. 統計的検定 ===")
    tests = [run_significance_test(conn, sex) for sex in ("牝", "牡")]
    for t in tests:
        print(t)
    write_report(agg, tests)


if __name__ == "__main__":
    main()
