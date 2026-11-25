"""リーク検査（切り詰め検定）。

ある日付Dについて、「Dより前の全レース + D当日のレースR1つだけ」で特徴量を作り直し、
全データで作った時のレースRの特徴量と比べる。一致しなければ、未来のレース、または当日の別レースの結果が混入している。

使い方:
    .venv/bin/python3 -m analytical_aI.analysis.check_leak_truncation [--dates 20200105,20230611,20250202]
出力: 特徴量ごとの不一致行数（0なら混入なし）。同一レース内の同一キー(owner/sire/trainer)で値が一致するかも確認する。終了コード: 不一致があれば1。
"""
import argparse
import sys
import numpy as np
import pandas as pd

from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data
from analytical_aI.data.preprocessor import preprocess_data, FEATURE_COLS
from analytical_aI.data.chrono import chrono_races


import json
from pathlib import Path
_RACE_DATES = json.load(open(Path(__file__).parent.parent.parent / "data" / "race_dates.json"))


def main(dates):
    raw = load_and_process_race_data(DATA_PATH)
    raw_ids = {r["race_id"] for r in raw}
    full, _ = preprocess_data(raw)
    rid_date = full.drop_duplicates("race_id").set_index("race_id")["date"]
    cols = [c for c in FEATURE_COLS if c in full.columns]
    if dates == ["auto"]:  # 開催日のある日から、時期の違う2日を選ぶ
        days = sorted(full["date"].unique())
        dates = [days[int(len(days) * 0.5)], days[int(len(days) * 0.9)]]
    bad_total = 0
    # 不変条件(リークB): 同一レース内で同じキーの馬は、そのキーの累積特徴量が全頭同じ値になるはず
    for key, feat in [("owner_id", "owner_win_rate_expanding"), ("sire_id", "sire_win_rate_expanding"),
                      ("trainer_id", "trainer_win_rate_expanding")]:
        if key in full.columns and feat in full.columns:
            nun = full[full[key].notna()].groupby(["race_id", key], observed=True)[feat].nunique()
            n_bad = int((nun > 1).sum())
            print(f"同一レース内の{key}で{feat}が不一致: {n_bad}/{len(nun)} グループ")
            bad_total += n_bad
    for d in dates:
        d = pd.Timestamp(d)
        day = full[full["date"] == d]
        if day.empty:
            print(f"{d.date()}: レース無し、スキップ"); continue
        races = chrono_races(day)
        target = races[len(races) // 2]  # 当日の中ほどのレース（前後に同日の別レースがある）
        # 生データの全レースから選ぶ（前処理で除外されるレースも、全データ版の累積には入っているため）
        keep_ids = {r for r in raw_ids if _RACE_DATES.get(str(r)) is not None and pd.Timestamp(_RACE_DATES[str(r)]) < d} | {target}
        sub_raw = [r for r in raw if r["race_id"] in keep_ids]
        sub, _ = preprocess_data(sub_raw)
        a = full[full["race_id"] == target].set_index("horse_number")[cols].sort_index()
        b = sub[sub["race_id"] == target].set_index("horse_number")[cols].sort_index()
        print(f"{d.date()} target={target} 同日レース数={len(races)} 行数 full={len(a)} sub={len(b)}")
        for c in cols:
            x, y = a[c], b[c].reindex(a.index)
            if pd.api.types.is_numeric_dtype(x):
                diff = ~(np.isclose(x.astype(float), y.astype(float), equal_nan=True, rtol=1e-9, atol=1e-9))
            else:
                diff = (x.astype(str) != y.astype(str))
            if diff.sum():
                bad_total += int(diff.sum())
                print(f"  不一致 {c}: {int(diff.sum())}/{len(a)}  full={list(x[diff][:3])} sub={list(y[diff][:3])}")
    print("結果:", "混入なし" if bad_total == 0 else f"不一致あり（{bad_total}）")
    return 1 if bad_total else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dates", default="auto")
    sys.exit(main(ap.parse_args().dates.split(",")))
