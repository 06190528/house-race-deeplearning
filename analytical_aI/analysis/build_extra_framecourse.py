"""枠番×(場×芝ダ×距離)の「前日まで」の複勝率(ベイズ平滑化)を、追加列 data/cache/extra_framecourse.pkl として作る。

使い方(プロジェクトルートで):
  .venv/bin/python3 -m analytical_aI.analysis.build_extra_framecourse
  # 評価: eval_v2_extra run --extra framecourse --cols fc_place fc_place_rel --out runs/c_framecourse ...

旧 calculate_frame_course_bias(feature_engineering.py)との違い(リーク修正):
  - 旧: race_id順のshift(1)累積。同じ枠の2頭が同一レースにいると、2頭目が1頭目の結果を見る。同日の別レースの混入もある。
        平滑化の事前率に全期間(未来を含む)の平均を使っていた。
  - 本版: (キー, 日付)単位で集計して当日分を引く(_daily_cum_counts、同日・同一レースを含めない)。事前率は固定値(学習期間~2025-05-13の複勝率)。
列: fc_place(平滑化複勝率) / fc_place_rel(レース内平均との差)。C=15は旧と同じ。
"""
import os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)


def main():
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.feature_engineering import _daily_cum_counts
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    d = df[["race_id", "horse_number", "frame_number", "track_type", "distance", "date", "rank"]].copy()
    d["horse_number"] = d["horse_number"].astype(int)
    d["frame_number"] = pd.to_numeric(d["frame_number"], errors="coerce")
    rank = pd.to_numeric(d["rank"], errors="coerce")
    venue = d["race_id"].astype(str).str[4:6]
    d["course_key"] = venue + "_" + d["track_type"].astype(str) + "_" + d["distance"].astype(str)
    d.loc[d["track_type"].isna() | d["distance"].isna(), "course_key"] = np.nan
    # 事前率: 学習期間(~2025-05-13)の複勝率(固定)
    tr = (pd.to_datetime(d["date"]) <= "2025-05-13") & rank.notna()
    prior = float((rank[tr] <= 3).mean())
    print("事前複勝率(固定値)", round(prior, 4))
    # _daily_cum_counts は rank==1 を勝ちとして数えるので、複勝(<=3)を 1、それ以外を 2 に置き換えて渡す
    w = pd.DataFrame({"frame_number": d["frame_number"], "course_key": d["course_key"], "date": d["date"],
                      "rank": np.where(rank.notna(), np.where(rank <= 3, 1.0, 2.0), np.nan)}, index=d.index)
    cw, cn, valid = _daily_cum_counts(w, ["frame_number", "course_key"])
    C = 15.0
    res = (cw + C * prior) / (cn + C)
    d["fc_place"] = np.where(valid, res, np.nan)
    d["fc_place_rel"] = d["fc_place"] - d.groupby("race_id")["fc_place"].transform("mean")
    o = d[["race_id", "horse_number", "fc_place", "fc_place_rel"]]
    assert not o.duplicated(["race_id", "horse_number"]).any()
    out = os.path.join(root, "data", "cache", "extra_framecourse.pkl")
    o.to_pickle(out)
    print("保存", out, o.shape)
    print(o[["fc_place", "fc_place_rel"]].describe().T.to_string())
    print("欠損率", o["fc_place"].isna().mean())


if __name__ == "__main__":
    main()
