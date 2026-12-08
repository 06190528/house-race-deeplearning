"""騎手×距離帯 / 調教師×距離帯(200m刻み)の「前日まで」勝率(ベイズ平滑化)を、追加列 data/cache/extra_distcond.pkl として作る。

使い方(プロジェクトルートで):
  .venv/bin/python3 -m analytical_aI.analysis.build_extra_distcond
  # 評価: eval_v2_extra run --extra distcond --cols jd_win jd_win_rel td_win td_win_rel --out runs/d1_distcond_s100 ...

旧 calculate_jockey_distance_win_rate / calculate_trainer_distance_win_rate(feature_engineering.py)との違い(リーク修正):
  旧: race_id順のshift(1)累積。調教師は同一レースに複数頭を出すので、同一レースの他馬の結果を見る。同日の混入もある。
  本版: _daily_expanding_rate(当日分を引く=同日・同一レースを含めない、事前率は固定PRIOR_WIN)。C=3は旧と同じ。
列: jd_win / jd_win_rel(騎手×距離帯) / td_win / td_win_rel(調教師×距離帯)
"""
import os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)


def main():
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.feature_engineering import _daily_expanding_rate
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    jcol = "jockey_id" if "jockey_id" in df.columns else "jockey"
    tcol = "trainer_id" if "trainer_id" in df.columns else "trainer"
    d = df[["race_id", "horse_number", jcol, tcol, "distance", "date", "rank"]].copy()
    d["horse_number"] = d["horse_number"].astype(int)
    d["db"] = (pd.to_numeric(d["distance"], errors="coerce") // 200 * 200)
    d.loc[d["db"].isna(), "db"] = np.nan
    d["jd_win"] = _daily_expanding_rate(d, [jcol, "db"], C=3.0)
    d["td_win"] = _daily_expanding_rate(d, [tcol, "db"], C=3.0)
    for c in ("jd_win", "td_win"):
        d[c + "_rel"] = d[c] - d.groupby("race_id")[c].transform("mean")
    cols = ["jd_win", "jd_win_rel", "td_win", "td_win_rel"]
    o = d[["race_id", "horse_number"] + cols]
    assert not o.duplicated(["race_id", "horse_number"]).any()
    out = os.path.join(root, "data", "cache", "extra_distcond.pkl")
    o.to_pickle(out)
    print("保存", out, o.shape)
    print(o[cols].describe().T.to_string())
    print("欠損率", o[cols].isna().mean().round(4).to_dict())


if __name__ == "__main__":
    main()
