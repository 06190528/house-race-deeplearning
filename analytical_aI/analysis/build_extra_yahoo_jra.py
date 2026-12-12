"""Yahoo JRAのAI予想(脚質)と専門家予想(印)から、data/cache/extra_yahoo_jra.pkl を作る(eval_v2_extra の --extra yahoo_jra 用)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_yahoo_jra   (先に functions/scrape/parse_yahoo_jra_predict.py)
列: ys_n,ys_s,ys_d,ys_o,ys_pos,ys_rel (脚質。ys_posは強度重みつき平均位置1..4、ys_relはそのレースの印あり馬の平均との差。脚質印の無い馬・ページ無しはNaN)
    yp_sum(専門家4名の印スコア5/4/3/2/0の合計), yp_hon(◎の人数), yp_n(印をつけた人数), yp_rel(yp_sum-そのレースの平均)。専門家ページが無いレース(8R未満など)はNaN
キーは (race_id, horse_number)。結果は使わない。
"""
import os, numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
a = pd.read_pickle(os.path.join(root, "data/yahoo_jra_ai.pkl")); a = a[a["has_style"]].drop_duplicates(["race_id", "horse_number"]).copy()
W = a[["sq1", "sq2", "sq3", "sq4"]].values; a["ys_pos"] = (W * np.arange(1, 5)).sum(1) / W.sum(1)
a["ys_rel"] = a["ys_pos"] - a.groupby("race_id")["ys_pos"].transform("mean")
a = a.rename(columns={"sq1": "ys_n", "sq2": "ys_s", "sq3": "ys_d", "sq4": "ys_o"})[["race_id", "horse_number", "ys_n", "ys_s", "ys_d", "ys_o", "ys_pos", "ys_rel"]]
p = pd.read_pickle(os.path.join(root, "data/yahoo_jra_pro.pkl")).drop_duplicates(["race_id", "horse_number"]).copy()
M = p[["m1", "m2", "m3", "m4"]].values
p["yp_sum"] = M.sum(1).astype(float); p["yp_hon"] = (M == 5).sum(1).astype(float); p["yp_n"] = (M > 0).sum(1).astype(float)
p["yp_rel"] = p["yp_sum"] - p.groupby("race_id")["yp_sum"].transform("mean")
p = p[["race_id", "horse_number", "yp_sum", "yp_hon", "yp_n", "yp_rel"]]
o = a.merge(p, on=["race_id", "horse_number"], how="outer"); o["horse_number"] = o["horse_number"].astype(int)
assert not o.duplicated(["race_id", "horse_number"]).any()
o.to_pickle(os.path.join(root, "data/cache/extra_yahoo_jra.pkl")); print(o.shape, o.notna().mean().round(3).to_dict())
