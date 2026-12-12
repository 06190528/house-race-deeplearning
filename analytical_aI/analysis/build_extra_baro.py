"""netkeiba 調子偏差値(data/netkeiba_barometer.pkl)から data/cache/extra_baro.pkl を作る(eval_v2_extra の --extra baro 用)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_baro   (先に functions/scrape/parse_race_pages.py --kind nk_baro)
列(B6): baro(今回偏差値)、baro_rel(baro - そのレースの平均)、baro_rank(レース内順位)、uprise_rank(上昇度の順位)、baro_p1(前走の偏差値)、baro_chg(baro - 前走偏差値)
キー (race_id, horse_number)。ページの人気・オッズ・着順は読まない(parse側で保存していない)。値なし=NaN(NAR・取得なし)。
"""
import os, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
b = pd.read_pickle(os.path.join(root, "data/netkeiba_barometer.pkl")).dropna(subset=["umaban"]).copy()
b = b.rename(columns={"umaban": "horse_number"}); b["horse_number"] = b["horse_number"].astype(int); b["race_id"] = b["race_id"].astype(str)
b = b.drop_duplicates(["race_id", "horse_number"])
b["baro_rel"] = b["baro"] - b.groupby("race_id")["baro"].transform("mean")
b["baro_p1"] = b["p1_dev"]; b["baro_chg"] = b["baro"] - b["p1_dev"]
o = b[["race_id", "horse_number", "baro", "baro_rel", "baro_rank", "uprise_rank", "baro_p1", "baro_chg"]].astype({"baro": float})
o.to_pickle(os.path.join(root, "data/cache/extra_baro.pkl")); print(o.shape, o.notna().mean().round(3).to_dict(), "レース", o.race_id.nunique())
