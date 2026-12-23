"""raceData(レースごとのJSON)から、確定オッズだけを1つの表に取り出す(過去レースの市場の評価を作る用。束MR)。
使い方(Mac、約1分): .venv/bin/python3 -m analytical_aI.analysis.extract_final_odds <出力.pkl>
出力: race_id(str), horse_number(int), odds_final(float。無ければNaN)。注意: 確定オッズなので、同じ行のレースの特徴量には使わない。
"""
import json, multiprocessing as mp, os, sys
import numpy as np, pandas as pd
D = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "functions/scrape/raceData"))


def one(f):
    r = json.load(open(os.path.join(D, f))); return [(str(r["race_id"]), h.get("horse_number"), h.get("odds")) for h in r["horses"]]


if __name__ == "__main__":
    fs = sorted(x for x in os.listdir(D) if x.endswith(".json"))
    with mp.Pool(8) as p: rows = [y for x in p.imap_unordered(one, fs, chunksize=500) for y in x]
    d = pd.DataFrame(rows, columns=["race_id", "horse_number", "odds_final"]); d["odds_final"] = pd.to_numeric(d["odds_final"], errors="coerce")
    d = d[d["horse_number"].notna()]; d["horse_number"] = d["horse_number"].astype(int); d = d.sort_values(["race_id", "horse_number"]).reset_index(drop=True)
    d.to_pickle(sys.argv[1]); print(len(fs), "レース", d.shape, "重複", int(d.duplicated(["race_id", "horse_number"]).sum())); print(d.odds_final.notna().groupby(d.race_id.str[:4]).mean().round(4).to_dict())
