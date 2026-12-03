"""
keibaodds NAR 生JSON(keibaoddsRawJsonData_nar/) → data/keibaodds_timeseries_nar.json
JRA版 parse_keibaodds_timeseries.parse_race を再利用(形式は同じ)。NARは「最終オッズ」ラベルが先頭('最終')の場合がある点に注意(下で正規化)。
使い方: .venv/bin/python3 functions/scrape/parse_keibaodds_timeseries_nar.py
"""
import glob, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import parse_keibaodds_timeseries as P

out, why_c = {}, {}
for p in sorted(glob.glob(os.path.join(HERE, "keibaoddsRawJsonData_nar", "*.json"))):
    d = json.load(open(p, encoding="utf-8")); date = os.path.basename(p)[:-5]
    for race in (d.get("nar_info") or {}).get("race_info") or []:
        # NARの確定ラベルは「最終」。JRA版は「最終オッズ」を前提にしているので置換
        for k, v in ((race.get("odds_info") or {}).get("time_odds_times") or {}).items():
            race["odds_info"]["time_odds_times"][k] = [P.FINAL_LABEL if x == "最終" else x for x in v]
        res, why = P.parse_race(race, date)
        if res is None: why_c[why] = why_c.get(why, 0) + 1; continue
        rid, rec = res; out[rid] = rec
json.dump(out, open(os.path.join(HERE, "..", "..", "data", "keibaodds_timeseries_nar.json"), "w"), ensure_ascii=False, separators=(",", ":"))
print(len(out), "races; skipped:", why_c)
