"""
keibaodds 生JSON(全券種) → 馬ごとの「最後のclock時点」(発走1〜2分前)の券種別 最小オッズ・投票率 を抽出。
出力: data/keibaodds_multi.json  {race_id: {馬番: {券種: [min_odds, vote_rate]}}}
券種: tanpuku huku wide umaren umatan trio tierce (time_min_odds / time_vote_rates の系列。ラベルは新しい順、
      "最終オッズ"ラベルは除外し、HH:MM の最も新しい点=最後のclockを使う)
使い方: .venv/bin/python3 functions/scrape/parse_keibaodds_multi.py
"""
import glob, json, os
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "..", "data", "keibaodds_multi.json")
TYPES = ["tanpuku", "huku", "wide", "umaren", "umatan", "trio", "tierce"]

out = {}
for p in sorted(glob.glob(os.path.join(HERE, "keibaoddsRawJsonData_full", "*.json"))):
    d = json.load(open(p, encoding="utf-8"))
    for race in (d.get("jra_info") or {}).get("race_info") or []:
        rid = (race.get("link_info") or {}).get("netkeiba")
        if not rid:
            continue
        tl = (race.get("odds_info") or {}).get("time_odds_times") or {}
        hs = {}
        for num, h in (race.get("horse_info") or {}).items():
            tmo, tvr = h.get("time_min_odds") or {}, h.get("time_vote_rates") or {}
            row = {}
            for t in TYPES:
                labs = tl.get(t) or []
                idx = next((i for i, l in enumerate(labs) if l != "最終オッズ"), None)
                o, v = tmo.get(t) or [], tvr.get(t) or []
                if idx is None or len(o) != len(labs) or len(v) != len(labs):
                    continue
                row[t] = [o[idx], v[idx]]
            if row:
                hs[num] = row
        if hs:
            out[rid] = hs
json.dump(out, open(OUT, "w"))
print(len(out), "races")
