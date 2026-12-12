#!/usr/bin/env python3
"""Yahoo競馬 NARのAI予想ページ(keiba_local/race/predict/ai/<id>)を、馬ごとの脚質行にまとめ、プロジェクトの race_id に結ぶ(Stage2)。
入力: functions/scrape/yahooKeibaRawHtmlData/pages/keiba_local__race__predict__ai/*.html (ファイル名=Yahooのレース番号 YYYYMMDD+場2桁+回2桁+R2桁)
出力: data/yahoo_nar_style.pkl  列: yk(Yahooレース番号), date, umaban, name, sq1..sq4(逃げ/先行/差し/追込の各マス: 1.0=強い◀, 0.5=弱い◁, 0=無印),
      has_mark(その馬に脚質の印があるか), race_id, horse_number(突合できたものだけ。日付+馬番+馬名で、racedata/ のNARレースに結ぶ)
注意: ページに載る結果・払戻・馬番連の買い目は取り出さない(リーク防止)。取り出すのは出馬表の枠・馬番・馬名・脚質のマスだけ。
使い方: .venv/bin/python3 functions/scrape/parse_yahoo_nar_predict.py
"""
import json, os, re
import pandas as pd
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
PAGES = os.path.join(HERE, "yahooKeibaRawHtmlData", "pages", "keiba_local__race__predict__ai")
ROW = re.compile(r'<tr class="hr-tableForeMark__row">(.*?)</tr>', re.S)
rows = []; nrace = 0; nopage = 0
for f in sorted(os.listdir(PAGES)):
    if not f.endswith(".html"): continue
    yk = f[:-5]; h = open(os.path.join(PAGES, f), encoding="utf-8").read()
    i = h.find('id="p_mark"')
    if i < 0: nopage += 1; continue
    got = False
    for t in ROW.finditer(h[i:]):
        b = t.group(1)
        nums = re.findall(r'data--number">\s*(\d+)\s*</td>', b)
        nm = re.search(r'--name">.*?>([^<]+)</a>', b, re.S)
        sq = re.findall(r'<li class="hr-runStyle__square">(.*?)</li>', b, re.S)
        if len(nums) < 1 or len(sq) != 4: continue
        v = [1.0 if "hr-runStyle__first" in s else 0.5 if "hr-runStyle__second" in s else 0.0 for s in sq]
        rows.append(dict(yk=yk, date=yk[:8], umaban=int(nums[0]), name=nm.group(1).strip() if nm else None,
                         sq1=v[0], sq2=v[1], sq3=v[2], sq4=v[3], has_mark=any(x > 0 for x in v))); got = True
    nrace += got
df = pd.DataFrame(rows)
print(f"ページ {len(os.listdir(PAGES))} / 馬表あり {nrace} / p_markなし {nopage} / 馬 {len(df)} / 印あり馬 {df.has_mark.mean():.3f}")
# race_id への突合: 日付+馬番+馬名
rd = json.load(open(os.path.join(ROOT, "data", "race_dates.json")))
want = set(df["date"]); key = {}
for rid, dt in rd.items():
    if dt in want and "30" <= rid[4:6] <= "55":
        try: j = json.load(open(os.path.join(HERE, "racedata", f"{rid}.json")))
        except Exception: continue
        for hh in j["horses"]: key[(dt, hh.get("horse_number"), hh.get("horse_name"))] = rid
df["race_id"] = [key.get((d, u, n)) for d, u, n in zip(df["date"], df["umaban"], df["name"])]
df["horse_number"] = df["umaban"]
print("race_id が付いた馬:", df.race_id.notna().sum(), "/", len(df), "(", round(df.race_id.notna().mean(), 3), ")")
# 1つのYahooレース番号が複数のrace_idに割れていないか
x = df.dropna(subset=["race_id"]).groupby("yk")["race_id"].nunique(); print("Yahooレース→race_id 数の分布:", x.value_counts().to_dict())
df.to_pickle(os.path.join(ROOT, "data", "yahoo_nar_style.pkl")); print("保存 data/yahoo_nar_style.pkl")
