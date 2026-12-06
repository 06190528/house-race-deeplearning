#!/usr/bin/env python3
"""Yahoo!スポーツナビ競馬の「AI予想」ページ(保存済みHTML)を、馬ごとの行にまとめる(Stage2)。
入力: functions/scrape/yahooKeibaRawHtmlData/ の /keiba/race/predict/<id>(JRA)と /keiba_local/race/predict/ai/<id>(NAR)
出力: data/yahoo_ai_predict.pkl  列: race_key(Yahoo ID), kind(jra/nar), umaban, name, style1, style2(脚質: 1逃げ 2先行 3差し 4追込。第1/第2候補。無ければNaN), mark(honmei/taikou/tanana/rensita/空)
注意: ページは取得時点(多くはレース後)の内容。マークは1レース4頭前後だけ(◎○▲△)。2024-12より前は mark が空。予想がレース前に確定していた保証は未確認。
      ページにはレース結果・払戻も載るが、ここでは取り出さない(リーク防止)。
使い方: .venv/bin/python functions/scrape/parse_yahoo_predict.py
"""
import json, os, re
import pandas as pd
HERE = os.path.dirname(os.path.abspath(__file__)); RAW = os.path.join(HERE, "yahooKeibaRawHtmlData")
ROW = re.compile(r'<tr class="hr-tableForeMark__row">(.*?)</tr>', re.S)
rows = []; seen = set()
for l in open(os.path.join(RAW, "index.jsonl"), encoding="utf-8"):
    r = json.loads(l)
    if r.get("status") != 200: continue
    m = re.search(r"/keiba/race/predict/(\d+)$", r["url"]); kind = "jra"
    if not m: m = re.search(r"/keiba_local/race/predict/ai/(\d+)$", r["url"]); kind = "nar"
    if not m or m.group(1) in seen: continue
    seen.add(m.group(1)); h = open(os.path.join(RAW, "pages", r["file"]), encoding="utf-8").read()
    i = h.find('id="p_mark"'); 
    if i < 0: continue
    for t in ROW.finditer(h[i:]):
        b = t.group(1)
        nums = re.findall(r'--number">(?:<span[^>]*>)?(\d+)', b)
        nm = re.search(r'--name">.*?>([^<]+)</a>', b, re.S)
        if len(nums) < 2: continue
        sq = re.findall(r'<li class="hr-runStyle__square">(.*?)</li>', b, re.S)
        st = {"first": None, "second": None}
        for k, s in enumerate(sq):
            for w in ("first", "second"):
                if f"hr-runStyle__{w}" in s: st[w] = k + 1
        mk = re.search(r'hr-iconPredict--(\w+)', b)
        rows.append(dict(race_key=m.group(1), kind=kind, umaban=int(nums[1]), name=nm.group(1).strip() if nm else None,
                         style1=st["first"], style2=st["second"], mark=mk.group(1) if mk else ""))
df = pd.DataFrame(rows); out = os.path.join(HERE, "..", "..", "data", "yahoo_ai_predict.pkl"); df.to_pickle(out)
print(len(df), "馬 /", df.race_key.nunique(), "レース", df.kind.value_counts().to_dict(), "→", os.path.abspath(out))
print("脚質あり %.1f%% / マークあり %.1f%%" % (100 * df.style1.notna().mean(), 100 * (df.mark != "").mean()))
print(df.mark.value_counts().to_dict()); print(df.head(3).to_string())
