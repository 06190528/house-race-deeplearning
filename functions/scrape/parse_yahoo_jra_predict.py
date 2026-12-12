#!/usr/bin/env python3
"""Yahoo競馬 JRAの予想ページ(AI予想 /keiba/race/predict/<id> と /predict/ai/<id>、専門家予想 /predict/pro/<id>)を馬ごとの行にまとめる(Stage2)。
入力: functions/scrape/yahooKeibaRawHtmlData/pages/{keiba__race__predict, keiba__race__predict__ai, keiba__race__predict__pro}/<id>.html (id=YY+場2+回2+日2+R2。race_id='20'+id)
出力: data/yahoo_jra_ai.pkl  列: race_id, horse_number, name, sq1..sq4(脚質マス 強1.0/弱0.5/0), has_style, mark(AI印 0無/5本命/4対抗/3単穴/2連下)
      data/yahoo_jra_pro.pkl 列: race_id, horse_number, name, m1..m4(専門家4名の印スコア 5/4/3/2/0。列名順=ページ見出し順), experts(見出し)
結果・払戻・買い目は取り出さない(リーク防止)。
使い方: python functions/scrape/parse_yahoo_jra_predict.py [--base functions/scrape/yahooKeibaRawHtmlData/pages]
"""
import argparse, os, re
import pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--base", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "yahooKeibaRawHtmlData", "pages")); ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data"))
a = ap.parse_args()
ROW = re.compile(r'<tr class="hr-tableForeMark__row">(.*?)</tr>', re.S)
SC = {"honmei": 5, "taikou": 4, "tanana": 3, "rensita": 2}
def mark(s):
    m = re.search(r"hr-iconPredict--(\w+)", s); return SC.get(m.group(1), 0) if m else 0
def rows_of(h):
    m = re.search(r'<table[^>]*hr-tableForeMark[^>]*>', h)
    if not m: return -1, []
    i = m.start(); j = h.find("</table>", i); return i, [t.group(1) for t in ROW.finditer(h[i:j])]
def num_name(b):
    nums = re.findall(r'data--number">(?:<span[^>]*>)?(\d+)', b); nm = re.search(r'--name">.*?>([^<]+)</a>', b, re.S)
    return (int(nums[1]) if len(nums) >= 2 else None), (nm.group(1).strip() if nm else None)
ai = {}; npg = 0
for d in ("keiba__race__predict", "keiba__race__predict__ai"):
    p = os.path.join(a.base, d)
    if not os.path.isdir(p): continue
    for f in sorted(os.listdir(p)):
        yk = f[:-5]
        if yk in ai or not f.endswith(".html"): continue
        h = open(os.path.join(p, f), encoding="utf-8").read(); i, rs = rows_of(h)
        out = []
        for b in rs:
            u, nm = num_name(b); sq = re.findall(r'<li class="hr-runStyle__square">(.*?)</li>', b, re.S)
            if u is None or len(sq) != 4: continue
            v = [1.0 if "hr-runStyle__first" in s else 0.5 if "hr-runStyle__second" in s else 0.0 for s in sq]
            out.append(dict(race_id="20" + yk, horse_number=u, name=nm, sq1=v[0], sq2=v[1], sq3=v[2], sq4=v[3], has_style=any(x > 0 for x in v), mark=mark(b)))
        if out: ai[yk] = out
    npg = len(ai)
dfa = pd.DataFrame([r for v in ai.values() for r in v])
print("AI: ページ", len(ai), "馬", len(dfa), "印あり馬", int((dfa["mark"] > 0).sum()), "脚質あり率 %.3f" % dfa.has_style.mean()); dfa.to_pickle(os.path.join(a.out, "yahoo_jra_ai.pkl"))
pro = []; p = os.path.join(a.base, "keiba__race__predict__pro"); nr = 0
for f in sorted(os.listdir(p)):
    if not f.endswith(".html"): continue
    yk = f[:-5]; h = open(os.path.join(p, f), encoding="utf-8").read(); i, rs = rows_of(h)
    if i < 0: continue
    heads = re.findall(r'--text" scope="col">([^<]+)</th>', h[i:i + 3000]); got = False
    for b in rs:
        u, nm = num_name(b); cells = re.findall(r'data--text">(.*?)</td>', b, re.S)
        if u is None or len(cells) != len(heads) or len(heads) == 0: continue
        r = dict(race_id="20" + yk, horse_number=u, name=nm, experts="|".join(heads))
        for k, c in enumerate(cells[:4]): r[f"m{k+1}"] = mark(c)
        pro.append(r); got = True
    nr += got
dfp = pd.DataFrame(pro); print("PRO: レース", nr, "馬", len(dfp)); dfp.to_pickle(os.path.join(a.out, "yahoo_jra_pro.pkl"))
print(dfp.experts.value_counts().head(5).to_dict() if len(dfp) else "")
