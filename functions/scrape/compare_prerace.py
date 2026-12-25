#!/usr/bin/env python3
"""capture_prerace_nar.py が保存した出馬表(発走前)と結果ページ(発走後)で、当日の入力の値が同じかを比べる。登録 memos/prereg_prerace_check.md

使い方(functions/scrape で。bs4 が要る): python compare_prerace.py [--date YYYYMMDD …]   (既定は保存のある全日)。Windows では ..\\..\\.venv-win\\Scripts\\python.exe で実行(Python312 には bs4 が無い)
出力: 項目ごとの不一致の割合と例。着順・タイム・払戻は読まない(前向き検証の成績を見ないため)。
比べる項目: 天候・馬場状態・距離・本賞金 / 馬番・性齢・斤量・騎手・調教師・馬体重・増減。取消(発走前にいて結果に居ない馬)は数だけ。
"""
import argparse, glob, json, os, re
from bs4 import BeautifulSoup

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "preraceRawData")
ITEMS = ["天候", "馬場", "距離", "本賞金", "馬番", "性齢", "斤量", "騎手", "調教師", "馬体重", "増減"]


def parse(path, kind):
    s = BeautifulSoup(json.load(open(path, encoding="utf-8"))["body"], "html.parser")
    head = " ".join(x.get_text(" ", strip=True) for x in s.select(".RaceData01, .RaceData02"))
    f = lambda p: (re.search(p, head) or [None, None])[1]
    race = {"天候": f(r"天候\s*:\s*(\S+)"), "馬場": f(r"馬場\s*:\s*(\S+)"), "距離": f(r"(\d{3,4})m"), "本賞金": f(r"本賞金\s*:\s*([\d.、,]+)")}
    horses = {}
    for r in s.select(".ShutubaTable tr.HorseList" if kind == "shutuba" else ".ResultTableWrap tr"):
        cells = [td.get_text(" ", strip=True) for td in r.find_all("td")]
        link = lambda k: next((m.group(1) for a in r.find_all("a", href=True) for m in [re.search(rf"/{k}/(?:result/recent/)?(\w+)", a["href"])] if m), None)
        hid = link("horse")
        if not hid:
            continue
        pick = lambda p: next((m for c in cells for m in [re.fullmatch(p, c)] if m), None)
        w = next((m for c in cells for m in [re.match(r"(\d{3,4})\s*\(\s*([+-]?\d+)\s*\)", c)] if m), None)   # 後ろの欄が混ざることがある
        sa, kg = pick(r"[牡牝セ]\s*\d+"), pick(r"\d\d\.\d")
        horses[hid] = {"馬番": cells[1 if kind == "shutuba" else 2], "性齢": sa and sa.group(0).replace(" ", ""), "斤量": kg and kg.group(0),
                       "騎手": link("jockey"), "調教師": link("trainer"), "馬体重": w and w.group(1), "増減": w and str(int(w.group(2)))}
    return race, horses


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--date", nargs="*"); a = ap.parse_args()
    n = {k: [0, 0, 0, []] for k in ITEMS}   # 比べた数, 不一致, 発走前に無い, 例
    races = gone = 0
    for d in a.date or sorted(os.listdir(RAW)):
        for pre in sorted(glob.glob(os.path.join(RAW, d, "[0-9]*_shutuba.json"))):
            post = pre.replace("_shutuba", "_result")
            if not os.path.exists(post):
                continue
            (r0, h0), (r1, h1) = parse(pre, "shutuba"), parse(post, "result")
            races += 1; gone += len(set(h0) - set(h1))
            pairs = [(k, r0[k], r1[k], os.path.basename(pre)[:12]) for k in r0]
            pairs += [(k, h0[h][k], h1[h][k], f"{os.path.basename(pre)[:12]} {h}") for h in set(h0) & set(h1) for k in h0[h]]
            for k, x, y, who in pairs:
                if y is None:
                    continue
                n[k][0] += 1
                if x is None:
                    n[k][2] += 1
                elif x != y:
                    n[k][1] += 1; n[k][3].append((who, x, y))
    print(f"レース {races} / 発走前にいて結果に居ない馬 {gone}")
    for k, (c, bad, miss, ex) in n.items():
        print(f"{k}: 比較 {c} 不一致 {bad} 発走前に無い {miss}" + (f"  例 {ex[:3]}" if ex else ""))


if __name__ == "__main__":
    main()
