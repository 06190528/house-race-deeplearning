"""有望な項目の有無を、標本ページで数える(読み取り専用。結果・払戻との関係は見ない)。

使い方(Windows): python survey_unused_items.py <functions/scrape> [標本の間引き=40]
  - keiba.go.jp 成績表: 全馬コーナー通過順の有無、並走の括弧、間隔記号(= -)、調教師・馬体重の欠け(年別)
  - keiba.go.jp 出馬表: 変更情報の欄の値、能力試験の語
  - 競馬ブック 近況(kinkyo): 地方所属の馬で、日付つきの記事がある割合
  - 競馬ブック 地方調教(cyokyo): 時計らしい数字があるページの中身
"""
import html, json, re, sys
from collections import Counter, defaultdict
from pathlib import Path

root = Path(sys.argv[1])
step = int(sys.argv[2]) if len(sys.argv) > 2 else 40


def pages(src, rx, every):
    d = root / src
    n = 0
    with (d / "index.jsonl").open(encoding="utf-8", errors="replace") as h:
        for line in h:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("status") != 200 or not rx.search(r.get("url", "")):
                continue
            n += 1
            if n % every:
                continue
            p = d / "pages" / r["file"]
            yield r["url"], (p if p.is_file() else d / r["file"]).read_text(encoding="utf-8", errors="replace")


def text(t):
    t = re.sub(r"(?is)<(script|style)\b.*?</\1>", "", t)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", t)))


res = defaultdict(Counter)
for url, t in pages("keibaGoJpRawHtmlData", re.compile(r"TodayRaceInfo/RaceMarkTable\?"), step):
    y = re.search(r"k_raceDate=(\d{4})", url).group(1)
    s = text(t)
    c = res[y]
    c["pages"] += 1
    i = s.find("全馬コーナー通過順")
    if i < 0:
        continue
    sec = s[i: s.find("※", i)].replace(" ", "")
    lines = re.findall(r"[1-4１-４]コーナー([0-9,()=\-－―＝・]+)", sec)
    if lines:
        c["corner"] += 1
        c["paren"] += any("(" in x for x in lines)
        c["gap_eq"] += any("=" in x or "＝" in x for x in lines)
        c["gap_dash"] += any(re.search(r"[\-－―]", x) for x in lines)
print("RaceMarkTable", {y: dict(c) for y, c in sorted(res.items()) if y >= "2016"}, flush=True)

chg, words, n = Counter(), Counter(), 0
for url, t in pages("keibaGoJpRawHtmlData", re.compile(r"TodayRaceInfo/DebaTable\?k_raceDate=202"), step // 2):
    n += 1
    s = text(t)
    words.update({w for w in ("能力試験", "能力検査", "能検", "騎手変更", "出走取消", "競走除外", "ブリンカー", "馬場水分", "転入") if w in s})
    for m in re.findall(r'<td[^>]*class="[^"]*(?:henko|change)[^"]*"[^>]*>(.*?)</td>', t, re.S):
        chg[text(m).strip()[:20]] += 1
    if n == 3:
        i = t.find("変更情報")
        print("HEADER_HTML", re.sub(r"\s+", " ", t[i - 200: i + 2500]))
print("DebaTable pages", n, dict(words), chg.most_common(20), flush=True)

nar_pref = "大井|船橋|浦和|川崎|北海道|岩手|水沢|盛岡|金沢|笠松|名古屋|愛知|兵庫|園田|西脇|高知|佐賀"
c = Counter()
for url, t in pages("keibabookRawHtmlData", re.compile(r"db/uma/\d+/kinkyo$"), 5):
    s = text(t)
    if not re.search(r"厩舎\((?:%s)\)" % nar_pref, s):
        c["not_nar"] += 1
        continue
    c["nar"] += 1
    i = s.find("日付 区分 近況")
    sec = s[i: s.find("成績、配当等", i)] if i >= 0 else ""
    k = re.findall(r"\d+/\d+ (\S+)", sec)
    c["nar_with_entry"] += bool(k)
    c.update("kind=" + x for x in k)
print("kinkyo", c.most_common(15), flush=True)

m = 0
for url, t in pages("keibabookRawHtmlData", re.compile(r"chihou/cyokyo/"), 1):
    x = re.search(r">\s*(\d{2}\.\d)\s*<", t)
    if x:
        m += 1
        if m in (1, 40, 80):
            print("CYOKYO", url, re.sub(r"\s+", " ", t[max(0, x.start() - 1200): x.start() + 400]))
