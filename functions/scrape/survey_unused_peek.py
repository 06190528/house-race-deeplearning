"""指定したURLに合うページを数件選び、script/style を除いた本文テキストを出す(読み取り専用)。

使い方(Windows): python survey_unused_peek.py <functions/scrape> <source> <URL正規表現> [件数=2] [最大文字=2500] [本文内の検索語]
検索語を付けると、その語の周辺だけを出す。index.jsonl は行単位で読み、合うURLを等間隔に選ぶ。
"""
import html, json, re, sys
from pathlib import Path

root, src, rx = Path(sys.argv[1]), sys.argv[2], re.compile(sys.argv[3])
n = int(sys.argv[4]) if len(sys.argv) > 4 else 2
mx = int(sys.argv[5]) if len(sys.argv) > 5 else 2500
kw = sys.argv[6] if len(sys.argv) > 6 else None
d = root / src
hits = []
with (d / "index.jsonl").open(encoding="utf-8", errors="replace") as h:
    for line in h:
        try:
            r = json.loads(line)
        except Exception:
            continue
        if r.get("status") == 200 and rx.search(r.get("url", "")):
            hits.append((r["url"], r.get("file"), r.get("fetched_at")))
print("match", len(hits))
step = max(1, len(hits) // (n + 1))
for url, f, at in hits[step::step][:n]:
    p = d / "pages" / f
    if not p.is_file():
        p = d / f
    raw = p.read_bytes()
    t = raw.decode("utf-8", "replace")
    if t.count("�") > 50:
        t = raw.decode("cp932", "replace")
    t = re.sub(r"(?is)<(script|style|noscript)\b.*?</\1>", "", t)
    t = re.sub(r"(?i)</(tr|p|div|li|h\d|table|dl|dt|dd)>|<br[^>]*>", "\n", t)
    t = html.unescape(re.sub(r"<[^>]+>", " ", t))
    t = "\n".join(x for x in (re.sub(r"\s+", " ", l).strip() for l in t.split("\n")) if x)
    print("=====", url, at, len(t))
    if kw:
        for m in list(re.finditer(kw, t))[:8]:
            print("..", t[max(0, m.start() - 120): m.end() + 200].replace("\n", " / "))
    else:
        print(t[:mx])
