"""各ソースの index.jsonl を行単位で読み、URLの型ごとの件数(HTTP200)を出す(読み取り専用)。

使い方(Windows。Macから scp して実行):
  python survey_unused_index.py <functions/scrape のパス> <出力ディレクトリ>
出力: <出力>/index_patterns.tsv  (source, pattern, n200, n_other, MB, 取得日の最初, 最後, URL例)
型 = パスの数字列を N に、クエリは key名だけ(値は *)にしたもの。keibabook の馬・騎手IDも N にまとめる。
"""
import json, re, sys
from pathlib import Path
from urllib.parse import urlparse

SOURCES = ["oddsparkRawHtmlData", "keibaGoJpRawHtmlData", "keibabookRawHtmlData",
           "yahooKeibaRawHtmlData", "netkeibaHorseRawHtmlData", "keibanomiryokuRawHtmlData"]


def pattern(url):
    u = urlparse(url)
    p = re.sub(r"(/db/(?:kyusya|kisyu|banuma)/)[^/]+", r"\1N", u.path)
    p = re.sub(r"\d+", "N", p)
    q = "&".join(sorted({kv.split("=")[0] for kv in u.query.split("&") if kv}))
    return u.netloc + p + ("?" + q if q else "")


def main(root, out):
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for s in SOURCES:
        f = root / s / "index.jsonl"
        if not f.exists():
            print(s, "index.jsonl なし")
            continue
        g = {}
        with f.open(encoding="utf-8", errors="replace") as h:
            for line in h:
                try:
                    r = json.loads(line)
                    url = r["url"]
                except Exception:
                    continue
                k = pattern(url)
                e = g.setdefault(k, [set(), 0, 0, "9", "", url])
                if r.get("status") == 200:
                    if url not in e[0]:
                        e[2] += r.get("bytes") or 0
                    e[0].add(url)
                else:
                    e[1] += 1
                at = (r.get("fetched_at") or "")[:10]
                if at:
                    e[3], e[4] = min(e[3], at), max(e[4], at)
        for k, e in sorted(g.items(), key=lambda x: -len(x[1][0])):
            rows.append([s, k, len(e[0]), e[1], round(e[2] / 1e6), e[3], e[4], e[5]])
        print(s, "types", len(g), flush=True)
    with (out / "index_patterns.tsv").open("w", encoding="utf-8") as h:
        for r in rows:
            h.write("\t".join(map(str, r)) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
