"""NARレースに対する、ページ種別ごとの取得済み被覆を年別に数える(読み取り専用。中身は見ない)。

使い方(Windows): python survey_unused_cov.py <プロジェクトルート> <出力tsv>
分母: data/race_dates.json の NAR(場コード30-55) + functions/scrape/prep_new5/meta.json(穴埋め分)。ばんえい(65)は除く。
分子: 各ソースの index.jsonl のURLから (日付, 場, R) を作り、netkeiba の NAR race_id(YYYY VV MMDD RR) に直して突き合わせる。
"""
import json, re, sys
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BABA = {"36": "30", "10": "35", "11": "36", "18": "42", "19": "43", "20": "44", "21": "45", "22": "46",
        "23": "47", "24": "48", "27": "50", "28": "51", "31": "54", "32": "55"}
NAR = set(BABA.values())


def rid(y, vv, md, rr):
    return f"{y}{vv}{md}{int(rr):02d}"


def keibago(url, name):
    u = urlparse(url)
    if not u.path.endswith("/TodayRaceInfo/" + name):
        return None
    q = parse_qs(u.query)
    try:
        y, m, d = q["k_raceDate"][0].split("/")
        return rid(y, BABA[q["k_babaCode"][0]], m + d, q["k_raceNo"][0])
    except (KeyError, ValueError):
        return None


def keibabook(url, name):
    m = re.search(r"/chihou/%s/(?:\d+/)*(\d{16})$" % name, url)
    if not m:
        return None
    s = m.group(1)  # 年4 場2 回2 日2 R2 MMDD
    return s[:4], s[4:6], s[12:], s[10:12]


def main(root, out):
    den = {r for r in json.loads((root / "data/race_dates.json").read_text(encoding="utf-8")) if r[4:6] in NAR}
    base = len(den)
    meta = root / "functions/scrape/prep_new5/meta.json"
    den |= {r for r in json.loads(meta.read_text(encoding="utf-8")) if r[4:6] in NAR}
    print("denominator", len(den), "race_dates", base)
    got = {}
    for k, v in (("kg_RaceMarkTable", "RaceMarkTable"), ("kg_DebaTable", "DebaTable"), ("kg_RaceList", "RaceList")):
        got[k] = set()
    kb = {}
    for src in ("keibaGoJpRawHtmlData", "keibabookRawHtmlData"):
        with (root / "functions/scrape" / src / "index.jsonl").open(encoding="utf-8", errors="replace") as h:
            for line in h:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                if r.get("status") != 200:
                    continue
                url = r.get("url", "")
                if src.startswith("keibaGo"):
                    for k in got:
                        x = keibago(url, k[3:])
                        if x:
                            got[k].add(x)
                else:
                    for name in ("syutuba", "danwa", "cyokyo", "paddok", "seiseki"):
                        x = keibabook(url, name)
                        if x:
                            kb.setdefault("kb_" + name, set()).add(x)
    # keibabook の場コードは独自なので (年, MMDD, R) の件数で数える(場は区別できないため上限値)
    got.update({k: v for k, v in kb.items()})
    years = Counter(r[:4] for r in den)
    lines = ["source\tyear\tcovered\tnar_races\tunmatched_pages"]
    for k, s in got.items():
        if k.startswith("kb_"):
            c = Counter(x[0] for x in s)
            for y in sorted(c):
                lines.append(f"{k}\t{y}\t{c[y]}\t{years.get(y, 0)}\t-")
            continue
        c = Counter(r[:4] for r in s & den)
        um = Counter(r[:4] for r in s - den)
        for y in sorted(set(years) | set(um)):
            lines.append(f"{k}\t{y}\t{c[y]}\t{years.get(y, 0)}\t{um[y]}")
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
