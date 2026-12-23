"""JRAのレースのHTMLから、芝/ダート・回り・内外・距離を読む。racedata の track_type・distance は「芝右 外1600m」の形(外回り)で欠けているため、その補完に使う。
使い方(HTMLのあるWindowsで): python functions/scrape/parse_race_course.py   (DIRS にある場コード01〜10を読む。--merge で、既にある出力に足す)
出力: data/race_course_jra.json {race_id: [芝|ダ|障, 回り(右/左/直線/""), 外|内|"", 距離m]}。読めなかったIDは標準出力に件数と例を出す。racedata は書き換えない。
"""
import json, os, re, sys
from multiprocessing import Pool
root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
DIRS = ["raceRawHtmlData", "raceRawHtmlData_new5", "raceRawHtmlData_new"]
# 間に「芝ダ障」を許さない(レース名「アンドロメダS」の「ダ」を拾わないため)。例: 芝右 外1600m / 芝右1200m / ダ左1400m / 芝直線1000m / 芝右 内2周3600m / 障芝 ダート3000m
PAT = re.compile(r"(芝|ダ|障)(?:芝|ダート)?\s*(右|左|直線)?\s*(?:芝|ダート)?\s*(外|内)?[^0-9<>&/芝ダ障]{0,12}?(?:\d周)?\s*(\d{4})m")


def one(p):
    b = open(p, "rb").read(); s = None
    for e in ("euc-jp", "utf-8"):
        try: s = b.decode(e); break
        except UnicodeDecodeError: pass
    if s is None: s = b.decode("utf-8" if b"utf-8" in b[:3000].lower() else "euc-jp", "ignore")
    m = PAT.search(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s)))
    return os.path.basename(p)[:12], [m[1], m[2] or "", m[3] or "", int(m[4])] if m else None


if __name__ == "__main__":
    fs = {}
    for d in DIRS:
        q = os.path.join(root, "functions/scrape", d)
        if os.path.isdir(q):
            for f in os.listdir(q):
                if f.endswith(".html") and len(f) == 17 and "01" <= f[4:6] <= "10": fs.setdefault(f[:12], os.path.join(q, f))
    with Pool(4) as pl: r = dict(pl.imap_unordered(one, fs.values(), chunksize=200))
    bad = [k for k, v in r.items() if v is None]; ok = {k: r[k] for k in sorted(r) if r[k]}
    out = os.path.join(root, "data/race_course_jra.json")
    if "--merge" in sys.argv: ok = {**json.load(open(out, encoding="utf-8")), **ok}   # 別のマシンで読んだ分に足す
    json.dump(ok, open(out + ".tmp", "w", encoding="utf-8"), ensure_ascii=False); os.replace(out + ".tmp", out)
    print("HTML", len(fs), "読めた", len(ok), "読めない", len(bad), bad[:5])
