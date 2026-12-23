"""JRAの公式の出来事(競馬ブック成績の「制裁その他」)と、Yahoo専門家予想の順調度を抜き出す。
使い方(Windows。約1分): python parse_jra_events.py
出力: work_survey/kb_events.jsonl.gz  1行=1レース [年月日, 競馬場名, R, 被害馬の馬番[], 疾病の馬名[[名, 病名]]]
      work_survey/yahoo_junchou.jsonl.gz  1行=1レース [netkeiba形式のrace_id, [[印, 馬名, 順調度の星]]]
"""
import gzip, html, json, os, re
from multiprocessing import Pool

R = "C:/Users/meisn/mac-storage/house-race-deeplearning"
S = R + "/functions/scrape/"
Z = str.maketrans("０１２３４５６７８９", "0123456789")


def rd(d, f):
    q = S + d + "/pages/" + f
    if not os.path.exists(q):
        q = S + d + "/" + f
    try:
        return open(q, "rb").read().decode("utf-8", "replace")
    except OSError:
        return ""


def latest(d, rx):
    best = {}
    for line in open(S + d + "/index.jsonl", encoding="utf-8"):
        try:
            r = json.loads(line)
        except Exception:
            continue
        if r.get("status") == 200 and r.get("file") and re.search(rx, r["url"]):
            best[r["url"]] = r["file"]
    return list(best.items())


def kb(a):
    url, f = a
    h = rd("keibabookRawHtmlData", f)
    t = re.search(r"<title>\s*レース結果\s*\|\s*(\d+)年(\d+)月(\d+)日(\D+?)(\d+)R", h)
    if not t:
        return None
    y, m, d, venue, rno = t.groups()
    i = h.find("制裁その他</p>")
    body = ""
    if i > 0:
        j = h.find("flex_syutuba", i)
        ps = re.findall(r'<p class="honbun">(.*?)</p>', h[i:j if j > 0 else len(h)], re.S)
        body = "。".join(html.unescape(re.sub(r"<[^>]+>", "", x)).strip() for x in ps)
    victims = [int(x) for v in re.findall(r"被害馬：([^）]*)", body) for x in re.findall(r"(\d+)番", v.translate(Z))]
    sick = []
    for s in re.split(r"。|【[^】]*】", body):
        m2 = re.search(r"^\s*([ァ-ヶー・]+)は、.*疾病（(.+)）を発症", s.strip())
        if m2:
            sick.append([m2.group(1), m2.group(2)])
    return ["%s%02d%02d" % (y, int(m), int(d)), venue.strip(), int(rno), victims, sick]


def yahoo(a):
    url, f = a
    h = rd("yahooKeibaRawHtmlData", f)
    out = []
    for blk in re.split(r'<h3 class="hr-head02__title">', h)[1:]:
        m = re.match(r'\s*<span class="hr-iconPredict[^"]*" aria-label="([^"]+)"></span>(.*?)</h3>', blk, re.S)
        i = blk.find("順調度：")
        if not m or i < 0:
            continue
        n = re.search(r"は([ァ-ヶー・]+)", m.group(2))
        stars = blk[i:blk.find("</div>", i)].count("hr-iconStar--on")
        out.append([m.group(1), n.group(1) if n else "", stars])
    return ["20" + url.rsplit("/", 1)[1], out]


if __name__ == "__main__":
    with Pool(4) as p:
        for name, fn, items in (("kb_events", kb, latest("keibabookRawHtmlData", r"/cyuou/seiseki/\d+$")),
                                ("yahoo_junchou", yahoo, latest("yahooKeibaRawHtmlData", r"/keiba/race/predict/pro/\d+$"))):
            with gzip.open(R + "/work_survey/%s.jsonl.gz" % name, "wt", encoding="utf-8") as o:
                n = 0
                for x in p.imap_unordered(fn, items, chunksize=50):
                    if x:
                        o.write(json.dumps(x, ensure_ascii=False) + "\n"); n += 1
            print(name, len(items), n)
