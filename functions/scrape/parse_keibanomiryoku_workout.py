"""競馬の魅力の追い切り記事(keibanomiryokuRawHtmlData/articles/*.html)をパースし、race_id・馬名に結合して data/keibanomiryoku_workout.json に出力する(段階2)。

使い方:
  python3 functions/scrape/parse_keibanomiryoku_workout.py            # 全記事をパース→結合→保存、被覆・不一致率を表示
  python3 functions/scrape/parse_keibanomiryoku_workout.py --sample 3 # 先頭3記事のパース結果を表示(保存しない)

出力 data/keibanomiryoku_workout.json: {"rows": [...], "articles": {slug: {...}}}
  rows[i] = {race_id, horse_name, article, pub_date(一覧の公開日), fetched_at,
             w1: {course, going, rider, dist_label, laps[], pace, finish_style, partner} | None,   # 1週前
             w2: {...} | None,  w0: 前走の最終追い切り(2024前半の書式のみ)                                                                    # 最終追い切り
             trainer_comment}
結合: 記事の馬名集合と、公開日〜+14日のJRAレース(race_id 01〜10場)の出走馬名集合のJaccardが最大(>=0.6)のrace_idに結合。
リーク注意: 記事は公開後に更新されうる(修正日メタは無い)。fetched_atと公開日を残す。使うのはレース日より前に公開された記事のみ。
"""
import argparse, glob, html, json, os, re, sys
from collections import defaultdict
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "keibanomiryokuRawHtmlData")
OUT = os.path.join(HERE, "..", "..", "data", "keibanomiryoku_workout.json")
LBLP = re.compile(r"^前走・最終追い切り")
LBL1 = re.compile(r"^[１1]週前追い切り$"); LBL2 = re.compile(r"^最終追い切り$")
LAPS = re.compile(r"^(\d+F|\d{3,4}m)\s+([\d.\-]+)(?:（(.+?)）)?$")
COURSE = re.compile(r"^(栗東|美浦)[・･](.+?)[・･](.+?)(?:（(.+?)）)?$")


def _f(x):
    """誤記(25.2.12.5など)はNaN扱い(捨てずに位置を保つ)"""
    try:
        return float(x)
    except ValueError:
        return None


def lines_of(path):
    t = open(path, encoding="utf-8", errors="ignore").read()
    t = re.sub(r"<script.*?</script>|<style.*?</style>", "", t, flags=re.S)
    t = re.sub(r"</(p|div|h\d|li|tr|td|th|br)>|<br\s*/?>", "\n", t)
    t = html.unescape(re.sub(r"<[^>]+>", "\n", t))
    return [l.strip() for l in t.split("\n") if l.strip()]


def is_name(l):
    return not (l.startswith("「") or l.endswith("調教師") or l.endswith("師") or l.endswith("騎手") or LBLP.match(l) or COURSE.match(l) or LAPS.match(l)
                or "（" in l or LBL1.match(l) or LBL2.match(l) or len(l) > 20 or l.startswith("※"))


def parse_session(block):
    s = {"course": None, "going": None, "rider": None, "dist_label": None, "laps": None, "pace": None, "finish_style": None, "partner": None, "raw": block}
    for l in block:
        m = COURSE.match(l)
        if m:
            s["course"], s["going"], s["rider"] = m.group(2), m.group(3), m.group(4); continue
        m = LAPS.match(l)
        if m:
            s["dist_label"] = m.group(1); s["laps"] = [_f(x) for x in m.group(2).split("-") if x not in ("", ".")]; s["finish_style"] = m.group(3); continue
        if ("追走" in l or "先行" in l or "併" in l or "先着" in l or "遅れ" in l or "同入" in l) and s["partner"] is None and not l.startswith("「"):
            s["partner"] = l
    return s


def parse_article(path):
    """馬ブロック: 名前行 + ラベル(前走・最終/1週前/最終)ごとの [コース行, ラップ行, (併せ行)] + 談話。ラベルは書式が年で違う。"""
    L = lines_of(path)
    def lab(l):
        if LBLP.match(l): return "w0"
        if LBL1.match(l): return "w1"
        if LBL2.match(l): return "w2"
        return None
    first = next((i for i in range(1, len(L)) if lab(L[i]) and is_name(L[i - 1])), None)
    if first is None: return []
    horses, cur = [], None
    i = first - 1
    while i < len(L):
        l = L[i]; k = lab(l)
        if i + 1 < len(L) and lab(L[i + 1]) and is_name(l):
            cur = {"name": l, "w0": [], "w1": [], "w2": [], "cmt": [], "mode": None}; horses.append(cur); i += 1; continue
        if cur is not None:
            if k: cur["mode"] = k
            elif l.startswith("「"): cur["cmt"].append(l); cur["mode"] = None
            elif l.endswith(("調教師", "騎手", "師")): cur["mode"] = None
            elif cur["mode"]: cur[cur["mode"]].append(l)
        i += 1
    out = []
    for h in horses:
        if not (h["w1"] or h["w2"] or h["w0"]): continue
        out.append({"horse_name": h["name"], "w0": parse_session(h["w0"]) if h["w0"] else None, "w1": parse_session(h["w1"]) if h["w1"] else None,
                    "w2": parse_session(h["w2"]) if h["w2"] else None, "trainer_comment": " ".join(h["cmt"]) or None})
    return out


def load_races():
    rd = json.load(open(os.path.join(HERE, "..", "..", "data", "race_dates.json")))
    by_date = defaultdict(list)
    for rid, d in rd.items():
        if rid[4:6] in {f"{i:02d}" for i in range(1, 11)}: by_date[d].append(rid)
    names = {}
    for d, rids in by_date.items():
        for rid in rids:
            try: j = json.load(open(os.path.join(HERE, "raceData", rid + ".json")))
            except Exception: continue
            names[rid] = {h["horse_name"] for h in j.get("horses", []) if h.get("horse_name")}
    return by_date, names


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--sample", type=int, default=0); a = ap.parse_args()
    arts = {x["url"].rsplit("/", 1)[1]: x for x in json.load(open(os.path.join(RAW, "_articles.json")))}
    fetched = {}
    for l in open(os.path.join(RAW, "_manifest.jsonl")):
        d = json.loads(l)
        if "/article/" in d["url"] and d["result"] == "saved" and "/category/" not in d["url"]: fetched[d["url"].rsplit("/", 1)[1]] = d["fetched_at"]
    files = sorted(glob.glob(os.path.join(RAW, "articles", "*.html")))
    if a.sample:
        for f in files[:a.sample]:
            r = parse_article(f); print(os.path.basename(f), len(r)); print(json.dumps(r[:2], ensure_ascii=False, indent=1)[:1800])
        return
    by_date, names = load_races()
    rows, art_info, unmatched = [], {}, []
    for f in files:
        slug = os.path.basename(f); meta = arts.get(slug, {}); pub = (meta.get("date") or "").replace("/", "")
        hs = parse_article(f)
        info = {"title": meta.get("title"), "pub_date": pub, "n_horses": len(hs), "race_id": None, "jaccard": None}
        art_info[slug] = info
        if not hs or not pub: unmatched.append(slug); continue
        names_a = {h["horse_name"] for h in hs}
        d0 = datetime.strptime(pub, "%Y%m%d"); best = (0, None)
        for k in range(0, 15):
            for rid in by_date.get((d0 + timedelta(days=k)).strftime("%Y%m%d"), []):
                n = names.get(rid)
                if not n: continue
                j = len(names_a & n) / len(names_a | n)
                if j > best[0]: best = (j, rid)
        info["jaccard"] = round(best[0], 3)
        if best[0] < 0.6: unmatched.append(slug); continue
        info["race_id"] = best[1]
        for h in hs: rows.append({"race_id": best[1], "article": slug, "pub_date": pub, "fetched_at": fetched.get(slug), **h})
    json.dump({"rows": rows, "articles": art_info}, open(OUT, "w"), ensure_ascii=False)
    print("articles", len(files), "matched", len(files) - len(unmatched), "unmatched", len(unmatched), "rows", len(rows))
    for s in unmatched[:15]: print(" unmatched:", s, art_info[s])


if __name__ == "__main__":
    main()
