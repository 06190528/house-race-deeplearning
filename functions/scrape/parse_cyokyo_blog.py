"""
「ひたすら調教診断するだけのブログ」の追い切り評価(horseBreakingBlogRawHtmlData/*.html)をパース → data/blog_cyokyo_eval.pkl / .csv (段階2)

1行 = 1出走馬(重賞のみ): race_date, grade, race_name, umaban, waku, horse_name, sexage, kinryo, jockey, eval(最終評価), eval_1wk(1週前評価),
  eval_num(A+=9,A=8,B+=7,B=6,B-=5,C+=4,C=3,C-=2,D=1。記号が無い/ハイフンはNaN), published, updated, post_id, url
結合: race_date + horse_name(出馬表の馬名)、またはrace_date+umaban。race_idへの変換は結合時に raceData 側の日付・馬番で行う。
使い方:
  python3 functions/scrape/parse_cyokyo_blog.py
  --since 2015-01-01 で公開日の下限。_meta.jsonl の published(JST)が「レース前に見える時刻」。後から更新された記事は updated を確認すること。
"""
import argparse, json, re, sys
from pathlib import Path
import pandas as pd

HERE = Path(__file__).parent
SRC = HERE / "horseBreakingBlogRawHtmlData"
ROOT = HERE.parent.parent
NUM = {"A+": 9, "A": 8, "B+": 7, "B": 6, "B-": 5, "C+": 4, "C": 3, "C-": 2, "D": 1}
TITLE = re.compile(r"^(?:【[^】]*】)*\s*(?:(G[123]|GIII|GII|GI|Jpn[123]|L|OP|J・G[123]|JG[123])[：:])?\s*(?:【[^】]*】)*(.+?)\s*(1週前)?追い切り評価(?:最終版)?\s*[～~〜－\-]\s*(\d{4})年(\d{1,2})月(\d{1,2})日")


TITLE2 = re.compile(r"^(?:【[^】]*】)*\s*(?:(G[123]|GIII|GII|GI|Jpn[123]|L|OP)[：:])?\s*(.+?)\s+(\d{4})[.\-/](\d{1,2})[.\-/](\d{1,2})\s*(1週前)?追い切り評価")


def match_title(t):
    m = TITLE.match(t)
    if m:
        return m.groups()
    m = TITLE2.match(t)
    if m:
        g, n, y, mo, d, wk = m.groups()
        return (g, n, wk, y, mo, d)
    return None


def clean(s):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", s)).replace("&nbsp;", " ").strip()


def parse_post(html):
    rows = []
    i = html.find("<table")
    while i >= 0:
        j = html.find("</table>", i)
        tab = html[i:j]
        if "馬名" in tab and "馬番" in tab:
            trs = re.findall(r"<tr[^>]*>(.*?)</tr>", tab, re.S)
            head = [clean(c) for c in re.findall(r"<th[^>]*>(.*?)</th>", trs[0], re.S)]
            waku = None
            for tr in trs[1:]:
                cells = re.findall(r"<td([^>]*)>(.*?)</td>", tr, re.S)
                vals = [clean(c[1]) for c in cells]
                if len(vals) == len(head):
                    waku = vals[0]
                elif len(vals) == len(head) - 1:
                    vals = [waku] + vals
                else:
                    continue
                rows.append(dict(zip(head, vals)))
        i = html.find("<table", j)
    return rows


LINE = re.compile(r"(\d)枠(\d+)番\s+(\S+)\s+([牡牝セせ騸]\d+)\s+([\d.]+)\s+([^【\n]+?)\s*【([^】]*)】(.*?)(?=(?:\d枠\d+番\s)|$)", re.S)


def parse_text_post(html):
    """2015〜2021前半の書式: `1枠1番 馬名 牡3 55.0 騎手【B-】コメント【1週前追い評価：B-】` の行。"""
    t = re.sub(r"<br\s*/?>|</div>|</p>", "\n", html)
    t = re.sub(r"<[^>]+>", "", t).replace("&nbsp;", " ").replace("\u3000", " ")
    rows = []
    for m in LINE.finditer(t):
        w, u, nm, sa, kin, jk, ev, rest = m.groups()
        w1 = re.search(r"1週前(?:追い)?評価[:：]\s*([A-D][+\-＋－ー]?)", rest)
        rows.append({"枠番": w, "馬番": u, "馬名": nm, "性齢": sa, "斤量": kin, "騎手": jk, "評価": ev.strip(),
                     "1週前": w1.group(1) if w1 else ("映像なし" if "1週前映像なし" in rest else None)})
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2015-01-01")
    ap.add_argument("--out", default=str(ROOT / "data" / "blog_cyokyo_eval"))
    a = ap.parse_args()
    meta = [json.loads(l) for l in open(SRC / "_meta.jsonl", encoding="utf-8")]
    out, nopost, notab = [], 0, 0
    for m in meta:
        t = match_title(m["title"])
        body0 = (SRC / f"{m['post_id']}.html").read_text(encoding="utf-8") if (t is None and "追い切り評価最終版" in m["title"]) else None
        if t is None and body0 is not None:   # 2019秋の書式: 題名に日付なし → 本文の「YYYY年M月D日に…開催」から取る
            bd = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日に", re.sub(r"<[^>]+>", "", body0))
            nm = re.sub(r"\s*\d{4}\s*追い切り評価最終版.*$", "", re.sub(r"^【[^】]*】", "", m["title"])).strip()
            if bd:
                t = (None, nm, None, bd.group(1), bd.group(2), bd.group(3))
        if not t or m["published"][:10] < a.since or "速報" in m["title"] or "夜更新" in m["title"]:
            nopost += 1
            continue
        grade, name, wk1, y, mo, d = t
        mo, d = mo.zfill(2), d.zfill(2)
        body = (SRC / f"{m['post_id']}.html").read_text(encoding="utf-8")
        rows = parse_post(body) or parse_text_post(body)
        if not rows:
            notab += 1
            continue
        for r in rows:
            ev, ev1 = r.get("評価"), r.get("1週前")
            out.append({"race_date": f"{y}-{mo}-{d}", "grade": grade, "race_name": name.strip(), "post_kind": "1wk" if wk1 else "final",
                        "waku": r.get("枠番"), "umaban": r.get("馬番"), "horse_name": r.get("馬名"),
                        "sexage": r.get("性齢"), "kinryo": r.get("斤量"), "jockey": r.get("騎手"),
                        "eval": ev, "eval_1wk": ev1, "eval_num": NUM.get(ev), "eval_1wk_num": NUM.get(ev1),
                        "published": m["published"], "updated": m["updated"], "post_id": m["post_id"], "url": m["url"]})
    df = pd.DataFrame(out)
    df["eval"] = df["eval"].str.replace("＋", "+").str.replace("[ーｰ－]", "-", regex=True)
    df["eval_1wk"] = df["eval_1wk"].str.replace("＋", "+").str.replace("[ーｰ－]", "-", regex=True)
    df["eval_num"] = df["eval"].map(NUM); df["eval_1wk_num"] = df["eval_1wk"].map(NUM)
    # 同一レースに複数記事(1週前版・最終版)がある場合は最終版(公開が最後)を優先
    df["umaban"] = pd.to_numeric(df.umaban, errors="coerce")
    df = df[df.umaban.notna()]   # 馬番の無い行(速報など)は除く
    df = df.sort_values(["race_date", "race_name", "published"]).drop_duplicates(["race_date", "race_name", "umaban"], keep="last")
    df["year"] = df.race_date.str[:4].astype(int)
    df.to_pickle(a.out + ".pkl"); df.to_csv(a.out + ".csv", index=False, encoding="utf-8")
    print(f"記事{len(meta)}件中 レース記事でない/対象外{nopost}件, 表なし{notab}件 → races={df.groupby(['race_date','race_name']).ngroups} rows={len(df)}")
    print(df.groupby("year").agg(races=("race_name", lambda s: 0), rows=("horse_name", "size")).assign(
        races=df.groupby("year").apply(lambda g: g.groupby(["race_date", "race_name"]).ngroups)).T.to_string())
    print("post_kind:", df.drop_duplicates("post_id").post_kind.value_counts().to_dict())
    print("eval分布:", df["eval"].value_counts().to_dict())
    return 0


if __name__ == "__main__":
    sys.exit(main())
