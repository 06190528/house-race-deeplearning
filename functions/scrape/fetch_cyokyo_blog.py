"""
「ひたすら調教診断するだけのブログ」(jp-horse-breaking.blogspot.com) の追い切り評価記事を、Blogger の Atom/JSON フィードで全件取得(段階1: 生HTML保存)

内容: 重賞(G1〜G3)の追い切り評価。記事末尾の「全頭評価」表に、枠・馬番・馬名・性齢・斤量・騎手・評価(A+〜C-)・1週前評価が出走全頭ぶん入る。
  2015年〜(2024〜2026は年約125記事)。無料・ログイン不要。記事の公開は、レース前の木〜金曜日。
保存先: functions/scrape/horseBreakingBlogRawHtmlData/
  - <投稿ID>.html   : 記事本文(feed の content。加工なし)
  - _meta.jsonl     : {post_id, title, published, updated, url}  (published/updated はJST。リーク判定に使う)
使い方:
  python3 functions/scrape/fetch_cyokyo_blog.py            # 全件(フィード150件ずつ。約25リクエスト・2秒間隔)
  python3 functions/scrape/fetch_cyokyo_blog.py --since 2024-01-01   # 公開日で絞る
再実行すると、既存の _meta/HTML を更新日(updated)で比較して上書き(上書き前の版は <投稿ID>.<旧updated>.html に残す)。
"""
import argparse, json, re, sys, time, urllib.request
from pathlib import Path

OUT = Path(__file__).parent / "horseBreakingBlogRawHtmlData"
FEED = "https://jp-horse-breaking.blogspot.com/feeds/posts/default?alt=json&max-results=150&start-index={s}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="2000-01-01")
    ap.add_argument("--delay", type=float, default=2.0)
    a = ap.parse_args()
    OUT.mkdir(exist_ok=True)
    meta = {}
    mf = OUT / "_meta.jsonl"
    if mf.exists():
        for l in open(mf, encoding="utf-8"):
            j = json.loads(l); meta[j["post_id"]] = j
    start, n_new, n_upd = 1, 0, 0
    while True:
        req = urllib.request.Request(FEED.format(s=start), headers={"User-Agent": "Mozilla/5.0"})
        d = json.load(urllib.request.urlopen(req, timeout=30))
        es = d["feed"].get("entry", [])
        if not es:
            break
        for e in es:
            pid = e["id"]["$t"].split("post-")[-1]
            pub, upd = e["published"]["$t"], e["updated"]["$t"]
            if pub[:10] < a.since:
                continue
            url = next((l["href"] for l in e["link"] if l["rel"] == "alternate"), "")
            body = e.get("content", {}).get("$t", "")
            f = OUT / f"{pid}.html"
            if pid in meta:
                if meta[pid]["updated"] == upd:
                    continue
                f.rename(OUT / f"{pid}.{meta[pid]['updated'][:19].replace(':','').replace('-','')}.html")
                n_upd += 1
            else:
                n_new += 1
            f.write_text(body, encoding="utf-8")
            meta[pid] = {"post_id": pid, "title": e["title"]["$t"], "published": pub, "updated": upd, "url": url, "bytes": len(body)}
        start += len(es)
        print(f"start-index={start} new={n_new} updated={n_upd}", flush=True)
        if len(es) < 150:
            break
        time.sleep(a.delay)
    with open(mf, "w", encoding="utf-8") as f:
        for j in meta.values():
            f.write(json.dumps(j, ensure_ascii=False) + "\n")
    print(f"完了: 記事{len(meta)}件(新規{n_new}/更新{n_upd})")


if __name__ == "__main__":
    sys.exit(main())
