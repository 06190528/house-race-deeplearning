"""競馬の魅力(www.keibanomiryoku.com)の「追い切り・コメント」記事(重賞・注目レースの全頭調教)を取得する(段階1: 生HTML保存)。

使い方(再開可: 既存ファイルはスキップ。manifestは追記):
  python3 functions/scrape/fetch_keibanomiryoku_workout.py list              # 一覧(カテゴリ work-out の全ページ)を保存し、記事URL一覧を作る
  python3 functions/scrape/fetch_keibanomiryoku_workout.py articles [--limit N] [--since 2024-01-01]
                                                                              # 記事HTMLを保存(既定は一覧の全件)
保存先: functions/scrape/keibanomiryokuRawHtmlData/{cat/page_N.html, articles/<slug>.html, _manifest.jsonl, _articles.json}
manifest: url, http_status, bytes, fetched_at(JST), result。記事の公開日・更新日は _articles.json(一覧の日付)と
          記事HTMLの article:published_time / modified_time に残る(リーク確認用)。
間隔: 既定2.5秒・直列。200以外が3連続で自動停止(ブロックの前兆)。
パース: functions/scrape/parse_keibanomiryoku_workout.py
"""
import argparse, json, os, re, sys, time, urllib.request, urllib.error
from datetime import datetime, timezone, timedelta

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "keibanomiryokuRawHtmlData")
CAT = os.path.join(ROOT, "cat"); ART = os.path.join(ROOT, "articles")
MAN = os.path.join(ROOT, "_manifest.jsonl"); LIST = os.path.join(ROOT, "_articles.json")
BASE = "https://www.keibanomiryoku.com"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36"
JST = timezone(timedelta(hours=9))
SLEEP = 2.5


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception:
        return 0, b""


def log(url, st, n, result):
    with open(MAN, "a") as f:
        f.write(json.dumps({"url": url, "http_status": st, "bytes": n,
                            "fetched_at": datetime.now(JST).isoformat(timespec="seconds"), "result": result}, ensure_ascii=False) + "\n")


def parse_cat(html):
    out = []
    for m in re.finditer(r"<article.*?</article>", html, flags=re.S):
        s = m.group(0)
        u = re.search(r'href="(https://www\.keibanomiryoku\.com/article/[^"]+?\.html)"', s)
        d = re.search(r'class="published">(\d{4})/(\d{1,2})/(\d{1,2})<', s)
        t = re.search(r'class="entry-title entry-title-link" title="([^"]+)"', s)
        if u:
            out.append({"url": u.group(1), "date": "%s/%02d/%02d" % (d.group(1), int(d.group(2)), int(d.group(3))) if d else None, "title": t.group(1) if t else None})
    return out


def cmd_list():
    os.makedirs(CAT, exist_ok=True)
    arts, bad, p = {}, 0, 1
    last = 106
    while p <= last:
        fp = os.path.join(CAT, f"page_{p}.html")
        if os.path.exists(fp):
            html = open(fp, encoding="utf-8", errors="ignore").read()
        else:
            st, b = get(f"{BASE}/article/category/work-out/page/{p}")
            log(f"{BASE}/article/category/work-out/page/{p}", st, len(b), "saved" if st == 200 else "fail")
            if st != 200:
                bad += 1
                if bad >= 3: print("stop: non-200 x3"); break
                time.sleep(SLEEP * 2); continue
            bad = 0
            html = b.decode("utf-8", "ignore"); open(fp, "w").write(html); time.sleep(SLEEP)
        if p == 1:
            nums = [int(x) for x in re.findall(r"/page/(\d+)", html)]
            if nums: last = max(nums)
        for a in parse_cat(html): arts[a["url"]] = a
        p += 1
    json.dump(sorted(arts.values(), key=lambda a: a["date"] or ""), open(LIST, "w"), ensure_ascii=False, indent=0)
    print("pages", p - 1, "articles", len(arts))


def cmd_articles(limit, since):
    os.makedirs(ART, exist_ok=True)
    arts = json.load(open(LIST))
    if since: arts = [a for a in arts if (a["date"] or "").replace("/", "-") >= since]
    arts = sorted(arts, key=lambda a: a["date"] or "", reverse=True)
    done = bad = n = 0
    for a in arts:
        slug = a["url"].rsplit("/", 1)[1]
        fp = os.path.join(ART, slug)
        if os.path.exists(fp): done += 1; continue
        if limit and n >= limit: break
        st, b = get(a["url"])
        log(a["url"], st, len(b), "saved" if st == 200 and b else "fail")
        if st == 200 and b:
            open(fp, "wb").write(b); bad = 0; n += 1
        else:
            bad += 1
            if bad >= 3: print("stop: non-200 x3"); break
        time.sleep(SLEEP)
    print("fetched", n, "skipped(existing)", done, "of", len(arts))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("cmd", choices=["list", "articles"])
    ap.add_argument("--limit", type=int, default=0); ap.add_argument("--since", default="")
    a = ap.parse_args(); os.makedirs(ROOT, exist_ok=True)
    cmd_list() if a.cmd == "list" else cmd_articles(a.limit, a.since)
