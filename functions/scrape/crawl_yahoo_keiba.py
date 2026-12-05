"""sports.yahoo.co.jp の競馬系ページ(中央 /keiba/・地方 /keiba_local/・競馬のニュース一覧と記事)を並列で巡回し、生HTMLを保存する。

段階1(生HTML保存)のみ。script/style/コメント等を除いたクリーンHTMLを保存し、抽出は別スクリプトで行う。

使い方:
  python3 functions/scrape/crawl_yahoo_keiba.py                       # 全巡回(再開可)
  python3 functions/scrape/crawl_yahoo_keiba.py --max-pages 100       # 試走
  python3 functions/scrape/crawl_yahoo_keiba.py --workers 6 --interval 0.3   # 並列数 / 全体の発射間隔(秒)
  python3 functions/scrape/crawl_yahoo_keiba.py --seed URL [--seed URL ...]

巡回範囲:
  展開する(中のリンクもたどる): /keiba/ /keiba_local/ 配下、/list/{news,column,official,video}/keiba?genre=keiba(ページ送り含む)
  保存のみ(中のリンクはたどらない): 記事 /contents/ /column/detail/ /news/ /official/ /video/ ほか(他競技へ広がらないように)
保存先: functions/scrape/yahooKeibaRawHtmlData/
  pages/<種別>/<ID>.html     種別はURLパスから決まる(例 keiba__race__denma/2606050111.html、
                             keiba__directory__horse/2019100001.html、article__column__detail/…)。
                             クエリ付きは <ID>__<k>=<v>.html。URL⇔ファイルの対応は index.jsonl
  index.jsonl                1行1ページ {url,file,status,fetched_at,bytes}
  state.json                 キューと取得済みURL。Ctrl-Cで保存、再実行で再開
停止: 同ディレクトリに STOP_SCRAPE ファイルを作ると保存して終了。403/429 が出たら全体を止める(ブロック回避)。5xx(500/502/503/504)は再試行(URLごと最大3回)し、
連続10回失敗したらバックオフ(5,10,20,30,30,30分)で待ち、/keiba/ を1件だけ試して200なら再開、駄目なら終了。
並列は ThreadPool。取得の発射は全体で --interval 秒おき(既定0.6秒=約1.7リクエスト/秒)に絞る。
"""
import argparse
import json
import random
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from adaptive_rate import AdaptiveRate
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qsl, urldefrag, urljoin, urlsplit, urlunsplit

HOST = "sports.yahoo.co.jp"
OUT = Path(__file__).resolve().parent / "yahooKeibaRawHtmlData"
PAGES = OUT / "pages"
INDEX = OUT / "index.jsonl"
STATE = OUT / "state.json"
STOP = OUT / "STOP_SCRAPE"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
SKIP_EXT = re.compile(
    r"\.(jpe?g|png|gif|svg|ico|webp|pdf|zip|css|js|mp4|mov|mp3|xml|json|csv|txt|woff2?|ttf)$", re.I
)
BLOCK_CODES = {403, 429}
COOLDOWNS = [300, 600, 1200, 1800, 1800, 1800]
CONSEC_LIMIT = 10
EXPAND = re.compile(r"^/(keiba|keiba_local)(/|$)")
LIST_KEIBA = re.compile(r"^/list/(news|column|official|video)/keiba$")
ARTICLE = re.compile(r"^/(contents|column/detail|news|official|video|bnr)(/|$)")
ID_LIKE = re.compile(r"^[0-9A-Za-z_-]*\d{4,}[0-9A-Za-z_-]*$")


class Cleaner(HTMLParser):
    """script/style/noscript/iframe/コメントを除いたHTMLを再構成し、aのhrefを集める。"""

    DROP = {"script", "style", "noscript", "iframe"}
    VOID = {"br", "hr", "img", "input", "meta", "link", "source", "area", "base", "col", "embed", "wbr"}

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.out, self.links, self.skip = [], [], 0

    def handle_starttag(self, tag, attrs):
        if tag in self.DROP:
            self.skip += 1
            return
        if self.skip:
            return
        if tag == "a":
            for k, v in attrs:
                if k == "href" and v:
                    self.links.append(v)
        a = "".join(f' {k}="{(v or "").replace(chr(34), "&quot;")}"' for k, v in attrs)
        self.out.append(f"<{tag}{a}>")

    def handle_startendtag(self, tag, attrs):
        if tag in self.DROP or self.skip:
            return
        a = "".join(f' {k}="{(v or "").replace(chr(34), "&quot;")}"' for k, v in attrs)
        self.out.append(f"<{tag}{a}/>")

    def handle_endtag(self, tag):
        if tag in self.DROP:
            self.skip = max(0, self.skip - 1)
            return
        if not self.skip and tag not in self.VOID:
            self.out.append(f"</{tag}>")

    def handle_data(self, d):
        if not self.skip:
            self.out.append(d)

    def handle_entityref(self, n):
        if not self.skip:
            self.out.append(f"&{n};")

    def handle_charref(self, n):
        if not self.skip:
            self.out.append(f"&#{n};")

    def handle_decl(self, decl):
        self.out.append(f"<!{decl}>")


def classify(path, query):
    """'expand' / 'save' / None(対象外)"""
    path = path.rstrip("/") or "/"
    q = dict(parse_qsl(query))
    if EXPAND.match(path + "/"):
        return "expand"
    if LIST_KEIBA.match(path) and q.get("genre") == "keiba":
        return "expand"
    if ARTICLE.match(path):
        return "save"
    return None


def normalize(base, href):
    href = href.strip()
    if not href or href.startswith(("javascript:", "mailto:", "tel:", "#")):
        return None
    u, _ = urldefrag(urljoin(base, href))
    s = urlsplit(u)
    if s.scheme not in ("http", "https") or s.netloc.lower() != HOST:
        return None
    if SKIP_EXT.search(s.path) or not classify(s.path, s.query):
        return None
    return urlunsplit(("https", HOST, s.path or "/", s.query, ""))


def relpath(url):
    """URL -> pages/ 配下の相対パス(種別フォルダ/ID.html)。"""
    s = urlsplit(url)
    segs = [x for x in s.path.split("/") if x]
    if segs and ID_LIKE.match(segs[-1]):
        name, kind = segs[-1], segs[:-1]
    else:
        name, kind = "index", segs
    if kind and kind[0] not in ("keiba", "keiba_local", "list"):
        kind = ["article"] + kind
    d = "__".join(kind) or "top"
    if s.query:
        name += "__" + re.sub(r"[^0-9A-Za-z=&_.-]", "_", s.query).replace("&", "__")
    return f"{d}/{name[:150]}.html"


def decode(raw, ctype):
    m = re.search(r"charset=([\w-]+)", ctype or "", re.I) or re.search(rb"charset=[\"']?([\w-]+)", raw[:4096], re.I)
    enc = (m.group(1).decode() if isinstance(m.group(1), bytes) else m.group(1)) if m else "utf-8"
    try:
        return raw.decode(enc, errors="replace")
    except LookupError:
        return raw.decode("utf-8", errors="replace")


_gate = threading.Lock()
_next = [0.0]


RATE = None  # AdaptiveRate(--min-interval 指定時のみ)


def throttle(interval):
    """全ワーカー合計の発射間隔を interval 秒以上に保つ。"""
    with _gate:
        now = time.monotonic()
        wait_s = max(0.0, _next[0] - now)
        _next[0] = max(now, _next[0]) + interval * random.uniform(0.8, 1.2)
    if wait_s:
        time.sleep(wait_s)


def fetch(url, interval):
    throttle(RATE.get() if RATE else interval)
    t0 = time.monotonic()
    res = _fetch(url)
    if RATE:
        RATE.record(res[0], time.monotonic() - t0)
    return res


def _fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "ja"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.geturl(), decode(r.read(), r.headers.get("Content-Type")), r.headers.get("Content-Type", "")
    except urllib.error.HTTPError as e:
        return e.code, url, "", ""
    except Exception as e:  # noqa: BLE001
        print(f"  ERR {url}: {e}", file=sys.stderr)
        return 0, url, "", ""


def save_state(queue, seen):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps({"queue": list(queue), "seen": sorted(seen)}, ensure_ascii=False))
    tmp.replace(STATE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", action="append", default=[], help="開始URL(複数可)")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--interval", type=float, default=0.6, help="全体の発射間隔(秒)。--min-interval指定時は開始値")
    ap.add_argument("--stage-interval", type=float, default=0, help="段階下限(秒)。まずここまで下げ、1時間問題なければ--min-intervalまで下げる(0=段階なし)")
    ap.add_argument("--min-interval", type=float, default=0, help="自動調整の下限(秒)。指定すると、異常がなければ--intervalからここまで徐々に速くし、前兆で戻す(0=固定)")
    ap.add_argument("--max-pages", type=int, default=0, help="今回の取得上限(0=無制限)")
    args = ap.parse_args()
    global RATE
    if 0 < args.min_interval < args.interval:
        RATE = AdaptiveRate(OUT / "rate.json", start=args.interval, floor=args.min_interval, stage_floor=args.stage_interval)

    PAGES.mkdir(parents=True, exist_ok=True)
    queue, seen = deque(), set()
    if STATE.exists():
        st = json.loads(STATE.read_text())
        queue, seen = deque(st["queue"]), set(st["seen"])
        print(f"再開: 未取得 {len(queue)} / 取得・登録済み {len(seen)}")
    if INDEX.exists():
        inq = set(queue)
        n_re = 0
        for line in INDEX.read_text().splitlines():
            r = json.loads(line)
            if (r.get("status", 0) == 0 or r.get("status", 0) >= 500) and r["url"] not in inq and not (PAGES / relpath(r["url"])).exists():
                inq.add(r["url"])
                queue.append(r["url"])
                n_re += 1
        if n_re:
            print(f"過去の5xx {n_re} 件をキューへ戻した")
    base = f"https://{HOST}/keiba/"
    default_seeds = [
        base, base + "schedule/monthly/", f"https://{HOST}/keiba_local/",
        f"https://{HOST}/list/news/keiba?genre=keiba", f"https://{HOST}/list/column/keiba?genre=keiba",
        f"https://{HOST}/list/official/keiba?genre=keiba", f"https://{HOST}/list/video/keiba?genre=keiba",
    ]
    for s in args.seed or ([] if queue else default_seeds):
        n = normalize(base, s)
        if n and n not in seen:
            seen.add(n)
            queue.append(n)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    # 起動時に /keiba/ を1件だけ試し、200になるまで待つ(サイトが不調の間に取得を始めて、ブロックと誤判定しないため)
    up = False
    for sec in [0] + COOLDOWNS:
        t_end = time.monotonic() + sec
        while time.monotonic() < t_end and not stop["flag"] and not STOP.exists():
            time.sleep(5)
        if stop["flag"] or STOP.exists():
            break
        st, *_ = fetch(f"https://{HOST}/keiba/", args.interval)
        print(f"  起動時の試験取得 /keiba/ -> {st}  ({datetime.now():%H:%M:%S})", flush=True)
        if st == 200:
            up = True
            break
    if not up:
        print("サイトが復旧しないため、今回は取得せずに終了", flush=True)
        return

    def work(url):
        status, final, html, ctype = fetch(url, args.interval)
        rec = {"url": url, "status": status, "fetched_at": datetime.now().isoformat(timespec="seconds")}
        links = []
        if status == 200 and "html" in ctype.lower():
            c = Cleaner()
            c.feed(html)
            clean = "".join(c.out)
            rp = relpath(url)
            p = PAGES / rp
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(clean, encoding="utf-8")
            rec.update(file=rp, bytes=len(clean), final_url=final)
            u = urlsplit(url)
            if classify(u.path, u.query) == "expand":
                links = [(final, h) for h in c.links]
        return url, status, rec, links

    got, blocked, consec, consec5 = 0, False, 0, 0
    fails = {}
    pending = {}
    with INDEX.open("a") as idx, ThreadPoolExecutor(args.workers) as ex:
        while (queue or pending) and not blocked:
            while queue and len(pending) < args.workers * 2 and not stop["flag"] and not STOP.exists() \
                    and not (args.max_pages and got + len(pending) >= args.max_pages):
                url = queue.popleft()
                if (PAGES / relpath(url)).exists():
                    continue
                pending[ex.submit(work, url)] = url
            if not pending:
                break
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for f in done:
                url = pending.pop(f)
                _, status, rec, links = f.result()
                if status in BLOCK_CODES:
                    if RATE:
                        RATE.block()
                    print(f"HTTP {status} {url} -> ブロックの恐れ。URLを戻して停止")
                    queue.appendleft(url)
                    blocked = True
                    continue
                if status == 0 or status >= 500:  # 通信エラー・5xx は末尾へ戻して再試行(URLごと最大3回)
                    consec += 1
                    if status >= 500:
                        consec5 += 1
                    if status != 0:  # 通信エラー(0)は回線の問題で、そのページのせいではない。回数に数えず、諦めない
                        fails[url] = fails.get(url, 0) + 1
                    if status == 0 or fails[url] < 3:
                        queue.append(url)
                    else:
                        print(f"  諦め: {url} ({status})", flush=True)
                        idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    continue
                consec = consec5 = 0
                for base_u, h in links:
                    n = normalize(base_u, h)
                    if n and n not in seen:
                        seen.add(n)
                        queue.append(n)
                got += 1
                idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                idx.flush()
                if got % 50 == 0:
                    save_state(queue, seen)
                    print(f"[{got}] 未取得 {len(queue)} / 発見 {len(seen)}  {url} ({status})", flush=True)
            if consec >= CONSEC_LIMIT and not blocked:
                print(f"5xx/通信エラーが連続 {consec} 回。取得を止めてバックオフ", flush=True)
                if RATE and consec5 >= CONSEC_LIMIT // 2:  # 通信エラーではなく5xxの連続=実質のブロック。速度の上限を学習する
                    RATE.block()
                for f in list(pending):  # 実行中の分は結果を捨てて、URLだけ戻す
                    queue.appendleft(pending.pop(f))
                    f.result()
                save_state(queue, seen)
                ok = False
                for sec in COOLDOWNS:
                    print(f"  {sec}秒待つ({datetime.now():%H:%M:%S})", flush=True)
                    t_end = time.monotonic() + sec
                    while time.monotonic() < t_end and not stop["flag"] and not STOP.exists():
                        time.sleep(5)
                    if stop["flag"] or STOP.exists():
                        break
                    st, *_ = fetch(f"https://{HOST}/keiba/", args.interval)
                    print(f"  試験取得 /keiba/ -> {st}", flush=True)
                    if st == 200:
                        ok = True
                        break
                if not ok:
                    break
                consec = consec5 = 0
                fails.clear()
                continue
            if stop["flag"] or STOP.exists() or (args.max_pages and got >= args.max_pages):
                queue_stop = True
                # 実行中の分を回収してから抜ける
                for f in list(pending):
                    url = pending.pop(f)
                    _, status, rec, links = f.result()
                    if status in BLOCK_CODES or status == 0:
                        queue.appendleft(url)
                        continue
                    for base_u, h in links:
                        n = normalize(base_u, h)
                        if n and n not in seen:
                            seen.add(n)
                            queue.append(n)
                    got += 1
                    idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                break
    # ブロック時に残った分も、未処理としてキューへ戻す
    save_state(queue, seen)
    print(f"終了: 今回 {got} ページ / 未取得 {len(queue)} / 発見 {len(seen)}")


if __name__ == "__main__":
    main()
