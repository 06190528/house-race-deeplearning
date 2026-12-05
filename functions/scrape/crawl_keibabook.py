"""p.keibabook.co.jp の全ページ(同一ホスト)を幅優先でたどり、生HTMLを保存する。

段階1(生HTML保存)のみ。script/style/コメント等を除いたクリーンHTMLを保存し、抽出は別スクリプトで行う。

使い方:
  python3 functions/scrape/crawl_keibabook.py                      # 全巡回(再開可)
  python3 functions/scrape/crawl_keibabook.py --max-pages 200      # 試走
  python3 functions/scrape/crawl_keibabook.py --workers 8 --delay 1.0  # 並列数と各ワーカーの間隔(既定。合計約8req/s)
  python3 functions/scrape/crawl_keibabook.py --seed URL [--seed URL ...]

保存先: functions/scrape/keibabookRawHtmlData/
  pages/<sha1(url)先頭16桁>.html   クリーンHTML
  index.jsonl                      1行1ページ {url,file,status,fetched_at,bytes}
  state.json                       キュー(未取得URL)と取得済みURL。Ctrl-Cで保存、再実行で再開
停止: 同ディレクトリに STOP_SCRAPE ファイルを作ると、次のループで保存して終了。
403/429/503 が出たら自動で停止(ブロック回避)。1プロセス内のスレッド並列。
ログインが必要な有料ページはログイン画面等が返るだけ(認証は扱わない)。
"""
import argparse
import hashlib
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
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urldefrag, urljoin, urlsplit, urlunsplit

HOST = "p.keibabook.co.jp"
OUT = Path(__file__).resolve().parent / "keibabookRawHtmlData"
PAGES = OUT / "pages"
INDEX = OUT / "index.jsonl"
STATE = OUT / "state.json"
STOP = OUT / "STOP_SCRAPE"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
SKIP_EXT = re.compile(
    r"\.(jpe?g|png|gif|svg|ico|webp|pdf|zip|css|js|mp4|mov|mp3|xml|json|csv|txt|woff2?|ttf)$", re.I
)
# 状態を変える/無意味に増殖するパス(ログアウト・決済等)は踏まない
SKIP_PATH = re.compile(r"(logout|signout|/kessai/|/cart|/payment|/regist)", re.I)
BLOCK_CODES = {403, 429, 503}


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


def normalize(base, href):
    href = href.strip()
    if not href or href.startswith(("javascript:", "mailto:", "tel:", "#")):
        return None
    u, _ = urldefrag(urljoin(base, href))
    s = urlsplit(u)
    if s.scheme not in ("http", "https") or s.netloc.lower() != HOST:
        return None
    if SKIP_EXT.search(s.path) or SKIP_PATH.search(s.path):
        return None
    return urlunsplit(("https", HOST, s.path or "/", s.query, ""))


def fname(url):
    return hashlib.sha1(url.encode()).hexdigest()[:16] + ".html"


def decode(raw, ctype):
    m = re.search(r"charset=([\w-]+)", ctype or "", re.I) or re.search(rb"charset=[\"']?([\w-]+)", raw[:4096], re.I)
    enc = (m.group(1).decode() if isinstance(m.group(1), bytes) else m.group(1)) if m else "utf-8"
    try:
        return raw.decode(enc, errors="replace")
    except LookupError:
        return raw.decode("utf-8", errors="replace")


RATE = None  # AdaptiveRate(--min-delay 指定時のみ)
_gate, _next = threading.Lock(), [0.0]


def throttle(interval):
    """全ワーカー合計の発射間隔を interval 秒以上に保つ。"""
    with _gate:
        now = time.monotonic()
        wait_s = max(0.0, _next[0] - now)
        _next[0] = max(now, _next[0]) + interval * random.uniform(0.8, 1.2)
    if wait_s:
        time.sleep(wait_s)


def fetch(url):
    if RATE:
        throttle(RATE.get())
        t0 = time.monotonic()
        res = _fetch(url)
        RATE.record(res[0], time.monotonic() - t0)
        return res
    return _fetch(url)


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
    ap.add_argument("--delay", type=float, default=1.0, help="各ワーカーの間隔(秒)。--min-delay指定時は、全体の発射間隔の開始値")
    ap.add_argument("--min-delay", type=float, default=0, help="自動調整の下限(全体の発射間隔・秒)。指定すると--delayから徐々に速くし、前兆で戻す(0=固定)")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--max-pages", type=int, default=0, help="今回の取得上限(0=無制限)")
    args = ap.parse_args()
    global RATE
    if 0 < args.min_delay < args.delay:
        RATE = AdaptiveRate(OUT / "rate.json", start=args.delay, floor=args.min_delay)

    PAGES.mkdir(parents=True, exist_ok=True)
    queue, seen = deque(), set()
    if STATE.exists():
        st = json.loads(STATE.read_text())
        queue, seen = deque(st["queue"]), set(st["seen"])
        print(f"再開: 未取得 {len(queue)} / 取得・登録済み {len(seen)}")
    for s in args.seed or ([] if queue else [f"https://{HOST}/"]):
        n = normalize(f"https://{HOST}/", s)
        if n and n not in seen:
            seen.add(n)
            queue.append(n)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    import threading
    from concurrent.futures import ThreadPoolExecutor
    lock = threading.Lock()
    st = {"got": 0, "active": 0, "halt": False}
    fails = {}
    idx = INDEX.open("a")

    def worker():
        while True:
            with lock:
                if stop["flag"] or st["halt"] or STOP.exists() or (args.max_pages and st["got"] >= args.max_pages):
                    return
                if not queue:
                    if st["active"] == 0:
                        return
                    url = None
                else:
                    url = queue.popleft()
                    st["active"] += 1
            if url is None:
                time.sleep(0.5)
                continue
            try:
                if (PAGES / fname(url)).exists():
                    continue
                status, final, html, ctype = fetch(url)
                if status in BLOCK_CODES:
                    if RATE:
                        RATE.block()
                    print(f"HTTP {status} {url} -> ブロックの恐れ。全ワーカー停止")
                    with lock:
                        queue.appendleft(url)
                        st["halt"] = True
                    return
                rec = {"url": url, "status": status, "fetched_at": datetime.now().isoformat(timespec="seconds")}
                links = []
                if status == 200 and "html" in ctype.lower():
                    c = Cleaner()
                    c.feed(html)
                    clean = "".join(c.out)
                    (PAGES / fname(url)).write_text(clean, encoding="utf-8")
                    rec.update(file=fname(url), bytes=len(clean), final_url=final)
                    links = [normalize(final, h) for h in c.links]
                with lock:
                    if status == 0:  # 通信エラーは回線の問題。回数に数えず諦めない(回線が戻るまで少し待つ)
                        queue.append(url)
                        time.sleep(20)
                    for n in links:
                        if n and n not in seen:
                            seen.add(n)
                            queue.append(n)
                    st["got"] += 1
                    idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    idx.flush()
                    if st["got"] % 50 == 0:
                        save_state(queue, seen)
                        print(f"[{st['got']}] 未取得 {len(queue)} / 発見 {len(seen)}  {url} ({status})", flush=True)
            finally:
                with lock:
                    st["active"] -= 1
            if not RATE:
                time.sleep(args.delay * random.uniform(0.7, 1.3))

    with ThreadPoolExecutor(args.workers) as ex:
        for _ in range(args.workers):
            ex.submit(worker)
    idx.close()
    got = st["got"]
    save_state(queue, seen)
    print(f"終了: 今回 {got} ページ / 未取得 {len(queue)} / 発見 {len(seen)}")


if __name__ == "__main__":
    main()
