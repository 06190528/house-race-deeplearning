"""任意サイト(同一ホスト)を幅優先で巡回し、生HTMLをそのまま保存する汎用クローラ(段階1のみ)。

crawl_keiba_go_jp.py を、ホスト・保存先を引数にした版。クリーナ・AdaptiveRate・再開・バックオフは同じ。
使い方(標準ライブラリのみ。functions/scrape で):
  python crawl_site.py --host www.oddspark.com --name oddspark --path-prefix /keiba/ --exclude-prefix /keiba/auth/ \
      --exclude-substr SSO_ --exclude-substr ArchiveMovie --exclude-substr LiveMovie
  python crawl_site.py --host www.keibanomiryoku.com --name keibanomiryoku
  オプション: --seed URL(複数可、省略時はトップ) --workers N --interval 秒 --min-interval 秒 --max-pages N
保存先: functions/scrape/<name>RawHtmlData/ (pages/, index.jsonl, state.json, rate.json)
停止: 同ディレクトリに STOP_SCRAPE を作る。403/429 で全体を止める。常駐は crawl_loop.py 経由(Windows)。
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
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
from pathlib import Path
from urllib.parse import quote, unquote, urldefrag, urljoin, urlsplit, urlunsplit

from adaptive_rate import AdaptiveRate
from crawl_yahoo_keiba import Cleaner, decode

HOST = ""
OUT = PAGES = INDEX = STATE = STOP = None  # main()で設定
EXCLUDES = []  # --exclude-prefix
EXCL_SUB = []  # --exclude-substr (URL全体に含まれたら対象外)
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
SKIP_EXT = re.compile(
    r"\.(jpe?g|png|gif|svg|ico|webp|pdf|zip|css|js|mp4|mov|mp3|xml|json|csv|txt|xlsx?|docx?|pptx?|lzh|woff2?|ttf)$", re.I
)
BLOCK_CODES = {403, 429}
COOLDOWNS = [300, 600, 1200, 1800, 1800, 1800]
CONSEC_LIMIT = 10
PREFIXES = []  # --path-prefix


def normalize(base, href):
    href = href.strip()
    if not href or href.startswith(("javascript:", "mailto:", "tel:", "#")):
        return None
    u, _ = urldefrag(urljoin(base, href))
    s = urlsplit(u)
    if s.scheme not in ("http", "https") or s.netloc.lower().removeprefix("www.") != HOST.removeprefix("www."):
        return None
    if SKIP_EXT.search(s.path):
        return None
    path = s.path or "/"
    if PREFIXES and not any(path.startswith(p) for p in PREFIXES):
        return None
    if any(path.startswith(p) for p in EXCLUDES):
        return None
    if any(x in (path + "?" + s.query) for x in EXCL_SUB):
        return None
    return urlunsplit(("https", HOST, path, s.query, ""))


def relpath(url):
    """URL -> pages/ 配下の相対パス。Windowsで使えない文字・長すぎるパスを避ける。"""
    s = urlsplit(url)
    segs = [re.sub(r'[<>:"|?*\\\x00-\x1f]', "_", unquote(x)) for x in s.path.split("/") if x]
    if not segs or s.path.endswith("/"):
        segs.append("index")
    name = segs.pop()
    name = re.sub(r"\.html?$", "", name, flags=re.I) or "index"
    if s.query:
        name += "__" + re.sub(r"[^0-9A-Za-z=&_.-]", "_", s.query).replace("&", "__")
    if len(name) > 120:
        name = name[:100] + "_" + hashlib.md5(s.query.encode()).hexdigest()[:10]
    return "/".join(segs + [name + ".html"])


_gate = threading.Lock()
_next = [0.0]
RATE = None


def throttle(interval):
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
    # 日本語などの非ASCIIを含むURLは、そのままだとurllibがascii変換で落ちる。既存の%XXは二重に変換しない
    req = urllib.request.Request(quote(url, safe="%/:?=&;,+@!$'()*~[]"), headers={"User-Agent": UA, "Accept-Language": "ja"})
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
    tmp.write_text(json.dumps({"queue": list(queue), "seen": sorted(seen)}, ensure_ascii=False), encoding="utf-8")
    tmp.replace(STATE)


def wait_or_stop(sec, stop):
    t_end = time.monotonic() + sec
    while time.monotonic() < t_end and not stop["flag"] and not STOP.exists():
        time.sleep(5)
    return stop["flag"] or STOP.exists()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", required=True)
    ap.add_argument("--name", required=True, help="保存先 <name>RawHtmlData")
    ap.add_argument("--exclude-prefix", action="append", default=[], help="このパス配下は対象外(複数可)")
    ap.add_argument("--exclude-substr", action="append", default=[], help="パス+クエリに含まれたら対象外(複数可)")
    ap.add_argument("--seed", action="append", default=[], help="開始URL(複数可)")
    ap.add_argument("--path-prefix", action="append", default=[], help="このパス配下だけ対象(複数可)")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--interval", type=float, default=1.0, help="全体の発射間隔(秒)。--min-interval指定時は開始値")
    ap.add_argument("--stage-interval", type=float, default=0, help="段階下限(秒)。0=段階なし")
    ap.add_argument("--min-interval", type=float, default=0, help="自動調整の下限(秒)。0=固定")
    ap.add_argument("--max-pages", type=int, default=0, help="今回の取得上限(0=無制限)")
    args = ap.parse_args()
    global RATE, HOST, OUT, PAGES, INDEX, STATE, STOP
    HOST = args.host.lower()
    OUT = Path(__file__).resolve().parent / f"{args.name}RawHtmlData"
    PAGES, INDEX, STATE, STOP = OUT / "pages", OUT / "index.jsonl", OUT / "state.json", OUT / "STOP_SCRAPE"
    OUT.mkdir(parents=True, exist_ok=True)
    PREFIXES.extend(args.path_prefix)
    EXCLUDES.extend(args.exclude_prefix)
    EXCL_SUB.extend(args.exclude_substr)
    if 0 < args.min_interval < args.interval:
        RATE = AdaptiveRate(OUT / "rate.json", start=args.interval, floor=args.min_interval, stage_floor=args.stage_interval)

    PAGES.mkdir(parents=True, exist_ok=True)
    queue, seen = deque(), set()
    if STATE.exists():
        st = json.loads(STATE.read_text(encoding="utf-8"))
        queue, seen = deque(st["queue"]), set(st["seen"])
        print(f"再開: 未取得 {len(queue)} / 取得・登録済み {len(seen)}")
    if INDEX.exists():
        inq = set(queue)
        n_re = 0
        for line in INDEX.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            if (r.get("status", 0) == 0 or r.get("status", 0) >= 500) and r["url"] not in inq and not (PAGES / relpath(r["url"])).exists():
                inq.add(r["url"])
                queue.append(r["url"])
                n_re += 1
        if n_re:
            print(f"過去の5xx {n_re} 件をキューへ戻した")
    base = f"https://{HOST}/"
    default_seeds = [base + (PREFIXES[0].lstrip("/") if PREFIXES else "")]
    for s in args.seed or ([] if queue else default_seeds):
        n = normalize(base, s)
        if n and n not in seen:
            seen.add(n)
            queue.append(n)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    # 起動時にトップを1件だけ試し、200になるまで待つ(不調時に取得を始めて、ブロックと誤判定しないため)
    up = False
    for sec in [0] + COOLDOWNS:
        if wait_or_stop(sec, stop):
            break
        st, *_ = fetch(base, args.interval)
        print(f"  起動時の試験取得 / -> {st}  ({datetime.now():%H:%M:%S})", flush=True)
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
            links = [(final, h) for h in c.links]
        return url, status, rec, links

    def add_links(links):
        for base_u, h in links:
            n = normalize(base_u, h)
            if n and n not in seen:
                seen.add(n)
                queue.append(n)

    got, blocked, consec, consec5 = 0, False, 0, 0
    fails = {}
    pending = {}
    with INDEX.open("a", encoding="utf-8") as idx, ThreadPoolExecutor(args.workers) as ex:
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
                if status == 0 or status >= 500:  # 末尾へ戻して再試行(URLごと最大3回。通信エラー0は数えない)
                    consec += 1
                    if status >= 500:
                        consec5 += 1
                        fails[url] = fails.get(url, 0) + 1
                    if status == 0 or fails[url] < 3:
                        queue.append(url)
                    else:
                        print(f"  諦め: {url} ({status})", flush=True)
                        idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    continue
                consec = consec5 = 0
                add_links(links)
                got += 1
                idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                idx.flush()
                if got % 50 == 0:
                    save_state(queue, seen)
                    print(f"[{got}] 未取得 {len(queue)} / 発見 {len(seen)}  {url} ({status})", flush=True)
            if consec >= CONSEC_LIMIT and not blocked:
                print(f"5xx/通信エラーが連続 {consec} 回。取得を止めてバックオフ", flush=True)
                if RATE and consec5 >= CONSEC_LIMIT // 2:
                    RATE.block()
                for f in list(pending):
                    queue.appendleft(pending.pop(f))
                    f.result()
                save_state(queue, seen)
                ok = False
                for sec in COOLDOWNS:
                    print(f"  {sec}秒待つ({datetime.now():%H:%M:%S})", flush=True)
                    if wait_or_stop(sec, stop):
                        break
                    st, *_ = fetch(base, args.interval)
                    print(f"  試験取得 / -> {st}", flush=True)
                    if st == 200:
                        ok = True
                        break
                if not ok:
                    break
                consec = consec5 = 0
                fails.clear()
                continue
            if stop["flag"] or STOP.exists() or (args.max_pages and got >= args.max_pages):
                for f in list(pending):  # 実行中の分を回収してから抜ける
                    url = pending.pop(f)
                    _, status, rec, links = f.result()
                    if status in BLOCK_CODES or status == 0 or status >= 500:
                        queue.appendleft(url)
                        continue
                    add_links(links)
                    got += 1
                    idx.write(json.dumps(rec, ensure_ascii=False) + "\n")
                break
    save_state(queue, seen)
    print(f"終了: 今回 {got} ページ / 未取得 {len(queue)} / 発見 {len(seen)}")


if __name__ == "__main__":
    main()
