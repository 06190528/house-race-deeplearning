"""能力試験(能力検査)の結果ページを保存する(南関東・園田姫路)。段階1: 生HTMLの保存だけ。パースはしない。

使い方(Windows。1日1回タスク house-race-noken が実行。何度実行してもよい):
  python fetch_noken.py
出力: nokenRawHtmlData/<nankan|sonoda>/<ページID>.html (script/style/コメントを除いた生HTML。文字コードは元のまま)
      後から表の中身が変わったら <ページID>__<取得日時>.html を追加する(上書きしない)
      nokenRawHtmlData/index.jsonl (url, status, bytes, fetched_at, file) と fetch.log
動き: 一覧に出ている全ページを対象にする。保存済みは、初回取得から7日間だけ取り直して比べる。
      直列・5秒間隔。403/429/503 が出たら即終了(終了コード2)。
利用条件(2026-12-23に確認): 南関東は非営利・自分用の複製は可。園田は「無断複製禁止」の記載あり。
  どちらも手元の研究用だけ。公開・再配布・コミットしない。
"""
import datetime as dt
import hashlib
import json
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent / "nokenRawHtmlData"
INTERVAL = 5.0
RECHECK_DAYS = 7
UA = {"User-Agent": "Mozilla/5.0"}


def log(msg):
    line = f"{dt.datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line)
    with (ROOT / "fetch.log").open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def get(url):
    """(status, bytes)。ブロックの兆候なら終了する。"""
    time.sleep(INTERVAL)
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60)
        return r.status, r.read()
    except urllib.error.HTTPError as e:
        if e.code in (403, 429, 503):
            log(f"STOP HTTP {e.code} {url}")
            sys.exit(2)
        log(f"HTTP {e.code} {url}")
        return e.code, b""
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        log(f"通信失敗 {url} {e}")
        return 0, b""


def clean(body):
    body = re.sub(rb"(?is)<(script|style|noscript|iframe)\b.*?</\1\s*>", b"", body)
    return re.sub(rb"(?s)<!--.*?-->", b"", body)


def table_hash(body):
    tables = re.findall(rb"(?is)<table\b.*?</table>", body)
    return hashlib.md5(b"".join(tables) if tables else body).hexdigest()


def targets():
    """(source, ページID, url) の一覧。"""
    seen = {}
    for page in range(1, 30):
        status, body = get(f"https://www.sonoda-himeji.jp/data/ability/?p={page}")
        ids = re.findall(rb"/data/ability/detail/(\d+)", body)
        new = [i for i in ids if ("sonoda", i.decode()) not in seen]
        if status != 200 or not new:
            break
        for i in new:
            seen["sonoda", i.decode()] = f"https://www.sonoda-himeji.jp/data/ability/detail/{i.decode()}"
    _, body = get("https://www.nankankeiba.com/shiken_menu/shiken.do")
    for i in re.findall(rb"/shiken_list/(\d+)\.do", body):
        seen["nankan", i.decode()] = f"https://www.nankankeiba.com/shiken_list/{i.decode()}.do"
    return [(s, i, u) for (s, i), u in seen.items()]


def main():
    ROOT.mkdir(exist_ok=True)
    items = targets()
    counts = {s: sum(1 for x in items if x[0] == s) for s in ("sonoda", "nankan")}
    log(f"一覧 {counts}")
    saved = updated = failed = 0
    now = dt.datetime.now()
    for source, page_id, url in items:
        d = ROOT / source
        d.mkdir(exist_ok=True)
        first = d / f"{page_id}.html"
        if first.exists():
            age = now - dt.datetime.fromtimestamp(first.stat().st_mtime)
            if age.days >= RECHECK_DAYS:
                continue
        status, body = get(url)
        if status != 200 or b"<table" not in body.lower():
            log(f"保存しない status={status} table無し? {url}")
            failed += 1
            continue
        body = clean(body)
        if not first.exists():
            out = first
            saved += 1
        else:
            latest = max(d.glob(f"{page_id}*.html"), key=lambda p: p.stat().st_mtime)
            if table_hash(latest.read_bytes()) == table_hash(body):
                continue
            out = d / f"{page_id}__{now:%Y%m%d%H%M}.html"
            updated += 1
        out.write_bytes(body)
        with (ROOT / "index.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps({"url": url, "status": status, "bytes": len(body),
                                "fetched_at": dt.datetime.now().isoformat(timespec="seconds"),
                                "file": f"{source}/{out.name}"}, ensure_ascii=False) + "\n")
    log(f"新規 {saved} 更新 {updated} 失敗 {failed}")
    if not counts["sonoda"] or not counts["nankan"]:
        log("一覧が空のサイトがある。ページの形が変わった可能性")
        sys.exit(1)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
