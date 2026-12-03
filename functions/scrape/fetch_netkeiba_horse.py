"""
netkeiba 馬ページ(無料部分)の生HTML取得スクリプト(段階1: 生HTML保存のみ。パースは別スクリプト)

対象ページ:
  horse  : https://db.netkeiba.com/horse/<horse_id>/          (生年月日・調教師(所属)・馬主・生産者・産地・セリ価格)
  ped    : https://db.netkeiba.com/horse/ped/<horse_id>/      (血統表。5代まで)
  kyusya : https://db.netkeiba.com/horse/kyusya_comment.html?id=<horse_id>  (厩舎コメント。有料の可能性の確認用)

保存先:
  functions/scrape/netkeibaHorseRawHtmlData/<kind>/<horse_id>.html   (script/style を除去したクリーンHTML)
  取得時刻は functions/scrape/netkeibaHorseRawHtmlData/<kind>/_manifest.jsonl に1行ずつ追記(fetched_at, status, bytes)

仕様:
  - 1リクエストごとに --delay 秒(既定2.5秒)あける。単一プロセス(並列なし)
  - 既に保存済みの horse_id はスキップ(再開可能)
  - HTTP非200・ブロック疑い(429/403)が出たら即停止して記録
  - 失敗・空応答は保存しない

使い方:
  python3 fetch_netkeiba_horse.py --kind horse --ids-file ids.txt --limit 50
  python3 fetch_netkeiba_horse.py --kind ped --ids 2023101061 2019105283
ids.txt は1行1 horse_id。
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).parent / "netkeibaHorseRawHtmlData"
URLS = {
    "horse": "https://db.netkeiba.com/horse/{id}/",
    "ped": "https://db.netkeiba.com/horse/ped/{id}/",
    "kyusya": "https://db.netkeiba.com/horse/kyusya_comment.html?id={id}",
}
UA = "Mozilla/5.0 (compatible; personal-research; non-commercial)"
JST = timezone(timedelta(hours=9))


def clean_html(raw: bytes) -> str:
    html = raw.decode("utf-8", errors="replace")
    html = re.sub(r"<script\b.*?</script>", "", html, flags=re.S | re.I)
    html = re.sub(r"<style\b.*?</style>", "", html, flags=re.S | re.I)
    html = re.sub(r"<noscript\b.*?</noscript>", "", html, flags=re.S | re.I)
    return html


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", required=True, choices=list(URLS))
    ap.add_argument("--ids-file")
    ap.add_argument("--ids", nargs="*", default=[])
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--delay", type=float, default=2.5)
    a = ap.parse_args()

    ids = list(a.ids)
    if a.ids_file:
        ids += [l.strip() for l in open(a.ids_file, encoding="utf-8") if l.strip()]
    if a.limit:
        ids = ids[: a.limit]

    out_dir = ROOT / a.kind
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = out_dir / "_manifest.jsonl"
    last = 0.0
    for hid in ids:
        path = out_dir / f"{hid}.html"
        if path.exists():
            continue
        wait = a.delay - (time.monotonic() - last)
        if last and wait > 0:
            time.sleep(wait)
        url = URLS[a.kind].format(id=hid)
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://db.netkeiba.com/"})
        last = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                status, body = r.status, r.read()
        except urllib.error.HTTPError as e:
            status, body = e.code, b""
        except Exception as e:  # 接続エラー
            status, body = -1, b""
        rec = {"id": hid, "kind": a.kind, "status": status, "bytes": len(body),
               "fetched_at": datetime.now(JST).isoformat(timespec="seconds")}
        with open(manifest, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        if status in (403, 429):
            print(f"停止: HTTP {status} ({hid})", file=sys.stderr)
            break
        if status == 200 and body:
            path.write_text(clean_html(body), encoding="utf-8")
    print("done", a.kind, len(ids))


if __name__ == "__main__":
    main()
