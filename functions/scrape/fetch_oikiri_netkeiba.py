"""
netkeiba 追い切り(調教)ページ 生HTML取得 (段階1: クリーニングのみ保存)

取得元:
  https://race.netkeiba.com/race/oikiri.html?race_id=<netkeiba race_id>&type=1
  (type=1 = 「中間の調教全て」。type指定なしは評価のみで、調教タイム・ラップ・併せは出ない)
  1レース1リクエスト。ログイン不要(確認: 2019-11-16 福島2R / 2025-12-28 中山11R)。
  同ページに 日付・コース・馬場・騎手・4F/3F/2F/1Fタイム(ラップ括弧つき)・併せ相手・評価・厩舎コメント が入る。

対象レース: functions/scrape/raceRawHtmlData と raceRawHtmlData_new のrace_idのうち
  JRA(venue 01-10)かつ year >= 2019。

保存先:
  - 生HTML: functions/scrape/oikiriRawHtmlData/<race_id>.html (script/style除去のみ。抽出はしない)
  - 取得記録: functions/scrape/oikiriRawHtmlData/_manifest.jsonl
      {race_id, fetched_at(JST), http_status, bytes, result: saved|no_data|error}
    no_data(追い切りの表が無い)のレースは HTML を保存せず manifest にだけ残す

使い方:
  python3 fetch_oikiri_netkeiba.py --list                 # 対象件数と見積もりだけ表示(通信しない)
  python3 fetch_oikiri_netkeiba.py --day 2025060508       # 1開催日分(race_idの先頭10桁)
  python3 fetch_oikiri_netkeiba.py --from 2019 --to 2026  # 年範囲で取得(本取得。要ユーザー承認)
  python3 fetch_oikiri_netkeiba.py --limit 5              # 先頭N件だけ

安全策: 逐次1リクエスト(並列なし)、2.0〜2.5秒の間隔、429/403/503で即停止(以後は実行しない)、
  保存済みのrace_idは再取得しない(再開可能)。
"""

import argparse
import json
import random
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRAPE_DIR = Path(__file__).parent
SOURCE_DIRS = [SCRAPE_DIR / "raceRawHtmlData", SCRAPE_DIR / "raceRawHtmlData_new"]
OUT_DIR = SCRAPE_DIR / "oikiriRawHtmlData"
MANIFEST = OUT_DIR / "_manifest.jsonl"
URL = "https://race.netkeiba.com/race/oikiri.html?race_id={rid}&type=1"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
JST = timezone(timedelta(hours=9))
JRA_VENUES = {f"{i:02d}" for i in range(1, 11)}
STOP_STATUS = {403, 429, 503}


def collect_race_ids(year_from: int, year_to: int) -> list[str]:
    ids = set()
    for d in SOURCE_DIRS:
        if d.exists():
            ids.update(p.stem for p in d.glob("*.html"))
    out = []
    for rid in sorted(ids):
        if not rid.isdigit() or len(rid) != 12:
            continue
        if rid[4:6] not in JRA_VENUES:
            continue
        if not (year_from <= int(rid[:4]) <= year_to):
            continue
        out.append(rid)
    return out


def clean_html(html: str) -> str:
    html = re.sub(r"<script\b.*?</script>", "", html, flags=re.S | re.I)
    html = re.sub(r"<style\b.*?</style>", "", html, flags=re.S | re.I)
    return html


def fetch(rid: str) -> tuple[int, str]:
    req = urllib.request.Request(URL.format(rid=rid), headers={
        "User-Agent": UA, "Accept-Language": "ja,en-US;q=0.8",
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, ""


def append_manifest(rec: dict):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with open(MANIFEST, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--day", help="race_idの先頭10桁 (例 2025060508)")
    ap.add_argument("--from", dest="year_from", type=int, default=2019)
    ap.add_argument("--to", dest="year_to", type=int, default=2026)
    ap.add_argument("--limit", type=int)
    ap.add_argument("--delay", type=float, default=2.0)
    args = ap.parse_args()

    ids = collect_race_ids(args.year_from, args.year_to)
    if args.day:
        ids = [r for r in ids if r.startswith(args.day)]
    todo = [r for r in ids if not (OUT_DIR / f"{r}.html").exists()]
    if args.limit:
        todo = todo[: args.limit]

    per_req = args.delay + 0.25  # 間隔 + 通信時間の目安
    print(f"対象レース: {len(ids)}件 / 未取得: {len(todo)}件 "
          f"(リクエスト{len(todo)}回 / 目安 {len(todo) * per_req / 3600:.1f}時間)")
    if args.list or not todo:
        return

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    counts = {"saved": 0, "no_data": 0, "error": 0}
    for i, rid in enumerate(todo, 1):
        if i > 1:
            time.sleep(args.delay + random.uniform(0, 0.5))
        try:
            status, html = fetch(rid)
        except Exception as e:  # ネットワークエラーは記録して次へ
            append_manifest({"race_id": rid, "fetched_at": datetime.now(JST).isoformat(timespec="seconds"),
                             "http_status": None, "bytes": 0, "result": "error", "note": str(e)[:200]})
            counts["error"] += 1
            print(f"  [{i}/{len(todo)}] {rid} error {e}")
            continue
        now = datetime.now(JST).isoformat(timespec="seconds")
        if status in STOP_STATUS:
            append_manifest({"race_id": rid, "fetched_at": now, "http_status": status,
                             "bytes": 0, "result": "error", "note": "stop: blocked"})
            print(f"HTTP {status} を受信。即停止する(間隔を空けてから再実行)。")
            break
        if status != 200 or "OikiriTable" not in html:
            result = "no_data" if status == 200 else "error"
            append_manifest({"race_id": rid, "fetched_at": now, "http_status": status,
                             "bytes": len(html), "result": result})
            counts[result] += 1
            print(f"  [{i}/{len(todo)}] {rid} {result} (HTTP {status})")
            continue
        out = OUT_DIR / f"{rid}.html"
        out.write_text(clean_html(html), encoding="utf-8")
        append_manifest({"race_id": rid, "fetched_at": now, "http_status": status,
                         "bytes": out.stat().st_size, "result": "saved"})
        counts["saved"] += 1
        print(f"  [{i}/{len(todo)}] {rid} saved")
    print(f"完了: {counts}")


if __name__ == "__main__":
    sys.exit(main())
