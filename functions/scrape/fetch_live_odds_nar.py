#!/usr/bin/env python3
"""
地方競馬(NAR)の発走前 単勝・複勝オッズを、発走の約30/10/5/2分前に保存する（Stage1: 生データ保存）。

使い方:
  # 動作確認(保存しない)。日程取得と、保存対象の一覧表示、1レース分のオッズ取得内容の表示だけ行う
  python3 fetch_live_odds_nar.py --date 20261203 --dry-run

  # 今の時刻で、保存すべき分(発走の何分前かの窓に入っていて、未保存のもの)を取得して保存
  python3 fetch_live_odds_nar.py --date 20261203

  # 主なオプション: --offsets 30,10,5,2 (発走の何分前か) / --window 3 (窓の幅, 分)
  #                 --schedule-ttl 20 (日程キャッシュの有効分) / --sample-race <race_id> (dry-runで中身を見るレース)

動作(常駐しない。1回実行すると、その時点で保存すべき分だけ取得して終わる):
  1. 開催日程: calendar.html(月ページ)から kaisai_id を取得 → race_list_sub.html(開催場ごと)で
     race_id と発走時刻(HH:MM)を取得。結果は liveOddsRawData/<日付>/_schedule.json にキャッシュ。
  2. 各レースについて、「発走時刻 - offset分」が現在時刻を含む窓 [開始, 開始+window) に入り、
     かつその offset の保存ファイルがまだ無いものを取得する。
  3. 取得元: netkeiba NAR のオッズページ `odds/index.html?race_id=...&type=b0`(単勝・複勝が同じ表にHTMLで入っている。type=b1 は単勝のみで表の形が違う)。
  4. 保存先: functions/scrape/liveOddsRawData/<日付>/<race_id>_<HHMM>.json
     (HHMM は取得時刻のJST)。JSON は {"meta": {...}, "html": "<script/style除去後の生HTML>"}。
     パースは別スクリプトで行う(CLAUDE.md の2段階方式)。
  - 既存ファイルは上書きしない(同じ時刻のファイルがあればスキップ)。
  - 定期実行は利用者が行う(cron / launchd 等は設定していない)。窓 3分 なら、1分おき程度に実行すれば取りこぼしにくい。

注意:
  - netkeiba への並列アクセスは2まで。その上限は、同じ取得元を使う別の増分スクレイプ(index_html_scraper_incremental.js 等、
    netkeiba を並列で取得)と共有される。このスクリプトは逐次(並列1)だが、別の取得を同時に走らせる時は合計2を超えないよう調整すること。
  - 1リクエストごとに2秒以上あける。403/429/503 が返ったら即停止する(再試行しない)。
  - 発走時刻は日程取得時の値を使う。オッズページ側の発走時刻と食い違う時は meta.post_time_mismatch = true で記録する。
  - JRA は未対応。netkeiba の JRA オッズページは単勝の値が JavaScript で入るため(api_get_jra_odds.html は未確認)。
  - netkeiba の利用規約(第14条: 私的利用の範囲外の利用禁止)の範囲で、個人・非営利の分析にのみ使うこと。
"""

import argparse
import datetime as dt
import glob
import html as htmllib
import json
import os
import re
import sys
import time

import requests

JST = dt.timezone(dt.timedelta(hours=9))
HOST = "https://nar.netkeiba.com"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Accept-Language": "ja,en;q=0.8",
}
SLEEP_SEC = 2.0
OUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "liveOddsRawData")
DEFAULT_OFFSETS = [30, 10, 5, 2]

_last_request = [0.0]


def get(url):
    """1リクエストごとに SLEEP_SEC 以上あける。403/429/503 は即停止する。"""
    wait = SLEEP_SEC - (time.time() - _last_request[0])
    if wait > 0:
        time.sleep(wait)
    resp = requests.get(url, headers=HEADERS, timeout=60)
    _last_request[0] = time.time()
    if resp.status_code in (403, 429, 503):
        sys.exit(f"停止: {resp.status_code} が返った ({url})。間隔を空けてから再実行すること")
    resp.raise_for_status()
    return resp


def fetch_kaisai_ids(date):
    """calendar.html(月ページ)から、その日の kaisai_id(YYYYVVMMDD, 10桁)を取る。"""
    month = str(int(date[4:6]))
    resp = get(f"{HOST}/top/calendar.html?year={date[:4]}&month={month}")
    text = htmllib.unescape(resp.text)
    return sorted(set(re.findall(rf"kaisai_date={date}&kaisai_id=(\d{{10}})", text)))


def fetch_venue_schedule(date, kaisai_id):
    """race_list_sub.html(静的HTML)から {race_id: 'HH:MM'} を取る。"""
    resp = get(f"{HOST}/top/race_list_sub.html?kaisai_date={date}&kaisai_id={kaisai_id}")
    races = {}
    for block in resp.text.split('<li class="RaceList_DataItem')[1:]:
        rid = re.search(r"race_id=(\d{12})", block)
        tm = re.search(r'<div class="RaceData">\s*<span>(\d{1,2}:\d{2})</span>', block)
        if rid and tm:
            races[rid.group(1)] = tm.group(1)
    return races


def get_schedule(date, ttl_min, write):
    """日程を返す。キャッシュ(_schedule.json)が有効ならそれを使う。write=False なら保存しない。"""
    day_dir = os.path.join(OUT_ROOT, date)
    cache_path = os.path.join(day_dir, "_schedule.json")
    now = dt.datetime.now(JST)
    cache = None
    if os.path.exists(cache_path):
        with open(cache_path, encoding="utf-8") as f:
            cache = json.load(f)
        age = now - dt.datetime.fromisoformat(cache["fetched_at"])
        if age < dt.timedelta(minutes=ttl_min) and cache.get("races"):
            return cache, "キャッシュ"

    kaisai_ids = cache["kaisai_ids"] if cache and cache.get("kaisai_ids") else fetch_kaisai_ids(date)
    races = {}
    for kid in kaisai_ids:
        races.update(fetch_venue_schedule(date, kid))
    sched = {
        "date": date,
        "fetched_at": now.isoformat(timespec="seconds"),
        "kaisai_ids": kaisai_ids,
        "races": races,  # {race_id: "HH:MM"}
    }
    if write:
        os.makedirs(day_dir, exist_ok=True)
        with open(cache_path, "w", encoding="utf-8") as f:
            json.dump(sched, f, ensure_ascii=False, indent=1)
    return sched, "取得"


def post_datetime(date, hhmm):
    h, m = map(int, hhmm.split(":"))
    return dt.datetime.strptime(date, "%Y%m%d").replace(hour=h, minute=m, tzinfo=JST)


def clean_html(text):
    """段階1の保存用: script / style / コメントだけ除く(それ以外は残す)。"""
    text = re.sub(r"<script\b.*?</script>", "", text, flags=re.S | re.I)
    text = re.sub(r"<style\b.*?</style>", "", text, flags=re.S | re.I)
    return re.sub(r"<!--.*?-->", "", text, flags=re.S)


def parse_preview(text):
    """dry-run 表示用の簡易パース(保存はしない)。[(馬番, 馬名, [単勝, 複勝...])]"""
    rows = []
    for tr in re.findall(r"<tr>(.*?)</tr>", text, flags=re.S):
        waku = re.search(r'<td class="Waku">(\d+)</td>', tr)
        if not waku:
            continue
        name = re.search(r'<td class="Horse_Name"><a[^>]*>([^<]*)</a>', tr)
        odds = re.findall(r'<td class="Odds"><span class="Odds ?">([^<]*)</span></td>', tr)
        rows.append((int(waku.group(1)), name.group(1) if name else None, odds))
    return rows


def saved_offsets(day_dir, race_id):
    done = set()
    for path in glob.glob(os.path.join(day_dir, f"{race_id}_*.json")):
        try:
            with open(path, encoding="utf-8") as f:
                done.add(json.load(f)["meta"]["slot_min_before"])
        except (OSError, ValueError, KeyError):
            pass
    return done


def fetch_and_save(date, race_id, post_hhmm, offset, dry_run):
    url = f"{HOST}/odds/index.html?race_id={race_id}&type=b0"
    fetched = dt.datetime.now(JST)
    resp = get(url)
    text = resp.text
    page_post = re.search(r"(\d{1,2}:\d{2})発走", text)
    page_post = page_post.group(1) if page_post else None
    t_post = post_datetime(date, post_hhmm)
    meta = {
        "race_id": race_id,
        "date": date,
        "kind": "nar",
        "source": "netkeiba NAR odds (type=b0: 単勝・複勝)",
        "url": url,
        "final_url": resp.url,
        "http_status": resp.status_code,
        "fetched_at": fetched.isoformat(timespec="seconds"),
        "server_date": resp.headers.get("Date"),
        "post_time": post_hhmm,
        "post_time_page": page_post,
        "post_time_mismatch": page_post is not None and page_post != post_hhmm,
        "slot_min_before": offset,
        "minutes_before_actual": round((t_post - fetched).total_seconds() / 60, 2),
        "horse_rows": len(parse_preview(text)),  # 0 なら、まだ単勝・複勝が出ていない(発売前など)
    }
    if dry_run:
        print(f"  [dry-run] {race_id} {post_hhmm}発走 / 目標 {offset}分前 / 取得時刻 {fetched:%H:%M:%S}")
        print(f"    url: {url} -> {resp.url} (HTTP {resp.status_code}, {len(text)} bytes)")
        print(f"    発走時刻(ページ): {page_post}  実際の分前: {meta['minutes_before_actual']}")
        rows = parse_preview(text)
        print(f"    出走馬の行: {len(rows)}件 (0なら、まだオッズが出ていない)")
        for row in rows[:4]:
            print(f"      {row}")
        return None

    day_dir = os.path.join(OUT_ROOT, date)
    os.makedirs(day_dir, exist_ok=True)
    path = os.path.join(day_dir, f"{race_id}_{fetched:%H%M}.json")
    if os.path.exists(path):
        print(f"  スキップ(既存): {path}")
        return path
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"meta": meta, "html": clean_html(text)}, f, ensure_ascii=False)
    print(f"  保存: {path} (発走{post_hhmm}, {offset}分前目標, 実際{meta['minutes_before_actual']}分前)")
    return path


def main():
    ap = argparse.ArgumentParser(description="NAR 発走前オッズを発走の約30/10/5/2分前に保存する")
    ap.add_argument("--date", help="開催日 YYYYMMDD(既定: 今日のJST)")
    ap.add_argument("--offsets", default=",".join(map(str, DEFAULT_OFFSETS)), help="発走の何分前か(カンマ区切り)")
    ap.add_argument("--window", type=int, default=3, help="取得の窓の幅(分)。既定3")
    ap.add_argument("--schedule-ttl", type=int, default=20, help="日程キャッシュの有効時間(分)。既定20")
    ap.add_argument("--dry-run", action="store_true", help="保存しない。日程と1レース分の取得内容だけ表示")
    ap.add_argument("--sample-race", help="dry-runで取得内容を見るレースID(既定: 保存対象の先頭、無ければ次に発走するレース)")
    args = ap.parse_args()

    now = dt.datetime.now(JST)
    date = args.date or now.strftime("%Y%m%d")
    offsets = sorted({int(x) for x in args.offsets.split(",") if x.strip()}, reverse=True)

    sched, how = get_schedule(date, args.schedule_ttl, write=not args.dry_run)
    print(f"日程({how}): {date} 開催場 {len(sched['kaisai_ids'])}件, レース {len(sched['races'])}件 (取得 {sched['fetched_at']})")
    if not sched["races"]:
        print("レースが見つからない。日付・開催の有無を確認すること")
        return

    day_dir = os.path.join(OUT_ROOT, date)
    plan = []       # (race_id, post_hhmm, [offset...])
    upcoming = []   # 発走前のレース(dry-runの例示用)
    for rid, hhmm in sorted(sched["races"].items()):
        t_post = post_datetime(date, hhmm)
        done = saved_offsets(day_dir, rid)
        status = []
        todo = []
        for off in offsets:
            start = t_post - dt.timedelta(minutes=off)
            if off in done:
                status.append(f"{off}分前:保存済")
            elif now >= start + dt.timedelta(minutes=args.window):
                status.append(f"{off}分前:窓を過ぎた")
            elif start <= now < start + dt.timedelta(minutes=args.window):
                status.append(f"{off}分前:今が窓")
                todo.append(off)
            else:
                status.append(f"{off}分前:{start:%H:%M}〜")
        if t_post > now:
            upcoming.append((rid, hhmm))
        print(f"  {rid} {hhmm}発走 | " + " / ".join(status))
        if todo:
            plan.append((rid, hhmm, todo))

    if args.dry_run:
        sample = args.sample_race
        if not sample:
            if plan:
                sample = plan[0][0]
            elif upcoming:
                sample = min(upcoming, key=lambda x: post_datetime(date, x[1]))[0]  # 次に発走するレース
            else:
                sample = sorted(sched["races"])[0]
        hhmm = sched["races"].get(sample)
        if not hhmm:
            sys.exit(f"--sample-race {sample} は日程に無い")
        print(f"dry-run: 1レース分の取得内容を確認する ({sample})")
        fetch_and_save(date, sample, hhmm, offsets[0], dry_run=True)
        print(f"dry-run: 今回保存されるはずだった分 = {len(plan)}レース")
        return

    if not plan:
        print("今、保存すべき分は無い")
        return
    for rid, hhmm, todo in plan:
        for off in todo:
            fetch_and_save(date, rid, hhmm, off, dry_run=False)


if __name__ == "__main__":
    main()
