#!/usr/bin/env python3
"""
発走前 単勝・複勝オッズ(NAR/JRA)を、発走の約30/10/5/2分前に保存する（Stage1: 生データ保存）。
fetch_live_odds_nar.py(NARのみ・再試行/二重起動防止なし)の後継。launchd から毎分起動する前提。

使い方:
  # 動作確認(保存しない): 日程取得 + 各レースの保存状況 + 1レース分のオッズ取得内容を表示
  python3 fetch_live_odds.py --date 20261203 --dry-run
  # 本番(1回実行 = その時点で保存すべき分だけ取得して終了。常駐しない)
  python3 fetch_live_odds.py                      # 今日のJST、nar,jra 両方
  python3 fetch_live_odds.py --kind nar           # NARだけ
  # 主なオプション: --offsets 30,10,5,2 / --window 4(窓の幅,分) / --force-now(窓を無視して今すぐ全offsetのうち1つ保存。テスト用)

仕組み:
  日程  NAR: calendar.html → kaisai_id → race_list_sub.html(開催場ごと)。 JRA: race_list_sub.html?kaisai_date=(1ページに全場)。
        liveOddsRawData/<日付>/_schedule_<kind>.json にキャッシュ。レース無しの日も空でキャッシュ(毎分のアクセスを避ける)。
  窓    「発走 - offset分」から window分の間(ただし次に小さいoffsetの開始と発走30秒前まで。窓は重ならない)に入り、
        その保存ファイルが無いものを取る。取得の直前にも窓を再確認し、外れたら飛ばす(誤ラベル防止)。
        発走35分前〜発走のレースがある間は日程を2分ごとに取り直し、発走時刻の変更に追随する。
  取得  NAR: nar.netkeiba.com/odds/index.html?type=b0 (HTML。単勝・複勝が同じ表)
        JRA: race.netkeiba.com/api/api_get_jra_odds.html?type=1&action=init (JSON。data.odds の "1"=単勝, "2"=複勝)
  保存  functions/scrape/liveOddsRawData/<日付>/<race_id>_m<offset:02d>.json
        {"meta": {...取得時刻, 実際の発走何分前, HTTP状態 ...}, "body": "<生HTML(script/style除去)またはJSON文字列>"}
        ファイルがあれば取り直さない(重複しない)。パースは別スクリプトで(CLAUDE.md の2段階方式)。
  再試行 通信エラー/5xx(503除く)は同じ実行内で最大2回(5秒/15秒後)。それでも失敗したら保存せず _fail.jsonl に記録。
        窓(4分)が毎分の起動より長いので、次の起動で自然に再試行される。
        403/429/503 は即停止し、_cooldown.json を置いて30分は何も取得しない。
  二重起動 liveOddsRawData/.lock を flock。取れなければ即終了。
  空ページ NARでオッズ行が0件(発売前/中止)のときは保存せず _fail.jsonl に記録する。

制約:
  - netkeiba 全体の同時アクセスは、全プロセス合計2まで(このスクリプトは逐次=1)。1リクエストごとに2.5秒以上あける。
  - 1回の起動で最大 (開催場数 x 4offset) 件。NAR3場同時でも約12件=30秒で、毎分起動に収まる。
  - netkeiba の私的利用の範囲(個人・非営利の分析)でのみ使う。
"""

import argparse
import datetime as dt
import html as htmllib
import json
import os
import re
import sys
import time

try:
    import requests
except ImportError:  # Windowsなど requests が無い環境: 標準ライブラリで代替(必要な部分だけ)
    import urllib.request, urllib.error

    class _Resp:
        def __init__(self, status, raw, headers, url=""):
            self.status_code = status; self.content = raw; self.url = url; self.headers = headers
            m = re.search(r"charset=([\w-]+)", headers.get("Content-Type", "") or "")
            self.encoding = m.group(1) if m else None
        @property
        def text(self):
            return self.content.decode(self.encoding or "utf-8", errors="replace")
        def json(self):
            return json.loads(self.text)

    class requests:  # noqa: N801
        class RequestException(Exception):
            pass

        @staticmethod
        def get(url, headers=None, timeout=45, params=None):
            if params:
                from urllib.parse import urlencode
                url += ("&" if "?" in url else "?") + urlencode(params)
            req = urllib.request.Request(url, headers=headers or {})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    return _Resp(r.status, r.read(), r.headers, r.geturl())
            except urllib.error.HTTPError as e:
                return _Resp(e.code, e.read(), e.headers, url)
            except Exception as e:  # URLError, timeout など
                raise requests.RequestException(str(e))

JST = dt.timezone(dt.timedelta(hours=9))
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Accept-Language": "ja,en;q=0.8",
}
SLEEP_SEC = 2.5
RETRY_WAITS = [5, 15]
COOLDOWN_MIN = 30
EMPTY_TTL_MIN = 60
OUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "liveOddsRawData")
DEFAULT_OFFSETS = [30, 10, 5, 2]

HOSTS = {"nar": "https://nar.netkeiba.com", "jra": "https://race.netkeiba.com"}
_last_request = [0.0]


class Stop(Exception):
    """403/429/503: 取得を止める。"""


def now_jst():
    return dt.datetime.now(JST)


def get(url):
    """1リクエストごとに SLEEP_SEC 以上あける。403/429/503 は Stop。通信エラー/5xx は再試行。"""
    last_err = None
    for attempt in range(len(RETRY_WAITS) + 1):
        wait = SLEEP_SEC - (time.time() - _last_request[0])
        if wait > 0:
            time.sleep(wait)
        try:
            resp = requests.get(url, headers=HEADERS, timeout=45)
            _last_request[0] = time.time()
        except requests.RequestException as e:
            _last_request[0] = time.time()
            last_err = f"{type(e).__name__}: {e}"
        else:
            if resp.status_code in (403, 429, 503):
                raise Stop(f"{resp.status_code} ({url})")
            if resp.status_code < 400:
                return resp
            if resp.status_code < 500:
                raise RuntimeError(f"HTTP {resp.status_code} ({url})")  # 4xxは再試行しない
            last_err = f"HTTP {resp.status_code}"
        if attempt < len(RETRY_WAITS):
            print(f"  再試行 {attempt + 1}/{len(RETRY_WAITS)}: {last_err} ({RETRY_WAITS[attempt]}秒後)", flush=True)
            time.sleep(RETRY_WAITS[attempt])
    raise RuntimeError(f"取得失敗: {last_err} ({url})")


def log_fail(day_dir, **kw):
    os.makedirs(day_dir, exist_ok=True)
    kw["at"] = now_jst().isoformat(timespec="seconds")
    with open(os.path.join(day_dir, "_fail.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps(kw, ensure_ascii=False) + "\n")


# ---------------- 日程 ----------------
def parse_race_list(text):
    """race_list_sub.html から {race_id: 'HH:MM'}。NAR(<span>HH:MM</span>)とJRA(RaceList_Itemtime)の両形式。"""
    races = {}
    for block in text.split('<li class="RaceList_DataItem')[1:]:
        rid = re.search(r"race_id=(\d{12})", block)
        tm = (re.search(r'<span class="RaceList_Itemtime">\s*(\d{1,2}:\d{2})', block)
              or re.search(r'<div class="RaceData">\s*<span>(\d{1,2}:\d{2})</span>', block))
        if rid and tm:
            races[rid.group(1)] = tm.group(1)
    return races


def fetch_schedule(kind, date):
    host = HOSTS[kind]
    races, kaisai_ids = {}, []
    if kind == "nar":
        month = str(int(date[4:6]))
        text = htmllib.unescape(get(f"{host}/top/calendar.html?year={date[:4]}&month={month}").text)
        kaisai_ids = sorted(set(re.findall(rf"kaisai_date={date}&kaisai_id=(\d{{10}})", text)))
        for kid in kaisai_ids:
            races.update(parse_race_list(get(f"{host}/top/race_list_sub.html?kaisai_date={date}&kaisai_id={kid}").text))
    else:
        races.update(parse_race_list(get(f"{host}/top/race_list_sub.html?kaisai_date={date}").text))
    return {"date": date, "kind": kind, "fetched_at": now_jst().isoformat(timespec="seconds"),
            "kaisai_ids": kaisai_ids, "races": races}


def get_schedule(kind, date, ttl_min, write):
    day_dir = os.path.join(OUT_ROOT, date)
    path = os.path.join(day_dir, f"_schedule_{kind}.json")
    now = now_jst()
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            cache = json.load(f)
        age = now - dt.datetime.fromisoformat(cache["fetched_at"])
        posts = [post_dt(date, h) for h in cache["races"].values()]
        if not posts:
            ttl = EMPTY_TTL_MIN
        elif now > max(posts) + dt.timedelta(minutes=15):
            ttl = 24 * 60  # 全レース終了後は取り直さない
        elif any(now - dt.timedelta(minutes=1) < t < now + dt.timedelta(minutes=35) for t in posts):
            ttl = 2  # 窓に近いレースがある間は発走時刻の変更に追随する
        else:
            ttl = ttl_min
        if age < dt.timedelta(minutes=ttl):
            return cache, "キャッシュ"
    sched = fetch_schedule(kind, date)
    if write:
        os.makedirs(day_dir, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(sched, f, ensure_ascii=False, indent=1)
    return sched, "取得"


def post_dt(date, hhmm):
    h, m = map(int, hhmm.split(":"))
    return dt.datetime.strptime(date, "%Y%m%d").replace(hour=h, minute=m, tzinfo=JST)


# ---------------- オッズ ----------------
def clean_html(text):
    text = re.sub(r"<script\b.*?</script>", "", text, flags=re.S | re.I)
    text = re.sub(r"<style\b.*?</style>", "", text, flags=re.S | re.I)
    return re.sub(r"<!--.*?-->", "", text, flags=re.S)


def odds_url(kind, race_id):
    if kind == "nar":
        return f"{HOSTS['nar']}/odds/index.html?race_id={race_id}&type=b0"
    return (f"{HOSTS['jra']}/api/api_get_jra_odds.html?pid=api_get_jra_odds&input=UTF-8&output=json"
            f"&race_id={race_id}&type=1&action=init&sort=odds&compress=0")


def count_rows(kind, text):
    """単勝オッズが入っている馬の数(0 = まだ出ていない/中止)。"""
    if kind == "nar":
        # 1頭につき単勝・複勝の2セル。他の券種の表(3連単など)はこの形ではない
        return len(re.findall(r'<td class="Odds"><span class="Odds ?">', text)) // 2
    try:
        odds = (json.loads(text).get("data") or {}).get("odds") or {}
        return len(odds.get("1") or {})
    except ValueError:
        return 0


def out_path(date, race_id, offset):
    return os.path.join(OUT_ROOT, date, f"{race_id}_m{offset:02d}.json")


def fetch_and_save(kind, date, race_id, post_hhmm, offset, dry_run):
    url = odds_url(kind, race_id)
    fetched = now_jst()
    resp = get(url)
    text = resp.text
    n = count_rows(kind, text)
    page_post = re.search(r"(\d{1,2}:\d{2})発走", text) if kind == "nar" else None
    meta = {
        "race_id": race_id, "date": date, "kind": kind, "url": url, "final_url": resp.url,
        "http_status": resp.status_code, "fetched_at": fetched.isoformat(timespec="seconds"),
        "server_date": resp.headers.get("Date"), "post_time": post_hhmm,
        "post_time_page": page_post.group(1) if page_post else None,
        "post_time_mismatch": bool(page_post) and page_post.group(1) != post_hhmm,
        "slot_min_before": offset,
        "minutes_before_actual": round((post_dt(date, post_hhmm) - fetched).total_seconds() / 60, 2),
        "horse_rows": n,
    }
    if meta["post_time_mismatch"] and not dry_run:
        # 発走時刻が変わった: 窓の判定が狂っているので保存せず、日程を取り直させる
        log_fail(os.path.join(OUT_ROOT, date), race_id=race_id, offset=offset, reason="post_time_mismatch",
                 scheduled=post_hhmm, page=meta["post_time_page"])
        try:
            os.remove(os.path.join(OUT_ROOT, date, f"_schedule_{kind}.json"))
        except OSError:
            pass
        print(f"  未保存(発走時刻が変更: {post_hhmm}→{meta['post_time_page']}): {race_id}")
        return None
    if dry_run:
        print(f"  [dry-run] {kind} {race_id} {post_hhmm}発走 / 目標{offset}分前 / 取得 {fetched:%H:%M:%S}")
        print(f"    {url}\n    HTTP {resp.status_code}, {len(text)} bytes, 単勝あり {n}頭, 実際{meta['minutes_before_actual']}分前, 発走(ページ) {meta['post_time_page']}")
        if kind == "jra":
            print(f"    {text[:200]}")
        return None
    day_dir = os.path.join(OUT_ROOT, date)
    os.makedirs(day_dir, exist_ok=True)
    if n == 0:
        log_fail(day_dir, race_id=race_id, offset=offset, reason="odds_rows_0", http=resp.status_code)
        print(f"  未保存(オッズ行0件): {race_id} {offset}分前")
        return None
    body = clean_html(text) if kind == "nar" else text
    path = out_path(date, race_id, offset)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"meta": meta, "body": body}, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)  # 書きかけファイルを残さない
    print(f"  保存: {os.path.basename(path)} (発走{post_hhmm}, 実際{meta['minutes_before_actual']}分前, {n}頭)")
    return path


# ---------------- main ----------------
def window_end(t_post, off, offsets, window):
    """offsetの窓の終わり = min(開始+window, 次に小さいoffsetの開始, 発走30秒前)。窓の重なりを防ぐ。"""
    ends = [t_post - dt.timedelta(minutes=off) + dt.timedelta(minutes=window), t_post - dt.timedelta(seconds=30)]
    smaller = [o for o in offsets if o < off]
    if smaller:
        ends.append(t_post - dt.timedelta(minutes=max(smaller)))
    return min(ends)


def plan_for(kind, date, sched, offsets, window, now, force_now, verbose=True):
    plan, upcoming = [], []
    for rid, hhmm in sorted(sched["races"].items(), key=lambda kv: kv[1]):
        t_post = post_dt(date, hhmm)
        todo, status = [], []
        for off in offsets:
            start = t_post - dt.timedelta(minutes=off)
            if os.path.exists(out_path(date, rid, off)):
                status.append(f"{off}:済")
            elif start <= now < window_end(t_post, off, offsets, window) \
                    or (force_now and now < t_post and not todo):
                status.append(f"{off}:今")
                todo.append(off)
            elif now >= window_end(t_post, off, offsets, window):
                status.append(f"{off}:過")
            else:
                status.append(f"{off}:{start:%H:%M}")
        if t_post > now:
            upcoming.append((rid, hhmm))
        plan.extend((t_post, rid, hhmm, off) for off in todo)
        if verbose:
            print(f"  {kind} {rid} {hhmm} | " + " ".join(status))
    return sorted(plan, key=lambda x: (x[0], x[3])), upcoming


def main():
    ap = argparse.ArgumentParser(description="発走前オッズを保存する(1回実行)")
    ap.add_argument("--date", help="YYYYMMDD(既定: 今日のJST)")
    ap.add_argument("--kind", default="nar,jra", help="nar,jra のどちらか/両方")
    ap.add_argument("--offsets", default=",".join(map(str, DEFAULT_OFFSETS)))
    ap.add_argument("--window", type=int, default=4, help="窓の幅(分)")
    ap.add_argument("--schedule-ttl", type=int, default=15, help="日程キャッシュの有効分")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force-now", action="store_true", help="窓を無視し、発走前の各レース1件だけ今すぐ取る(テスト用)")
    ap.add_argument("--sample-race", help="dry-run/force用のレースID")
    ap.add_argument("--max-races", type=int, default=0, help="force-now時に取る最大レース数(0=無制限)")
    args = ap.parse_args()

    now = now_jst()
    date = args.date or now.strftime("%Y%m%d")
    kinds = [k.strip() for k in args.kind.split(",") if k.strip()]
    offsets = sorted({int(x) for x in args.offsets.split(",") if x.strip()}, reverse=True)
    os.makedirs(OUT_ROOT, exist_ok=True)

    lock = open(os.path.join(OUT_ROOT, ".lock"), "a+")
    try:
        if os.name == "nt":
            import msvcrt
            lock.seek(0); msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("別の実行中。終了")
        return

    cd = os.path.join(OUT_ROOT, "_cooldown.json")
    if os.path.exists(cd) and not args.dry_run:
        try:
            until = dt.datetime.fromisoformat(json.load(open(cd))["until"])
        except (OSError, ValueError, KeyError):
            until = now  # 壊れていたら無視
        if now < until:
            print(f"クールダウン中(〜{until:%H:%M})。終了")
            return

    try:
        all_plan = []
        for kind in kinds:
            try:
                sched, how = get_schedule(kind, date, args.schedule_ttl, write=not args.dry_run)
            except Stop:
                raise
            except Exception as e:  # 日程の失敗で、他の種別の取得まで止めない
                log_fail(os.path.join(OUT_ROOT, date), kind=kind, reason=f"schedule: {e}")
                print(f"[{kind}] 日程の取得に失敗: {e}")
                continue
            print(f"[{kind}] 日程({how}) {date}: レース{len(sched['races'])}件 (取得 {sched['fetched_at']})")
            plan, upcoming = plan_for(kind, date, sched, offsets, args.window, now, args.force_now,
                                        verbose=args.dry_run) if sched["races"] else ([], [])
            if args.sample_race and args.sample_race in sched["races"]:
                upcoming = [(args.sample_race, sched["races"][args.sample_race])]
            if args.dry_run:
                if upcoming or plan:
                    rid, hhmm = (min(upcoming, key=lambda x: post_dt(date, x[1])) if upcoming else (plan[0][1], plan[0][2]))
                    fetch_and_save(kind, date, rid, hhmm, offsets[0], dry_run=True)
                print(f"[{kind}] 今回保存する分 = {len(plan)}件")
                continue
            all_plan.extend((kind,) + p for p in plan)

        if args.dry_run:
            return
        if args.force_now and args.max_races:
            seen, trimmed = set(), []
            for item in all_plan:
                if item[2] in seen or len(seen) < args.max_races:
                    seen.add(item[2])
                    trimmed.append(item)
            all_plan = trimmed
        if not all_plan:
            print("今、保存すべき分は無い")
            return
        for kind, t_post, rid, hhmm, off in sorted(all_plan, key=lambda x: (x[1], x[4])):
            t_post_i = post_dt(date, hhmm)
            if not args.force_now and now_jst() >= window_end(t_post_i, off, offsets, args.window):
                print(f"  窓を過ぎたので飛ばす: {rid} {off}分前")  # 再試行などで遅れた場合の誤ラベル防止
                log_fail(os.path.join(OUT_ROOT, date), race_id=rid, offset=off, reason="window_missed")
                continue
            try:
                fetch_and_save(kind, date, rid, hhmm, off, dry_run=False)
            except Stop:
                raise
            except Exception as e:
                log_fail(os.path.join(OUT_ROOT, date), race_id=rid, offset=off, reason=str(e))
                print(f"  失敗(次の起動で再試行): {e}")
    except Stop as e:
        until = now_jst() + dt.timedelta(minutes=COOLDOWN_MIN)
        if not args.dry_run:
            with open(cd, "w") as f:
                json.dump({"until": until.isoformat(timespec="seconds"), "reason": str(e)}, f)
        print(f"停止: {e}。{COOLDOWN_MIN}分間は取得しない")
        sys.exit(1)


if __name__ == "__main__":
    main()
