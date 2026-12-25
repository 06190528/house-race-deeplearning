"""keibaodds.com の全券種の時系列を、地方の各レースの発走前に保存する(Windows で常駐)。

学習に使った時系列(keibaoddsRawJsonData_nar)と同じ形の、そのレース1件分を残す。取得時点で何が見えていたかの記録。
  日程: liveOddsRawData/<日付>/_schedule_nar.json(house-race-liveodds が作る)
  保存: keibaoddsLiveData/<日付>/<race_id>_k{8,5,3}.json.gz  {"meta":{slot, start, end, post, page, last_label}, "race": {...}}
  停止: keibaoddsLiveData/STOP を置く。403/429/503 は30分休む。ログ: logs/keibaodds_live.out
使い方: python capture_keibaodds_nar.py            常駐
        python capture_keibaodds_nar.py --race ID   1件だけ今すぐ(slot=test)
1ページは発走が近い順の2レース。対象が出るまで page=1,2,3 を2秒空けて読む。標準ライブラリだけで動く。
"""
import argparse, gzip, json, os, sys, time, urllib.error, urllib.request
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "keibaoddsLiveData")
JST = timezone(timedelta(hours=9))
SLOTS = {"8": 8, "5": 5, "3": 3}   # 発走の何分前に取るか
HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36", "Referer": "https://keibaodds.com/nar", "Accept": "application/json, text/plain, */*"}


class Stop(Exception):
    pass


def now():
    return datetime.now(JST)


def log(m):
    print(f"{now():%m/%d %H:%M:%S} {m}", flush=True)


def get(date, page):
    url = f"https://keibaodds.com/odds?page={page}&race_kind=nar&race_date={date[:4]}-{date[4:6]}-{date[6:]}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code in (403, 429, 503):
            raise Stop(e.code)
        raise


def capture(date, rid, post, slot):
    start = now()
    for page in (1, 2, 3):
        if page > 1:
            time.sleep(2)
        races = ((get(date, page).get("nar_info") or {}).get("race_info")) or []
        race = next((r for r in races if (r.get("link_info") or {}).get("netkeiba") == rid), None)
        if race:
            break
    else:
        log(f"未保存(3ページに無い) {rid} k{slot}"); return
    labels = ((race.get("odds_info") or {}).get("time_odds_times") or {}).get("tanpuku") or [""]
    meta = {"race_id": rid, "slot": slot, "start": start.isoformat(timespec="seconds"), "end": now().isoformat(timespec="seconds"),
            "post": post and post.strftime("%H:%M"), "page": page, "last_label": labels[0].strip()}
    d = os.path.join(OUT, date); os.makedirs(d, exist_ok=True); f = os.path.join(d, f"{rid}_k{slot}.json.gz")
    with gzip.open(f + ".tmp", "wt", encoding="utf-8") as w:
        json.dump({"meta": meta, "race": race}, w, ensure_ascii=False)
    os.replace(f + ".tmp", f)
    log(f"保存 {rid} k{slot} 発走{meta['post']} 最新{meta['last_label']}")


def step(cool):
    date = now().strftime("%Y%m%d")
    sched = os.path.join(HERE, "liveOddsRawData", date, "_schedule_nar.json")
    if time.time() < cool[0] or not os.path.exists(sched):
        return
    for rid, hhmm in sorted(json.load(open(sched, encoding="utf-8"))["races"].items(), key=lambda x: x[1]):
        post = datetime.strptime(date + hhmm.strip(), "%Y%m%d%H:%M").replace(tzinfo=JST)
        for slot, m in SLOTS.items():
            late = (now() - post).total_seconds() + m * 60
            if 0 <= late < 40 and not os.path.exists(os.path.join(OUT, date, f"{rid}_k{slot}.json.gz")):
                try:
                    capture(date, rid, post, slot)
                except Stop as e:
                    log(f"停止(30分) {e}"); cool[0] = time.time() + 1800; return
                except Exception as e:
                    log(f"失敗 {rid} k{slot} {type(e).__name__}: {e}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--race"); a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    if a.race:
        capture(now().strftime("%Y%m%d"), a.race, None, "test"); return
    logs = os.path.join(HERE, "..", "..", "logs"); os.makedirs(logs, exist_ok=True)
    sys.stdout = sys.stderr = open(os.path.join(logs, "keibaodds_live.out"), "a", encoding="utf-8", buffering=1)
    log("開始"); cool = [0]
    while not os.path.exists(os.path.join(OUT, "STOP")):
        try:
            step(cool)
        except Exception as e:
            log(f"失敗 {type(e).__name__}: {e}")
        time.sleep(3)


if __name__ == "__main__":
    main()
