#!/usr/bin/env python3
"""地方競馬の発走前の値を保存する(段階1: 生データのまま)。nar_v7 の先読み確認用。登録 memos/prereg_prerace_check.md

保存するもの(上書きしない。どれにも取得時刻を付ける):
  preraceRawData/<日付>/<race_id>_shutuba.json  出馬表(発走の4〜16分前に1回。馬体重・馬場・天候・騎手・斤量・取消)
  preraceRawData/<日付>/<race_id>_result.json   結果ページ(発走の40分後以降に1回。発走前の値との照合の相手)
  preraceRawData/<日付>/rain_<場>.json          Open-Meteo の予報系の時間別降水(10時以降に1回。学習の z_rain72 は再解析値で出どころが違う)
日程は fetch_live_odds.py が作る liveOddsRawData/<日付>/_schedule_nar.json を読むだけ(日程の取得はしない)。
netkeiba が 403/429/503 を返したら、fetch_live_odds.py と同じ _cooldown.json を置いて両方30分止まる。

使い方(functions/scrape で):
  python capture_prerace_nar.py                 # 常駐(Windowsのタスク house-race-prerace)
  python capture_prerace_nar.py --once          # 1回だけ見て終了
  python capture_prerace_nar.py --race <id>     # 指定の1レースを今すぐ保存(動作確認)
  止める: preraceRawData/STOP というファイルを置く
ログ: ../../logs/prerace_loop.out
"""
import argparse, datetime as dt, json, os, re, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fetch_live_odds as L

OUT = os.path.join(HERE, "preraceRawData")
STOP = os.path.join(OUT, "STOP")
LOG = os.path.join(HERE, "..", "..", "logs", "prerace_loop.out")
COOL = os.path.join(L.OUT_ROOT, "_cooldown.json")
# 場の位置(fetch_weather_hourly.py の VENUES の地方の分と同じ)
VENUES = {"30": (42.47, 142.05), "35": (39.68, 141.17), "36": (39.13, 141.14), "42": (35.85, 139.65), "43": (35.69, 139.99),
          "44": (35.59, 139.74), "45": (35.53, 139.70), "46": (36.65, 136.65), "47": (35.37, 136.77), "48": (35.08, 136.84),
          "50": (34.75, 135.41), "51": (34.82, 134.69), "54": (33.55, 133.55), "55": (33.30, 130.30)}


def log(msg):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{L.now_jst():%m/%d %H:%M:%S} {msg}\n")


def save(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(path + ".tmp", path)


def cooling():
    try:
        return L.now_jst() < dt.datetime.fromisoformat(json.load(open(COOL))["until"])
    except (OSError, ValueError, KeyError):
        return False


def page(date, rid, post, kind="shutuba"):
    url = f"{L.HOSTS['nar']}/race/{kind}.html?race_id={rid}"
    at = L.now_jst()
    r = L.get(url)
    m = re.search(rb"charset=[\"']?([\w-]+)", r.content[:3000])
    body = L.clean_html(r.content.decode(m.group(1).decode() if m else (r.encoding or "utf-8"), errors="replace"))
    if ("HorseList" if kind == "shutuba" else "ResultTableWrap") not in body:
        log(f"未保存(馬の行が無い) {kind} {rid} {len(body)}字")
        return
    mins = round((L.post_dt(date, post) - at).total_seconds() / 60, 2) if post else None
    save(os.path.join(OUT, date, f"{rid}_{kind}.json"),
         {"meta": {"race_id": rid, "url": url, "http_status": r.status_code, "fetched_at": at.isoformat(timespec="seconds"),
                   "post_time": post, "minutes_before": mins}, "body": body})
    log(f"保存 {kind} {rid} 発走{post} {mins}分前")


def rain(date, venues):
    for v in venues:
        path = os.path.join(OUT, date, f"rain_{v}.json")
        if os.path.exists(path) or v not in VENUES:
            continue
        la, lo = VENUES[v]
        url = (f"https://api.open-meteo.com/v1/forecast?latitude={la}&longitude={lo}&hourly=precipitation,temperature_2m,relative_humidity_2m"
               "&past_days=2&forecast_days=1&timezone=Asia%2FTokyo")
        at = L.now_jst()
        time.sleep(1.2)
        r = L.requests.get(url, headers=L.HEADERS, timeout=45)
        if r.status_code != 200:
            log(f"降水の取得に失敗 {v} HTTP {r.status_code}")
            return
        save(path, {"meta": {"venue": v, "url": url, "fetched_at": at.isoformat(timespec="seconds")}, "body": r.text})
        log(f"保存 降水 {v}")


def once():
    now = L.now_jst()
    date = now.strftime("%Y%m%d")
    try:
        sched = json.load(open(os.path.join(L.OUT_ROOT, date, "_schedule_nar.json"), encoding="utf-8"))["races"]
    except (OSError, ValueError, KeyError):
        return
    if sched and now.hour >= 10:
        rain(date, sorted({rid[4:6] for rid in sched}))
    for rid, post in sorted(sched.items(), key=lambda x: x[1]):
        mins = (L.post_dt(date, post) - L.now_jst()).total_seconds() / 60
        pre, res = (os.path.exists(os.path.join(OUT, date, f"{rid}_{k}.json")) for k in ("shutuba", "result"))
        kind = "shutuba" if not pre and 4 <= mins <= 16 else "result" if pre and not res and mins <= -40 else None
        if kind:
            if cooling():
                return
            page(date, rid, post, kind)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--race")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    if a.race:
        page(L.now_jst().strftime("%Y%m%d"), a.race, None)
        return
    while not os.path.exists(STOP):
        t0 = time.time()
        try:
            once()
        except L.Stop as e:
            until = L.now_jst() + dt.timedelta(minutes=L.COOLDOWN_MIN)
            save(COOL, {"until": until.isoformat(timespec="seconds"), "reason": f"prerace: {e}"})
            log(f"停止(30分) {e}")
        except Exception as e:  # 1回の失敗で常駐を落とさない
            log(f"失敗 {type(e).__name__}: {e}")
        if a.once:
            return
        time.sleep(max(1.0, 60 - (time.time() - t0)))


if __name__ == "__main__":
    main()
