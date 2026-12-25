#!/usr/bin/env python3
"""地方競馬の公式サイト(keiba.go.jp)の単勝・複勝オッズを、発走の約5・3・2・1分前と4分後に保存する(段階1: 生データ)。
登録 memos/prereg_official_odds.md。常駐(Windows のタスク house-race-official)。

使い方(functions/scrape で): python capture_official_nar.py [--once] [--race <race_id>]   (--race は今すぐ1回保存して終了。確認用)
日程: liveOddsRawData/<日付>/_schedule_nar.json(house-race-liveodds が作る)
保存: officialOddsRawData/<日付>/<race_id>_o{5,3,2,1,p}.json  {"meta":{開始・終了時刻, 発走, ページの「現在」, 応答ヘッダ}, "body": HTML}
      ページの競馬場名・日付・R が race_id と合わなければ保存しない。ログ logs/official_loop.out
停止: officialOddsRawData/STOP を置く。403/429/503 は30分休む(_cooldown.json は公式用で、netkeiba の取得は止めない)。
"""
import argparse, json, os, re, time
import datetime as dt
import fetch_live_odds as L

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "officialOddsRawData")
# netkeiba の場コード → (keiba.go.jp の k_babaCode, 場名)。ページの場名で毎回確かめる
BABA = {"30": (36, "門別"), "35": (10, "盛岡"), "36": (11, "水沢"), "42": (18, "浦和"), "43": (19, "船橋"), "44": (20, "大井"), "45": (21, "川崎"),
        "46": (22, "金沢"), "47": (23, "笠松"), "48": (24, "名古屋"), "50": (27, "園田"), "51": (28, "姫路"), "54": (31, "高知"), "55": (32, "佐賀")}
SLOTS = {"5": -5, "3": -3, "2": -2, "1": -1, "p": 4}   # 発走からの分


def log(m):
    print(f"{L.now_jst():%m/%d %H:%M:%S} {m}", flush=True)


def page(date, rid, post, slot):
    code, name = BABA[rid[4:6]]; race_no = int(rid[-2:])
    url = f"https://www.keiba.go.jp/KeibaWeb/TodayRaceInfo/OddsTanFuku?k_raceDate={date[:4]}%2f{date[4:6]}%2f{date[6:]}&k_raceNo={race_no}&k_babaCode={code}"
    start = L.now_jst(); r = L.get(url); end = L.now_jst()
    body = L.clean_html(r.content.decode("utf-8", errors="replace"))
    text = re.sub(r"\s+", "", re.sub(r"<[^>]+>", "", body))
    shown = re.search(r"単勝・複勝オッズ（(\d{1,2}:\d{2})現在）", text)
    head = f"{date[:4]}年{int(date[4:6])}月{int(date[6:])}日"
    ok = head in text and re.search(rf"{name}第{race_no}競走(\d{{1,2}}:\d{{2}})発走", text)
    if not ok:
        log(f"未保存(場・日付・R が合わない) {rid} o{slot}"); return
    h = {k.lower(): v for k, v in dict(r.headers).items()}
    meta = {"race_id": rid, "slot": slot, "start": start.isoformat(timespec="seconds"), "end": end.isoformat(timespec="seconds"), "post": post and post.strftime("%H:%M"),
            "page_post": ok.group(1), "shown": shown and shown.group(1), "headers": {k: h.get(k) for k in ("date", "age", "x-cache", "cache-control")}, "url": url}
    d = os.path.join(OUT, date); os.makedirs(d, exist_ok=True); f = os.path.join(d, f"{rid}_o{slot}.json")
    with open(f + ".tmp", "w", encoding="utf-8") as w:
        json.dump({"meta": meta, "body": body}, w, ensure_ascii=False)
    os.replace(f + ".tmp", f)
    log(f"保存 {rid} o{slot} 発走{meta['page_post']} 表示{meta['shown']}現在")


def step():
    now = L.now_jst(); date = now.strftime("%Y%m%d")
    sched = os.path.join(L.OUT_ROOT, date, "_schedule_nar.json")
    cool = os.path.join(OUT, "_cooldown.json")
    if not os.path.exists(sched) or (os.path.exists(cool) and time.time() < os.path.getmtime(cool) + 30 * 60):
        return
    for rid, hhmm in sorted(json.load(open(sched, encoding="utf-8"))["races"].items(), key=lambda x: x[1]):
        if rid[4:6] not in BABA:
            continue
        post = L.post_dt(date, hhmm)
        for slot, m in SLOTS.items():
            late = (L.now_jst() - post).total_seconds() - m * 60
            if 0 <= late < 40 and not os.path.exists(os.path.join(OUT, date, f"{rid}_o{slot}.json")):
                try:
                    page(date, rid, post, slot)
                except L.Stop as e:
                    log(f"停止(30分) {e}"); open(cool, "w").write(json.dumps({"reason": str(e)})); return
                except Exception as e:
                    log(f"失敗 {rid} o{slot} {type(e).__name__}: {e}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--once", action="store_true"); ap.add_argument("--race"); a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True); os.makedirs(os.path.join(HERE, "..", "..", "logs"), exist_ok=True)
    if not (a.once or a.race):
        import sys
        sys.stdout = sys.stderr = open(os.path.join(HERE, "..", "..", "logs", "official_loop.out"), "a", encoding="utf-8", buffering=1)
    if a.race:
        page(L.now_jst().strftime("%Y%m%d"), a.race, None, "test"); return
    while not os.path.exists(os.path.join(OUT, "STOP")):
        try:
            step()
        except Exception as e:
            log(f"失敗 {type(e).__name__}: {e}")
        if a.once:
            break
        time.sleep(3)


if __name__ == "__main__":
    main()
