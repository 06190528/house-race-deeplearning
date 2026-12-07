#!/usr/bin/env python3
"""
気象庁の日別値(daily_s1.php, 気象官署)の月別ページを、生HTMLのまま保存する(段階1)。
fetch_weather.py は HTML を保存せずに捨てていたため、precip の '--'(無降水)が None になっていた件の検証・再パースができなかった。

保存先: functions/scrape/weatherJmaRawHtmlData/<prec_no>_<block_no>_<YYYYMM>.html (既存はスキップ=再開可。当月以降は取り直す)
パース: parse_weather_jma.py → data/weather_daily_jma_v2.json
使い方: .venv/bin/python3 functions/scrape/fetch_weather_jma_raw.py [--dry]
  --dry : 取得対象の件数だけ表示する
間隔は1.5秒から始め、AdaptiveRate(adaptive_rate.py)で自動調整(下限1.0秒。5xx・遅延の悪化で倍に)。逐次。403/429/503が3連続したら停止(再実行で続きから)。
観測所は fetch_weather.py の VENUE_STATION から、次の3つを直した(元は気象庁に該当ページが無く、取得結果が空だった):
  02 函館: 函館(23, 47430)   10 小倉: 下関(81, 47762)=約20km   30 門別: 浦河(22, 47426)
"""
import os, sys, json, time, glob, urllib.request, urllib.error, datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from adaptive_rate import AdaptiveRate

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
OUT = os.path.join(HERE, "weatherJmaRawHtmlData")
os.makedirs(OUT, exist_ok=True)
SLEEP = 1.5
RATE = AdaptiveRate(os.path.join(OUT, "rate.json"), start=SLEEP, floor=1.0)

# venue_code -> (prec_no, block_no)  (気象庁 daily_s1 = 気象官署)
STATION = {
    "01": (14, 47412), "02": (23, 47430), "03": (36, 47595), "04": (54, 47604), "05": (44, 47662),
    "06": (45, 47682), "07": (51, 47636), "08": (61, 47759), "09": (63, 47770), "10": (81, 47762),
    "30": (22, 47426), "35": (33, 47584), "36": (33, 47584), "42": (43, 47626), "43": (45, 47682),
    "44": (44, 47662), "45": (46, 47670), "46": (56, 47605), "47": (52, 47632), "48": (51, 47636),
    "50": (63, 47770), "51": (63, 47769), "54": (74, 47893), "55": (85, 47813),
}


def targets():
    rd = json.load(open(os.path.join(ROOT, "data", "race_dates.json")))
    s = set()
    for rid, d in rd.items():
        v = rid[4:6]
        if v in STATION:
            s.add((STATION[v][0], STATION[v][1], d[:6]))
    # race_dates.json 以降の月(weather_daily は 2026-11 まである)も、今月までは取る
    return sorted(s)


def fetch(prec, block, ym):
    url = (f"https://www.data.jma.go.jp/stats/etrn/view/daily_s1.php?prec_no={prec}&block_no={block}"
           f"&year={ym[:4]}&month={int(ym[4:])}&day=&view=")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            st, body = r.status, r.read()
    except urllib.error.HTTPError as e:
        RATE.record(e.code, time.monotonic() - t0)
        if e.code in (403, 429):
            RATE.block()
        raise
    RATE.record(st, time.monotonic() - t0)
    return st, body


def main():
    t = targets()
    this_month = datetime.date.today().strftime("%Y%m")
    todo = []
    for prec, block, ym in t:
        p = os.path.join(OUT, f"{prec}_{block}_{ym}.html")
        if os.path.exists(p) and ym < this_month:
            continue
        todo.append((prec, block, ym, p))
    print(f"対象 {len(t)} (観測所×月)、未取得 {len(todo)}、約 {len(todo) * SLEEP / 60:.0f} 分", flush=True)
    if "--dry" in sys.argv:
        return
    bad = 0
    for i, (prec, block, ym, p) in enumerate(todo):
        try:
            st, body = fetch(prec, block, ym)
        except urllib.error.HTTPError as e:
            bad = bad + 1 if e.code in (403, 429, 503) else 0
            print(f"HTTP {e.code}: {prec}_{block}_{ym}", flush=True)
            if bad >= 3:
                print("停止(連続エラー)"); sys.exit(1)
            time.sleep(RATE.get() * 4); continue
        except Exception as e:
            print("ERR", prec, block, ym, e, flush=True); time.sleep(RATE.get() * 4); continue
        bad = 0
        if b"daily_s1" not in body or body.count(b"<td") < 50:
            print("表が無い(保存しない):", prec, block, ym, len(body), flush=True)
        else:
            tmp = p + ".tmp"
            open(tmp, "wb").write(body); os.replace(tmp, p)
        if (i + 1) % 100 == 0:
            print(f"{i + 1}/{len(todo)}", flush=True)
        time.sleep(RATE.get())
    print("完了")


if __name__ == "__main__":
    main()
