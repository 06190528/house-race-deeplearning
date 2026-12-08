"""オッズパーク競馬(地方)の「AI予想」(出走表+AI予想印4モデル+自信度)を、開催日×競馬場ごとに取得する(段階1: クリーンHTMLを保存)。

ページ: https://www.oddspark.com/keiba/yosou/ai/RaceList.do?jo_code=<oddspark競馬場コード>&race_date=<YYYYMMDD>
  - 1ページにその競馬場のその日の全レース。馬ごとの印(◎○▲△×注)が4モデル(的中/大穴/回収/直前)、レースごとの自信度★1〜3とAI短評。ログイン不要・無料。
  - 提供は2024年12月頃〜(2024-12-05は空、2025-01-09は有り)。馬リンクの lineageNb は血統登録番号(netkeibaのhorse_idと同じ10桁)。
  - race_date だけ指定すると、その日の既定の競馬場が返り、ページ内の jo-selector に当日の他の競馬場へのリンクがある(それで競馬場コードを発見する)。
対象日: data/race_dates.json の地方(場コード30〜55、ばんえい65は除く)の開催日のうち --from 以降。
使い方(functions/scrape で。再開可: 既存ファイルはスキップ):
  python3 fetch_oddspark_ai.py --limit 6                  # 小テスト
  nohup python3 fetch_oddspark_ai.py --from 20241201 > ../../logs/oddspark_ai.out 2>&1 &
停止: racePagesRawHtml/os_ai/STOP_SCRAPE。403/429/400で停止。間隔: AdaptiveRate(開始3秒・下限2秒)、直列。
保存: racePagesRawHtml/os_ai/<date>_<jo>.html と _manifest.jsonl。パーサ: parse_oddspark_ai.py
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from adaptive_rate import AdaptiveRate  # noqa: E402
from crawl_yahoo_keiba import Cleaner, decode  # noqa: E402

ROOT = Path(__file__).parent
D = ROOT / "racePagesRawHtml" / "os_ai"
DATES = ROOT.parent.parent / "data" / "race_dates.json"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
URL = "https://www.oddspark.com/keiba/yosou/ai/RaceList.do?race_date={d}" 


def fetch(url, rate):
    t0 = time.time()
    status, body, ct = 0, b"", ""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "ja"}), timeout=30) as r:
            status, body, ct = r.status, r.read(), r.headers.get("Content-Type", "")
    except urllib.error.HTTPError as e:
        status = e.code
    except Exception as e:
        print("通信エラー", url, str(e)[:80], flush=True)
    rate.record(status, time.time() - t0)
    if status in (403, 429, 400):
        rate.block()
        sys.exit(f"ブロック({status}) {url}")
    html = ""
    if status == 200:
        c = Cleaner()
        c.feed(decode(body, ct))
        html = "".join(c.out)
    time.sleep(rate.get())
    return status, html


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", default="20241201")
    ap.add_argument("--to", default="20261231")
    ap.add_argument("--limit", type=int, default=0, help="取得する開催日数の上限")
    a = ap.parse_args()
    D.mkdir(parents=True, exist_ok=True)
    man = D / "_manifest.jsonl"
    d = json.loads(DATES.read_text())
    days = sorted({v for r, v in d.items() if "30" <= r[4:6] <= "55" and a.frm <= v <= a.to})
    done_days = set()
    if man.exists():
        for l in man.read_text().splitlines():
            m = json.loads(l)
            if m.get("day_done") and m.get("complete"):   # complete: 他の競馬場も取り終えた日(2026-12-08の修正前は、1場しか取れていなかった)
                done_days.add(m["date"])
    days = [x for x in days if x not in done_days]
    if a.limit:
        days = days[: a.limit]
    print(f"対象 {len(days)} 開催日", flush=True)
    rate = AdaptiveRate(D / "rate.json", start=3.0, floor=2.0)
    n = 0
    for day in days:
        if (D / "STOP_SCRAPE").exists():
            print("STOP", flush=True)
            break
        saved = sorted(D.glob(f"{day}_*.html"))   # 以前に取れた場があれば、そのページから場の一覧を読む(取り直さない)
        if saved:
            st, html = 200, saved[0].read_text(encoding="utf-8")
        else:
            st, html = fetch(URL.format(d=day), rate)
        jos = re.findall(r'class="jo-link[^"]*"\s+href="\?jo_code=(\d+)&(?:amp;)?race_date=' + day, html)
        sel = re.search(r'jo-link\s+selected[^"]*"\s+href="\?jo_code=(\d+)', html)
        got = {}
        if st == 200 and sel and not saved:
            got[sel.group(1)] = html
        for jo in dict.fromkeys(jos):
            if jo in got or (D / f"{day}_{jo}.html").exists() or jo == "03":   # 03=帯広ばんえい(評価の対象外)は、新しくは取らない
                continue
            st2, h2 = fetch(f"https://www.oddspark.com/keiba/yosou/ai/RaceList.do?jo_code={jo}&race_date={day}", rate)
            if st2 == 200:
                got[jo] = h2
        with man.open("a") as m:
            for jo, h in got.items():
                (D / f"{day}_{jo}.html").write_text(h, encoding="utf-8")
                m.write(json.dumps({"date": day, "jo": jo, "bytes": len(h), "status": 200, "fetched_at": datetime.now().isoformat(timespec="seconds")}) + "\n")
            m.write(json.dumps({"date": day, "day_done": st == 200, "complete": st == 200, "venues": sorted({*got, *(f.stem.split("_")[1] for f in D.glob(f"{day}_*.html"))}), "new": list(got), "status": st, "fetched_at": datetime.now().isoformat(timespec="seconds")}) + "\n")
        n += 1
        if n % 20 == 0 or n <= 3:
            print(f"[{n}/{len(days)}] {day} venues={list(got)} interval={rate.get():.2f}", flush=True)
    print("終了", n, flush=True)


if __name__ == "__main__":
    main()
