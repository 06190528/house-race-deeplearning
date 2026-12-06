"""
netkeiba 追い切り「評価ページ(type指定なし)」生HTML取得 (段階1: script/style除去のみで保存)

取得元: https://race.netkeiba.com/race/oikiri.html?race_id=<race_id>   (type指定なし。type=3 も同内容)
  ログイン不要・無料。**出走全頭**に「調教の短評(例: 力強い)」と「調教評価(A/B/C)」が付く。
  (type=1/2 は時計・ラップ付きだが、無料は馬番1〜3の3頭だけ。→ fetch_oikiri_netkeiba.py)
  評価ページは、取消馬は短評・評価なし(「取消」表示)。

対象: functions/scrape/raceRawHtmlData と raceRawHtmlData_new のrace_idのうち、JRA(venue 01-10)・year>=2019。
保存先:
  - 生HTML: functions/scrape/oikiriEvalRawHtmlData/<race_id>.html   (--out で変更可)
  - 取得記録: <out>/_manifest.jsonl  {race_id, fetched_at(JST), http_status, bytes, result: saved|no_data|error}
  - 速度状態: <out>/rate.json (adaptive_rate.py。再起動しても引き継ぐ) / <out>/state.json (未取得queue。crawl_loop.pyの完了判定用)

使い方:
  python3 fetch_oikiri_eval_netkeiba.py --list                    # 件数と見積もりだけ(通信しない)
  python3 fetch_oikiri_eval_netkeiba.py --limit 30                # 先頭30件(テスト)
  python3 fetch_oikiri_eval_netkeiba.py --sample 40 --seed 1      # 全年から無作為40件(テスト)
  python3 fetch_oikiri_eval_netkeiba.py                           # 全件(再開可。保存済みはスキップ)
  python3 fetch_oikiri_eval_netkeiba.py --ids-file ids.txt        # race_idを列挙したファイルを対象にする
  python3 fetch_oikiri_eval_netkeiba.py --day 2026121 --live      # 今週分など(race_idの前方一致)
  --scrape-dir DIR で raceRawHtmlData の親を変える(Windowsで使う時)。

安全策: 逐次1リクエスト。速度は AdaptiveRate(開始2.5s、下限1.5s)。
  403/429/503・400・0バイト応答が連続(3回)したら即停止(exit 2)。再開は時間をおき、直列・低速から。
  保存済みのrace_idは再取得しない。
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

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
from adaptive_rate import AdaptiveRate  # noqa: E402

URL = "https://race.netkeiba.com/race/oikiri.html?race_id={rid}"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
JST = timezone(timedelta(hours=9))
JRA_VENUES = {f"{i:02d}" for i in range(1, 11)}
BLOCK = {400, 403, 429, 503}


def collect_race_ids(scrape_dir: Path, y0: int, y1: int):
    ids = set()
    for name in ("raceRawHtmlData", "raceRawHtmlData_new"):
        d = scrape_dir / name
        if d.exists():
            ids.update(p.stem for p in d.glob("*.html"))
    return sorted(r for r in ids if r.isdigit() and len(r) == 12 and r[4:6] in JRA_VENUES and y0 <= int(r[:4]) <= y1)


def clean_html(html):
    html = re.sub(r"<script\b.*?</script>", "", html, flags=re.S | re.I)
    return re.sub(r"<style\b.*?</style>", "", html, flags=re.S | re.I)


def fetch(rid):
    req = urllib.request.Request(URL.format(rid=rid), headers={"User-Agent": UA, "Accept-Language": "ja,en-US;q=0.8"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--scrape-dir", default=str(HERE))
    ap.add_argument("--out", default=None)
    ap.add_argument("--from", dest="y0", type=int, default=2019)
    ap.add_argument("--to", dest="y1", type=int, default=2026)
    ap.add_argument("--day")
    ap.add_argument("--ids-file")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--sample", type=int)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--start", type=float, default=2.5)
    ap.add_argument("--floor", type=float, default=1.5)
    ap.add_argument("--live", action="store_true", help="保存済みでも再取得する(同じrace_idの上書きは .<時刻>.html で別保存)")
    a = ap.parse_args()

    sd = Path(a.scrape_dir)
    out = Path(a.out) if a.out else sd / "oikiriEvalRawHtmlData"
    manifest = out / "_manifest.jsonl"
    if a.ids_file:
        ids = [l.strip() for l in open(a.ids_file) if l.strip()]
    else:
        ids = collect_race_ids(sd, a.y0, a.y1)
    if a.day:
        ids = [r for r in ids if r.startswith(a.day)]
    todo = ids if a.live else [r for r in ids if not (out / f"{r}.html").exists()]
    if a.sample:
        random.Random(a.seed).shuffle(todo)
        todo = todo[: a.sample]
    if a.limit:
        todo = todo[: a.limit]
    print(f"対象 {len(ids)}件 / 今回 {len(todo)}件 / 目安 {len(todo) * (a.start + 0.4) / 3600:.1f}時間", flush=True)
    if a.list or not todo:
        return 0
    out.mkdir(parents=True, exist_ok=True)
    rate = AdaptiveRate(out / "rate.json", start=a.start, floor=a.floor)

    def save_state(k):  # crawl_loop.py(常駐ループ)が「未取得0件=完了」を判定するための state.json
        (out / "state.json").write_text(json.dumps({"queue": todo[k:] if not a.live else []}), encoding="utf-8")
    save_state(0)
    counts = {"saved": 0, "no_data": 0, "error": 0}
    bad_streak = 0
    for i, rid in enumerate(todo, 1):
        if i % 100 == 0:
            save_state(i - 1)
        if i > 1:
            time.sleep(rate.get() + random.uniform(0, 0.4))
        t0 = time.time()
        try:
            status, html = fetch(rid)
        except Exception as e:
            status, html = 0, ""
            print(f"  [{i}/{len(todo)}] {rid} 通信エラー {str(e)[:80]}", flush=True)
        dt = time.time() - t0
        rate.record(status, dt)
        now = datetime.now(JST).isoformat(timespec="seconds")
        rec = {"race_id": rid, "fetched_at": now, "http_status": status, "bytes": len(html)}
        if status in BLOCK or (status == 200 and len(html) == 0):
            bad_streak += 1
            rec["result"] = "error"
            with open(manifest, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            print(f"  [{i}/{len(todo)}] {rid} HTTP {status} ブロックの疑い({bad_streak}連続)", flush=True)
            if bad_streak >= 3:
                if status in (403, 429, 400):
                    rate.block()
                print("連続ブロックのため停止。時間をおいて再開する。", flush=True)
                return 2
            continue
        bad_streak = 0
        if status != 200 or "OikiriTable" not in html:
            rec["result"] = "no_data" if status == 200 else "error"
            counts[rec["result"]] += 1
            with open(manifest, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            print(f"  [{i}/{len(todo)}] {rid} {rec['result']} (HTTP {status})", flush=True)
            continue
        fn = out / (f"{rid}.html" if not (a.live and (out / f"{rid}.html").exists())
                    else f"{rid}.{datetime.now(JST):%Y%m%d%H%M}.html")
        fn.write_text(clean_html(html), encoding="utf-8")
        rec["result"] = "saved"
        rec["bytes"] = fn.stat().st_size
        rec["file"] = fn.name
        counts["saved"] += 1
        with open(manifest, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        if i % 20 == 0 or i <= 5:
            print(f"  [{i}/{len(todo)}] {rid} saved ({dt:.1f}s, interval={rate.interval:.1f}s) {counts}", flush=True)
    save_state(len(todo))
    print(f"完了: {counts}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
