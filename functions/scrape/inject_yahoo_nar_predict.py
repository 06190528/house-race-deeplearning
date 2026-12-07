"""Yahoo競馬クローラ(crawl_yahoo_keiba.py)のキューに、NARの全レースの AI予想URL(/keiba_local/race/predict/ai/<id>)を先頭に足す。
使い方(クローラを止めてから。state.jsonはクローラが保存し直すため、動作中は書き換えない):
  1) 同ディレクトリに STOP_SCRAPE を作り、クローラ終了を待つ  2) python inject_yahoo_nar_predict.py [--year 2026] [--apply]  3) STOP_SCRAPE を消す(job_loopが再起動)
  --apply なしはdry-run(件数だけ)。レースIDは、取得済みの keiba_local__race__list/*.html から拾う(14桁)。取得済み・キュー済みは足さない。
"""
import argparse, json, re
from pathlib import Path
ap = argparse.ArgumentParser(); ap.add_argument("--year", default="2026"); ap.add_argument("--apply", action="store_true"); ap.add_argument("--base", default=str(Path(__file__).parent / "yahooKeibaRawHtmlData"))
a = ap.parse_args(); base = Path(a.base)
ids = set()
for f in (base / "pages" / "keiba_local__race__list").glob("*.html"):
    ids |= set(re.findall(r"keiba_local/race/(?:index|denma|result|predict/ai)/(" + a.year + r"\d{10})", f.read_text(encoding="utf-8", errors="ignore")))
st = json.loads((base / "state.json").read_text())
seen, queue = set(st["seen"]), st["queue"]; inq = set(queue)
urls = [f"https://sports.yahoo.co.jp/keiba_local/race/predict/ai/{i}" for i in sorted(ids)]
new = [u for u in urls if u not in seen and u not in inq]
print(f"リスト由来のNAR{a.year}レース {len(ids)} / AI予想URL未取得・未キュー {len(new)} / キュー既存 {len(queue)}")
if a.apply and new:
    st["queue"] = new + queue
    tmp = base / "state.tmp"; tmp.write_text(json.dumps(st, ensure_ascii=False)); tmp.replace(base / "state.json"); print("キュー先頭に追加しました")
